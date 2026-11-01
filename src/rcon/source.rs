use async_trait::async_trait;
use bytes::{Buf, BufMut, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::rcon::{
    Authentication, Client,
    ClientError::{self},
    Codec, CodecError, ConnectionConfig,
};

pub const SERVERDATA_AUTH: i32 = 3;
pub const SERVERDATA_EXECCOMMAND: i32 = 2;
pub const SERVERDATA_AUTH_RESPONSE: i32 = 2;
pub const SERVERDATA_RESPONSE_VALUE: i32 = 0;

const MIN_PACKET_SIZE: usize = 14;
const MAX_PACKET_SIZE: usize = 4096;

const NULL: u8 = 0;

pub struct SourceCodec;

#[derive(Debug, Clone, PartialEq)]
pub struct SourcePacket {
    pub id: i32,
    pub r#type: i32,
    pub body: Vec<u8>,
}

impl Codec for SourceCodec {
    type Packet = SourcePacket;

    fn encode(&self, packet: &Self::Packet) -> Result<Vec<u8>, CodecError> {
        if packet.body.contains(&NULL) {
            return Err(CodecError::UnexpectedNullTerminator);
        }

        let size = packet.body.len() + 10;

        if size > MAX_PACKET_SIZE {
            return Err(CodecError::PacketTooLarge {
                max: MAX_PACKET_SIZE,
                got: size,
            });
        }

        let mut bytes = BytesMut::with_capacity(size + 4);

        bytes.put_i32_le(size as i32);
        bytes.put_i32_le(packet.id);
        bytes.put_i32_le(packet.r#type);
        bytes.extend_from_slice(&packet.body);
        bytes.extend_from_slice(&[NULL, NULL]);

        Ok(bytes.freeze().to_vec())
    }

    fn decode(&self, data: &[u8]) -> Result<Self::Packet, CodecError> {
        let mut bytes: &[u8] = data;

        let size = bytes.len();

        if size < MIN_PACKET_SIZE {
            return Err(CodecError::PacketTooSmall {
                min: MIN_PACKET_SIZE,
                got: size,
            });
        }

        if !bytes.ends_with(&[NULL, NULL]) {
            return Err(CodecError::MissingNullTerminator);
        }

        let _size = bytes.get_i32_le();
        let id = bytes.get_i32_le();
        let r#type: i32 = bytes.get_i32_le();

        let body = bytes[..bytes.len() - 2].to_vec();

        if body.contains(&NULL) {
            return Err(CodecError::UnexpectedNullTerminator);
        }

        Ok(Self::Packet { id, r#type, body })
    }
}

pub struct SourceClient {
    codec: SourceCodec,
    stream: TcpStream,
    next_id: i32,
}

impl SourceClient {
    async fn write_packet(&mut self, packet: &SourcePacket) -> Result<(), ClientError> {
        Ok(self.stream.write_all(&self.codec.encode(packet)?).await?)
    }

    async fn read_next_packet(&mut self) -> Result<SourcePacket, ClientError> {
        // read expected size of packet
        let mut size_bytes = [0; 4];
        self.stream.read_exact(&mut size_bytes).await?;
        let size = i32::from_le_bytes(size_bytes) as usize;

        // read all bytes of the packet and prepend packet size
        let mut bytes = vec![0; 4 + size];
        bytes[..4].copy_from_slice(&size_bytes);
        self.stream.read_exact(&mut bytes[4..]).await?;

        Ok(self.codec.decode(&bytes)?)
    }

    fn next_request_id(&mut self) -> i32 {
        self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        self.next_id
    }
}

#[async_trait]
impl Client for SourceClient {
    async fn connect(config: ConnectionConfig) -> Result<Self, ClientError> {
        let codec = SourceCodec;

        let stream = TcpStream::connect(&config.address).await?;

        let mut client = SourceClient {
            codec,
            stream,
            next_id: 1,
        };

        let password = match config.authentication {
            Authentication::None => String::from(""),
            Authentication::Password(password) => password,
        };

        let auth_packet = SourcePacket {
            id: 1,
            r#type: SERVERDATA_AUTH,
            body: password.into_bytes(),
        };

        client.write_packet(&auth_packet).await?;

        let auth_packet = client.read_next_packet().await?;

        if auth_packet.id == -1 {
            return Err(ClientError::AuthenticationError);
        }

        Ok(client)
    }

    async fn execute(&mut self, command: &str) -> Result<String, ClientError> {
        let packet = SourcePacket {
            id: self.next_request_id(),
            r#type: SERVERDATA_EXECCOMMAND,
            body: command.into(),
        };

        self.write_packet(&packet).await?;

        let answer = self.read_next_packet().await?;

        Ok(String::from_utf8(answer.body)
            .map_err(|_| ClientError::CodecError(CodecError::MalformedBody))?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode() {
        let codec: SourceCodec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_AUTH,
            body: b"password".to_vec(),
        };

        let expected = [
            0x12, 0x00, 0x00, 0x00, // size: 18
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, 0x00, // null terminators
        ];

        let encoded = codec.encode(&packet).unwrap();

        assert_eq!(encoded, expected);
    }

    #[test]
    fn test_encode_unexpected_null_terminator() {
        let codec: SourceCodec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_AUTH,
            body: b"password\0".to_vec(),
        };

        let expected = CodecError::UnexpectedNullTerminator;

        let encoded = codec.encode(&packet).unwrap_err();

        assert_eq!(encoded, expected)
    }

    #[test]
    fn test_encode_packet_too_large() {
        let codec: SourceCodec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_AUTH,
            body: vec![1; 4096],
        };

        let expected = CodecError::PacketTooLarge {
            max: MAX_PACKET_SIZE,
            got: 4106,
        };

        let encoded = codec.encode(&packet).unwrap_err();

        assert_eq!(encoded, expected)
    }

    #[test]
    fn decode() {
        let codec: SourceCodec = SourceCodec;

        let packet = [
            0x12, 0x00, 0x00, 0x00, // size: 18
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, 0x00, // null terminators
        ];

        let expected = SourcePacket {
            id: 42,
            r#type: SERVERDATA_AUTH,
            body: b"password".to_vec(),
        };

        let decoded = codec.decode(&packet).unwrap();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_packet_too_small() {
        let codec: SourceCodec = SourceCodec;

        let packet = [0x00];

        let expected = CodecError::PacketTooSmall {
            min: MIN_PACKET_SIZE,
            got: 1,
        };

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn decode_missing_null_terminator() {
        let codec: SourceCodec = SourceCodec;

        let packet = [
            0x12, 0x00, 0x00, 0x00, // size: 18
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, // null terminators
        ];

        let expected = CodecError::MissingNullTerminator;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn decode_unexpected_null_terminator() {
        let codec: SourceCodec = SourceCodec;

        let packet = [
            0x12, 0x00, 0x00, 0x00, // size: 18
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', 0x00, // body
            0x00, 0x00, // null terminators
        ];

        let expected = CodecError::UnexpectedNullTerminator;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }
}
