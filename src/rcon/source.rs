use async_trait::async_trait;
use bytes::{Buf, BufMut, BytesMut};
use tokio::net::TcpStream;

use crate::rcon::{Client, ClientError, Codec, CodecError, ConnectionConfig};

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
    stream: TcpStream,
}

#[async_trait]
impl Client for SourceClient {
    async fn connect(config: &ConnectionConfig) -> Result<Self, ClientError> {
        todo!()
    }

    async fn execute(&self, command: &[u8]) -> Result<(), ClientError> {
        todo!()
    }

    async fn close(self) -> Result<(), ClientError> {
        todo!()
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
