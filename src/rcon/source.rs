//! Implementation for [Source RCON](https://developer.valvesoftware.com/wiki/Source_RCON_Protocol)

use std::time::Duration;

use async_trait::async_trait;
use bytes::{Buf, BufMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::rcon::{
    Authentication, Client,
    ClientError::{self},
    Codec, CodecError, ConnectionConfig, with_timeout,
};

// request and response types declared as described in the Valve RCON documentation
pub const SERVERDATA_AUTH: i32 = 3;
pub const SERVERDATA_EXECCOMMAND: i32 = 2;
pub const SERVERDATA_AUTH_RESPONSE: i32 = 2;
pub const SERVERDATA_RESPONSE_VALUE: i32 = 0;

/// The minimum size of a packet excluding the 4 bytes of the `size` field
const MIN_PACKET_SIZE: usize = 10;

/// The maximum size of an outgoing packet excluding the 4 bytes of the `size` field
const MAX_PACKET_SIZE_OUTGOING: usize = 4096;

/// The maximum size of an incoming packet excluding the 4 bytes of the `size` field
const MAX_PACKET_SIZE_INCOMING: usize = 4 * 1024 * 1024; // 4 MiB

/// The number of bytes (4) of the `size` field (`i32`) in a packet
const SIZE_FIELD_BYTES: usize = size_of::<i32>();

const NULL: u8 = 0;

pub struct SourceCodec;

#[derive(Debug, Clone, PartialEq)]
pub struct SourcePacket {
    /// The ID of the packet
    pub id: i32,

    /// The type of the packet
    pub r#type: i32,

    /// The body as raw bytes exluding the two trailing null terminators
    pub body: Vec<u8>,
}

impl SourceCodec {
    // Configurable packet size as opposed to Valve's Source RCON documentation since Source2 doesn't seem to have a  packet size
    fn check_packet_size(&self, packet_size: usize, max_size: usize) -> Result<(), CodecError> {
        if packet_size < MIN_PACKET_SIZE || packet_size > max_size {
            return Err(CodecError::InvalidPacketSize(packet_size as isize));
        }

        Ok(())
    }

    fn check_unexpected_null(&self, bytes: &[u8]) -> Result<(), CodecError> {
        if bytes.contains(&NULL) {
            return Err(CodecError::UnexpectedNullTerminator);
        }

        Ok(())
    }
}

impl Codec for SourceCodec {
    type Packet = SourcePacket;

    fn encode(&self, packet: &Self::Packet) -> Result<Vec<u8>, CodecError> {
        self.check_unexpected_null(&packet.body)?;

        let size: usize = packet.body.len() + MIN_PACKET_SIZE;

        self.check_packet_size(size, MAX_PACKET_SIZE_OUTGOING)?;

        let mut bytes = Vec::with_capacity(size + SIZE_FIELD_BYTES);

        bytes.put_i32_le(size as i32);
        bytes.put_i32_le(packet.id);
        bytes.put_i32_le(packet.r#type);
        bytes.extend_from_slice(&packet.body);
        bytes.extend_from_slice(&[NULL, NULL]);

        Ok(bytes)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Self::Packet, CodecError> {
        if bytes.len() < SIZE_FIELD_BYTES {
            return Err(CodecError::IncompleteHeader);
        }

        let mut bytes = bytes;

        let raw_size = bytes.get_i32_le();
        let size = usize::try_from(raw_size)
            .map_err(|_| CodecError::InvalidPacketSize(raw_size as isize))?;

        self.check_packet_size(size, MAX_PACKET_SIZE_INCOMING)?;

        if bytes.len() != size {
            return Err(CodecError::PacketSizeMismatch);
        }

        if !bytes.ends_with(&[NULL, NULL]) {
            return Err(CodecError::MissingNullTerminator);
        }

        let id = bytes.get_i32_le();
        let r#type: i32 = bytes.get_i32_le();

        let body: Vec<u8> = bytes[..bytes.len() - 2].to_vec();

        Ok(Self::Packet { id, r#type, body })
    }
}

pub struct SourceClient {
    codec: SourceCodec,
    stream: TcpStream,
    timeout: Duration,
    next_id: i32,
}

impl SourceClient {
    async fn write_packet(&mut self, packet: &SourcePacket) -> Result<(), ClientError> {
        Ok(self.stream.write_all(&self.codec.encode(packet)?).await?)
    }

    async fn read_next_packet(&mut self) -> Result<SourcePacket, ClientError> {
        let mut size_bytes = [0; 4];
        self.stream.read_exact(&mut size_bytes).await?;
        let size = i32::from_le_bytes(size_bytes) as usize;

        self.codec
            .check_packet_size(size, MAX_PACKET_SIZE_INCOMING)?;

        let mut bytes = vec![0; SIZE_FIELD_BYTES + size];
        bytes[..SIZE_FIELD_BYTES].copy_from_slice(&size_bytes);
        self.stream
            .read_exact(&mut bytes[SIZE_FIELD_BYTES..])
            .await?;

        Ok(self.codec.decode(&bytes)?)
    }

    async fn authenticate(&mut self, authentication: Authentication) -> Result<(), ClientError> {
        let password = match authentication {
            Authentication::None => String::from(""),
            Authentication::Password(password) => password,
        };

        let auth_packet_id = self.next_request_id();

        let auth_packet = SourcePacket {
            id: auth_packet_id,
            r#type: SERVERDATA_AUTH,
            body: password.into_bytes(),
        };

        self.write_packet(&auth_packet).await?;

        loop {
            let response = self.read_next_packet().await?;

            if response.r#type != SERVERDATA_AUTH_RESPONSE && response.id == auth_packet_id {
                continue;
            }

            if response.id == -1 {
                return Err(ClientError::AuthenticationError);
            }

            break;
        }

        Ok(())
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

        let stream = with_timeout(config.timeout, TcpStream::connect(&config.address)).await?;

        let mut client = SourceClient {
            codec,
            stream,
            next_id: 0,
            timeout: config.timeout,
        };

        with_timeout(config.timeout, client.authenticate(config.authentication)).await?;

        Ok(client)
    }

    async fn execute(&mut self, command: &str) -> Result<String, ClientError> {
        with_timeout(self.timeout, async {
            let command_packet_id = self.next_request_id();
            let command_packet = SourcePacket {
                id: command_packet_id,
                r#type: SERVERDATA_EXECCOMMAND,
                body: command.into(),
            };
            self.write_packet(&command_packet).await?;

            let check_id = self.next_request_id();
            self.write_packet(&SourcePacket {
                id: check_id,
                r#type: SERVERDATA_RESPONSE_VALUE,
                body: vec![],
            })
            .await?;

            let mut result = String::new();

            loop {
                let response = self.read_next_packet().await?;

                if response.id == command_packet_id {
                    let body = String::from_utf8(response.body)
                        .map_err(|_| ClientError::CodecError(CodecError::MalformedBody))?;

                    result.push_str(&body);
                }

                if response.id == check_id {
                    break;
                }
            }

            Ok::<_, ClientError>(result)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::vec;

    #[test]
    fn test_encode_success() {
        let codec = SourceCodec;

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
    fn test_encode_unexpected_null_terminator_fails() {
        let codec = SourceCodec;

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
    fn test_encode_packet_too_large_fails() {
        let codec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_AUTH,
            body: vec![1; 4096],
        };

        let expected = CodecError::InvalidPacketSize(4106);

        let encoded = codec.encode(&packet).unwrap_err();

        assert_eq!(encoded, expected)
    }

    #[test]
    fn test_decode_success() {
        let codec = SourceCodec;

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
    fn test_decode_missing_null_terminator_fails() {
        let codec = SourceCodec;

        let packet = [
            0x11, 0x00, 0x00, 0x00, // size: 17
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, // missing terminator
        ];

        let expected = CodecError::MissingNullTerminator;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_unexpected_null_terminator_fails() {
        let codec = SourceCodec;

        let packet = [
            0x13, 0x00, 0x00, 0x00, // size: 19
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, 0x00, 0x00, // null terminators with one too much
        ];

        let expected = CodecError::UnexpectedNullTerminator;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_negative_size_fails() {
        let codec = SourceCodec;

        let packet = [
            0xFF, 0xFF, 0xFF, 0xFF, // size: -1
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            b'p', b'a', b's', b's', b'w', b'o', b'r', b'd', // body
            0x00, 0x00, // null terminators
        ];

        let expected = CodecError::InvalidPacketSize(-1);

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_size_mismatch_larger_fails() {
        let codec = SourceCodec;

        let packet = [
            0x1A, 0x00, 0x00, 0x00, // size: 26 (larger than the packet)
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            0x00, 0x00, // null terminators
        ];

        let expected = CodecError::PacketSizeMismatch;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_size_mismatch_smaller_fails() {
        let codec = SourceCodec;

        let packet = [
            0x0A, 0x00, 0x00, 0x00, // size: 10 (smaller than the packet)
            0x2A, 0x00, 0x00, 0x00, // id: 42
            0x03, 0x00, 0x00, 0x00, // type: SERVERDATA_AUTH
            0x01, 0x01, 0x01, 0x01, // body
            0x00, 0x00, // null terminators
        ];

        let expected = CodecError::PacketSizeMismatch;

        let decoded = codec.decode(&packet).unwrap_err();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_decode_incomplete_header_fails() {
        let codec = SourceCodec;

        for len in 0..SIZE_FIELD_BYTES {
            let packet = vec![0; len];

            assert_eq!(
                codec.decode(&packet).unwrap_err(),
                CodecError::IncompleteHeader
            );
        }
    }

    #[test]
    fn test_max_packet_size_success() {
        let codec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_EXECCOMMAND,
            body: vec![1; MAX_PACKET_SIZE_OUTGOING - MIN_PACKET_SIZE],
        };

        let encoded = codec.encode(&packet).unwrap();

        assert_eq!(encoded.len(), MAX_PACKET_SIZE_OUTGOING + SIZE_FIELD_BYTES);
        assert_eq!(codec.decode(&encoded).unwrap(), packet);
    }

    #[test]
    fn test_min_packet_size_success() {
        let codec = SourceCodec;

        let packet = SourcePacket {
            id: 42,
            r#type: SERVERDATA_EXECCOMMAND,
            body: vec![],
        };

        let encoded = codec.encode(&packet).unwrap();

        assert_eq!(encoded.len(), MIN_PACKET_SIZE + SIZE_FIELD_BYTES);
        assert_eq!(codec.decode(&encoded).unwrap(), packet);
    }
}
