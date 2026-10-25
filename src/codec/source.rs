use bytes::{Buf, BufMut, BytesMut};

pub const SERVERDATA_AUTH: i32 = 3;
pub const SERVERDATA_EXECCOMMAND: i32 = 2;
pub const SERVERDATA_AUTH_RESPONSE: i32 = 2;
pub const SERVERDATA_RESPONSE_VALUE: i32 = 0;

const MAX_PACKET_SIZE: usize = 4096;

const NULL: u8 = 0;

pub struct SourceCodec;

#[derive(Debug, Clone)]
pub struct SourcePacket {
    pub id: i32,
    pub r#type: i32,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub enum SourceCodecError {
    PacketTooLarge,
    PacketTooSmall,
    UnexpectedNullTerminator,
}

impl SourceCodec {
    pub fn encode(&self, packet: SourcePacket) -> Result<Vec<u8>, SourceCodecError> {
        if packet.body.contains(&NULL) {
            return Err(SourceCodecError::UnexpectedNullTerminator);
        }

        let size = packet.body.len() + 10;

        if size > MAX_PACKET_SIZE {
            return Err(SourceCodecError::PacketTooLarge);
        }

        let mut bytes = BytesMut::with_capacity(size + 4);

        bytes.put_i32_le(size as i32);
        bytes.put_i32_le(packet.id);
        bytes.put_i32_le(packet.r#type);
        bytes.extend_from_slice(&packet.body);
        bytes.extend_from_slice(&[NULL, NULL]);

        Ok(bytes.freeze().to_vec())
    }

    pub fn decode(&self, data: &[u8]) -> Result<SourcePacket, SourceCodecError> {
        let mut bytes: &[u8] = data;

        if bytes.len() < 14 {
            return Err(SourceCodecError::PacketTooSmall);
        }

        let _size = bytes.get_i32_le();
        let id = bytes.get_i32_le();
        let r#type: i32 = bytes.get_i32_le();

        let body = bytes[..bytes.len() - 2].to_vec();

        if body.contains(&NULL) {
            return Err(SourceCodecError::UnexpectedNullTerminator);
        }

        Ok(SourcePacket { id, r#type, body })
    }
}
