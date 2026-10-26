pub mod source;

#[derive(Debug, PartialEq)]
pub enum CodecError {
    PacketTooLarge,
    PacketTooSmall,
    UnexpectedNullTerminator,
    MissingNullTerminator,
}

pub trait Codec {
    type Packet;

    fn encode(&self, packet: &Self::Packet) -> Result<Vec<u8>, CodecError>;
    fn decode(&self, data: &[u8]) -> Result<Self::Packet, CodecError>;
}
