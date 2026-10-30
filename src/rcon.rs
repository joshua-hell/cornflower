use async_trait::async_trait;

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

pub enum ClientError {}

pub struct ClientSettings {}

pub enum Authentication {
    Password { password: String },
}

#[async_trait]
pub trait Client {
    async fn connect(
        settings: ClientSettings,
        authentication: Authentication,
    ) -> Result<Self, ClientError>
    where
        Self: Sized;

    async fn execute(&self, command: &[u8]) -> Result<(), ClientError>;

    async fn close(self) -> Result<(), ClientError>;
}
