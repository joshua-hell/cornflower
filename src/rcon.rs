use async_trait::async_trait;
use thiserror::Error;

pub mod source;

#[derive(Debug, Error, PartialEq)]
pub enum CodecError {
    #[error("packet is too large, max: {max}, got: {got}")]
    PacketTooLarge { max: usize, got: usize },

    #[error("packet is too small, min: {min}, got: {got}")]
    PacketTooSmall { min: usize, got: usize },

    #[error("unexpected null terminator")]
    UnexpectedNullTerminator,

    #[error("missing null terminator")]
    MissingNullTerminator,
}

pub trait Codec {
    type Packet;

    fn encode(&self, packet: &Self::Packet) -> Result<Vec<u8>, CodecError>;
    fn decode(&self, data: &[u8]) -> Result<Self::Packet, CodecError>;
}

#[derive(Debug, Error, PartialEq)]
pub enum ClientError {}

pub struct ConnectionConfig {
    pub address: String,
    pub authentication: Authentication,
}

pub enum Authentication {
    None,
    Password(String),
}

#[async_trait]
pub trait Client {
    async fn connect(config: &ConnectionConfig) -> Result<Self, ClientError>
    where
        Self: Sized;

    async fn execute(&self, command: &[u8]) -> Result<(), ClientError>;

    async fn close(self) -> Result<(), ClientError>;
}
