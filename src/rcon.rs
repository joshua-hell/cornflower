//! Generic abstractions for all RCON implementations

use std::io::{self, ErrorKind};

use async_trait::async_trait;
use thiserror::Error;

pub mod source;

#[derive(Debug, Error, PartialEq)]
pub enum CodecError {
    #[error("invalid packet size: {0}")]
    InvalidPacketSize(isize),

    #[error("mismatch between the size field and the actual size")]
    PacketSizeMismatch,

    #[error("incomplete packet header")]
    IncompleteHeader,

    #[error("unexpected null terminator")]
    UnexpectedNullTerminator,

    #[error("missing null terminator")]
    MissingNullTerminator,

    #[error("malformed body")]
    MalformedBody,
}

pub trait Codec {
    type Packet;

    /// Encode a `Packet` into a series of bytes
    fn encode(&self, packet: &Self::Packet) -> Result<Vec<u8>, CodecError>;

    /// Decode a series of bytes into a `Packet`
    fn decode(&self, data: &[u8]) -> Result<Self::Packet, CodecError>;
}

#[derive(Debug, Error, PartialEq)]
pub enum ClientError {
    #[error("{0}")]
    IoError(ErrorKind),

    #[error("{0}")]
    CodecError(CodecError),

    #[error("wrong authentication")]
    AuthenticationError,
}

impl From<io::Error> for ClientError {
    fn from(value: io::Error) -> Self {
        ClientError::IoError(value.kind())
    }
}

impl From<CodecError> for ClientError {
    fn from(value: CodecError) -> Self {
        ClientError::CodecError(value)
    }
}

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
    async fn connect(config: ConnectionConfig) -> Result<Self, ClientError>
    where
        Self: Sized;

    async fn execute(&mut self, command: &str) -> Result<String, ClientError>;
}
