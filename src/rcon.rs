//! Generic abstractions for all RCON implementations

use std::{io, time::Duration};

use async_trait::async_trait;
use thiserror::Error;
use tokio::time::{self};

pub mod source;

/// An error that occurs while en-/decoding a packet
#[derive(Error, Debug, PartialEq)]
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

#[derive(Error, Debug)]
pub enum ClientError {
    #[error("{0}")]
    IoError(#[from] io::Error),

    #[error("{0}")]
    CodecError(#[from] CodecError),

    #[error("wrong authentication")]
    AuthenticationError,

    #[error("timeout after {0:?}")]
    Timeout(Duration),

    #[error("id mismatch")]
    IdMismatch,
}

pub struct ConnectionConfig {
    pub address: String,
    pub authentication: Authentication,
    pub timeout: Duration,
}

pub enum Authentication {
    None,
    Password(String),
}

#[async_trait]
pub trait Client {
    /// Connect to a remote server, creating a new `Client`
    async fn connect(config: ConnectionConfig) -> Result<Self, ClientError>
    where
        Self: Sized;

    /// Execute a command
    async fn execute(&mut self, command: &str) -> Result<String, ClientError>;
}

/// Run a `Future` with a given timeout and mapping `Elapsed` to a `ClientError::Timeout`
async fn with_timeout<T, E>(
    duration: Duration,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, ClientError>
where
    ClientError: From<E>,
{
    Ok(time::timeout(duration, future)
        .await
        .map_err(|_| ClientError::Timeout(duration))??)
}
