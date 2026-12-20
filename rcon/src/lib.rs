//! Generic abstractions for all RCON implementations

pub mod source;

use std::{fmt::Debug, hash::Hash, io, sync::Arc, time::Duration};

use async_trait::async_trait;
use thiserror::Error;
use tokio::time;

/// An error that occurs while en-/decoding a packet
#[derive(Error, Debug, Clone, PartialEq)]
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

/// A `Packet` that gets send or received from a server
pub trait Packet: Sized {
    /// Encode a `Packet` into a series of bytes
    fn encode(&self) -> Result<Vec<u8>, CodecError>;

    /// Decode a series of bytes into a `Packet`
    fn decode(data: &[u8]) -> Result<Self, CodecError>;
}

#[derive(Error, Debug, Clone)]
pub enum ClientError {
    #[error("{0}")]
    Io(#[source] Arc<io::Error>),

    #[error("{0}")]
    Codec(#[from] CodecError),

    #[error("wrong authentication")]
    Authentication,

    #[error("timeout after {0:?}")]
    Timeout(Duration),
}

impl From<io::Error> for ClientError {
    fn from(value: io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub address: String,
    pub authentication: Authentication,
    pub timeout: Duration,
}

impl Hash for ClientConfig {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.address.hash(state);
        self.timeout.hash(state);
    }
}

#[derive(Debug, Clone, Hash)]
pub enum Authentication {
    None,
    Password(String),
}

/// A `Client` handles authentication and packet framing
#[async_trait]
pub trait Client: Debug + Send {
    /// Connect and authenticate to a remote server, creating a new `Client`
    async fn connect(config: ClientConfig) -> Result<Self, ClientError>
    where
        Self: Sized;

    /// Execute a command on the remote server
    async fn execute(&mut self, command: &str) -> Result<String, ClientError>;
}

/// Executes a `Future` with a timeout and maps occuring errors to `ClientError`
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
