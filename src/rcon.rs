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

/// A `Packet` that gets send or received from a server
pub trait Packet: Sized {
    /// Encode a `Packet` into a series of bytes
    fn encode(&self) -> Result<Vec<u8>, CodecError>;

    /// Decode a series of bytes into a `Packet`
    fn decode(data: &[u8]) -> Result<Self, CodecError>;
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

/// A `Client` handles authentication and packet framing
#[async_trait]
pub trait Client: Sized {
    /// Connect and authenticate to a remote server, creating a new `Client`
    async fn connect(config: &ConnectionConfig) -> Result<Self, ClientError>;

    /// Execute a command on the remote server
    async fn execute(&mut self, command: &str) -> Result<String, ClientError>;
}

/// A `Connection` handles the connection to a remote server and automatically reconnects on errors
pub struct Connection<C: Client> {
    config: ConnectionConfig,
    client: Option<C>,
}

impl<C: Client> Connection<C> {
    pub fn new(config: ConnectionConfig) -> Self {
        Self {
            config,
            client: None,
        }
    }

    pub async fn execute(&mut self, command: &str) -> Result<String, ClientError> {
        let mut client = match self.client.take() {
            Some(client) => client,
            None => C::connect(&self.config).await?,
        };

        let response = client.execute(command).await?;

        self.client = Some(client);

        Ok(response)
    }
}

/// Executes a `Future` with a timeout and mapping occuring errors to `ClientError`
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
