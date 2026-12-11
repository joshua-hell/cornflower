//! Generic abstractions for all RCON implementations

pub mod source;

pub use secrecy;

use std::{io, time::Duration};

use async_trait::async_trait;
use thiserror::Error;
use tokio::{
    sync::watch,
    time::{self},
};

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
    Password(secrecy::SecretString),
}

/// A `Client` handles authentication and packet framing
#[async_trait]
pub trait Client: Sized {
    /// Connect and authenticate to a remote server, creating a new `Client`
    async fn connect(config: &ConnectionConfig) -> Result<Self, ClientError>;

    /// Execute a command on the remote server
    async fn execute(&mut self, command: &str) -> Result<String, ClientError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Connected,
    Connecting,
    Disconnected,
    Failed,
}

/// A `Connection` handles timeout and automatic reconnects on errors
pub struct Connection<C: Client> {
    config: ConnectionConfig,
    client: Option<C>,
    state: watch::Sender<ConnectionState>,
}

impl<C: Client> Connection<C> {
    /// Creates a new disconnected `Connection`
    pub fn new(config: ConnectionConfig) -> Self {
        Self {
            config,
            client: None,
            state: watch::Sender::new(ConnectionState::Disconnected),
        }
    }

    /// Executes a command, reconnects automatically
    pub async fn execute(&mut self, command: &str) -> Result<String, ClientError> {
        let mut client = match self.client.take() {
            Some(client) => client,
            None => {
                let client = with_timeout(self.config.timeout, C::connect(&self.config))
                    .await
                    .inspect_err(|_err| {
                        self.set_state(ConnectionState::Failed);
                    })?;

                self.set_state(ConnectionState::Connected);

                client
            }
        };

        let response = with_timeout(self.config.timeout, client.execute(command)).await?;

        self.client = Some(client);

        Ok(response)
    }

    /// If disconnected, connect to the server
    pub async fn connect(&mut self) -> Result<(), ClientError> {
        if self.client.is_some() {
            return Ok(());
        }

        self.set_state(ConnectionState::Connecting);

        let client = with_timeout(self.config.timeout, C::connect(&self.config))
            .await
            .inspect_err(|_err| {
                self.set_state(ConnectionState::Failed);
            })?;

        self.set_state(ConnectionState::Connected);
        self.client = Some(client);

        Ok(())
    }

    /// If connected, disconnect
    pub async fn disconnect(&mut self) -> Result<(), ClientError> {
        if self.client.is_none() {
            return Ok(());
        }

        self.client = None;

        self.set_state(ConnectionState::Disconnected);

        Ok(())
    }

    /// Returns a subscription to the `ConnectionState`
    pub fn subscribe(&self) -> watch::Receiver<ConnectionState> {
        self.state.subscribe()
    }

    fn set_state(&self, state: ConnectionState) {
        self.state.send_replace(state);
    }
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
