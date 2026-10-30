use async_trait::async_trait;

pub mod source;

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
