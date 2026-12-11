use tokio::{
    runtime,
    sync::{mpsc, oneshot, watch},
};

use rcon::{Client, ClientError, Connection, ConnectionState};

enum ConnectionMessage {
    Execute {
        command: String,
        respond_to: oneshot::Sender<Result<String, ClientError>>,
    },
    Connect,
    Disconnect,
}

struct ConnectionActor<C: Client> {
    connection: Connection<C>,
    inbox: mpsc::Receiver<ConnectionMessage>,
    ctx: egui::Context,
}

impl<C: Client + Send + 'static> ConnectionActor<C> {
    pub fn new(
        connection: Connection<C>,
        inbox: mpsc::Receiver<ConnectionMessage>,
        ctx: egui::Context,
    ) -> Self {
        Self {
            connection,
            inbox,
            ctx,
        }
    }

    async fn run(mut self) {
        while let Some(message) = self.inbox.recv().await {
            self.handle_message(message).await;
        }
    }

    async fn handle_message(&mut self, message: ConnectionMessage) {
        match message {
            ConnectionMessage::Execute {
                command,
                respond_to,
            } => {
                let response = self.connection.execute(&command).await;

                let _ = respond_to.send(response);
            }
            ConnectionMessage::Connect => {
                let _ = self.connection.connect().await;
            }
            ConnectionMessage::Disconnect => {
                let _ = self.connection.disconnect().await;
            }
        };

        self.ctx.request_repaint();
    }
}

#[derive(Clone)]
pub struct ConnectionHandle {
    messages: mpsc::Sender<ConnectionMessage>,
    state: watch::Receiver<ConnectionState>,
}

impl ConnectionHandle {
    pub fn new<C: Client + Send + 'static>(
        rt: &runtime::Handle,
        connection: Connection<C>,
        ctx: egui::Context,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(16);

        let state = connection.subscribe();

        let actor: ConnectionActor<C> = ConnectionActor::new(connection, receiver, ctx);

        rt.spawn(actor.run());

        Self {
            messages: sender,
            state: state,
        }
    }

    pub fn execute(
        &self,
        command: &str,
    ) -> Result<oneshot::Receiver<Result<String, ClientError>>, ClientError> {
        let (sender, receiver) = oneshot::channel();

        let message = ConnectionMessage::Execute {
            command: command.to_owned(),
            respond_to: sender,
        };

        self.messages
            .try_send(message)
            .map_err(|_err| ClientError::AuthenticationError)?; // [FIXME]

        Ok(receiver)
    }

    pub fn connect(&self) {
        let _ = self.messages.try_send(ConnectionMessage::Connect);
    }

    pub fn disconnect(&self) {
        let _ = self.messages.try_send(ConnectionMessage::Disconnect);
    }

    pub fn state(&self) -> ConnectionState {
        *self.state.borrow()
    }
}
