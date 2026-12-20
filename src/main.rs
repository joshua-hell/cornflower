use std::time::Duration;

use iced::{
    Element, Length, Subscription,
    futures::{SinkExt, Stream, StreamExt, channel::mpsc},
    stream,
    widget::{Column, Row, button, text, text_input},
};
use rcon::{Authentication, Client, ClientConfig, source::SourceClient};

struct App {
    address: String,
    password: String,
    command: String,

    history: Vec<String>,

    connection_config: ConnectionConfig,
    client_sender: Option<mpsc::Sender<String>>,
}

#[derive(Debug, Clone)]
pub enum Message {
    AddressChanged(String),
    PasswordChanged(String),
    CommandChanged(String),

    Connect,
    ExecuteCommand,
    CommandResponse(String),
    ClientReady(mpsc::Sender<String>),
}

impl App {
    fn boot() -> Self {
        Self {
            address: String::default(),
            password: String::default(),
            command: String::default(),

            history: Vec::new(),

            connection_config: ConnectionConfig {
                address: String::default(),
                authentication: Authentication::None,
                timeout: Duration::from_secs(10),
                kind: ClientKind::Source,
            },
            client_sender: None,
        }
    }

    fn update(&mut self, message: Message) {
        match message {
            Message::AddressChanged(address) => {
                self.address = address;
            }
            Message::PasswordChanged(password) => {
                self.password = password;
            }
            Message::CommandChanged(command) => {
                self.command = command;
            }
            Message::Connect => {
                self.connection_config = ConnectionConfig {
                    address: self.address.clone(),
                    authentication: Authentication::Password(self.password.clone()),
                    ..self.connection_config.clone()
                }
            }
            Message::ExecuteCommand => {
                if let Some(client_sender) = self.client_sender.as_mut() {
                    self.history.push(self.command.clone());
                    let _ = client_sender.try_send(self.command.clone());
                    self.command.clear();
                };
            }
            Message::ClientReady(sender) => {
                self.client_sender = Some(sender);
            }
            Message::CommandResponse(response) => {
                self.history.push(response);
            }
        }
    }

    fn view(&self) -> Element<'_, Message> {
        let sidebar = Column::new()
            .push(text_input("Address", &self.address).on_input(Message::AddressChanged))
            .push(
                text_input("Password", &self.password)
                    .secure(true)
                    .on_input(Message::PasswordChanged),
            )
            .push(button("Connect").on_press(Message::Connect))
            .width(Length::FillPortion(2));

        let history = Column::new()
            .push(
                Column::new()
                    .extend(self.history.iter().map(|entry| text(entry).into()))
                    .height(Length::Fill),
            )
            .push(
                text_input("Command", &self.command)
                    .on_input(Message::CommandChanged)
                    .on_submit(Message::ExecuteCommand),
            )
            .width(Length::FillPortion(5));

        Row::new()
            .push(sidebar)
            .push(history)
            .height(Length::Fill)
            .into()
    }

    fn subscription(&self) -> Subscription<Message> {
        Subscription::run_with(self.connection_config.clone(), ClientActor::run)
    }
}

fn main() {
    let _ = iced::application(App::boot, App::update, App::view)
        .subscription(App::subscription)
        .run();
}

#[derive(Debug, Clone, Hash)]
pub struct ConnectionConfig {
    address: String,
    authentication: Authentication,
    timeout: Duration,
    kind: ClientKind,
}

#[derive(Debug, Clone, Hash)]
pub enum ClientKind {
    Source,
}

pub struct ClientActor;

impl ClientActor {
    pub fn run(config: &ConnectionConfig) -> impl Stream<Item = Message> + use<> {
        let config = config.clone();

        stream::channel(32, async move |mut output| {
            let client = SourceClient::connect(ClientConfig {
                address: config.address,
                authentication: config.authentication,
                timeout: config.timeout,
            })
            .await;

            if client.is_err() {
                println!("{:?}", client.unwrap_err());
                println!("Error");

                return;
            }
            let mut client = client.unwrap();

            let (sender, mut receiver) = mpsc::channel::<String>(16);

            if output.send(Message::ClientReady(sender)).await.is_err() {
                return;
            }

            while let Some(command) = receiver.next().await {
                let response = client.execute(&command).await.unwrap_or(String::from(""));

                if output
                    .send(Message::CommandResponse(response))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        })
    }
}
