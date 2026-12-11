use std::time::Duration;

use egui::Color32;
use jiff::Timestamp;
use rcon::secrecy::{SecretString, zeroize::Zeroize};
use rcon::{
    Authentication, ClientError, Connection, ConnectionConfig, ConnectionState,
    source::SourceClient,
};
use tokio::{
    runtime,
    sync::oneshot::{self, error::TryRecvError},
};

use crate::connection_actor::ConnectionHandle;

mod connection_actor;

enum HistoryEntryType {
    Info,
    Error,
}

struct HistoryEntry {
    r#type: HistoryEntryType,
    executed_at: Timestamp,
    command: String,
}

fn main() {
    let runtime = runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let handle = runtime.handle().clone();

    let native_options = eframe::NativeOptions {
        centered: true,
        ..eframe::NativeOptions::default()
    };
    let _ = eframe::run_native(
        "Cornflower",
        native_options,
        Box::new(|cc| Ok(Box::new(App::new(cc, handle)))),
    );
}

struct App {
    rt: runtime::Handle,

    command_input: String,
    address_input: String,
    password_input: String,
    password: SecretString,
    history: Vec<HistoryEntry>,

    connection: Option<ConnectionHandle>,
    pending: Option<oneshot::Receiver<Result<String, ClientError>>>,
    state: ConnectionState,
}

impl App {
    fn new(_cc: &eframe::CreationContext<'_>, rt: runtime::Handle) -> Self {
        Self {
            rt,
            command_input: String::default(),
            address_input: String::default(),
            password_input: String::default(),
            password: SecretString::default(),
            history: Vec::new(),
            connection: None,
            pending: None,
            state: ConnectionState::Disconnected,
        }
    }
}

impl eframe::App for App {
    fn logic(&mut self, _ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // update history on arriving response
        if let Some(receiver) = &mut self.pending {
            match receiver.try_recv() {
                Ok(response) => {
                    self.pending = None;

                    match response {
                        Ok(output) => self.history.push(HistoryEntry {
                            r#type: HistoryEntryType::Info,
                            executed_at: Timestamp::now(),
                            command: output,
                        }),
                        Err(err) => self.history.push(HistoryEntry {
                            r#type: HistoryEntryType::Error,
                            executed_at: Timestamp::now(),
                            command: err.to_string(),
                        }),
                    }
                }
                Err(TryRecvError::Empty) => {
                    // ignore
                }
                Err(TryRecvError::Closed) => {
                    self.pending = None;

                    self.history.push(HistoryEntry {
                        r#type: HistoryEntryType::Error,
                        executed_at: Timestamp::now(),
                        command: "Response channel closed".to_owned(),
                    })
                }
            }
        }

        // update state
        if let Some(connection) = self.connection.as_mut() {
            self.state = connection.state()
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::Panel::left("server_list").show(ui, |ui| {
            ui.label("Address");
            let _response = ui.add(egui::TextEdit::singleline(&mut self.address_input));

            ui.label("Password");
            let response =
                ui.add(egui::TextEdit::singleline(&mut self.password_input).password(true));

            if response.lost_focus() {
                self.password = SecretString::from(self.password_input.clone());
            }

            if ui
                .add_enabled(
                    self.state != ConnectionState::Connected
                        && self.state != ConnectionState::Connecting,
                    egui::Button::new("Connect"),
                )
                .clicked()
            {
                self.connection = Some(ConnectionHandle::new(
                    &self.rt.clone(),
                    Connection::<SourceClient>::new(ConnectionConfig {
                        address: self.address_input.clone(),
                        authentication: Authentication::Password(self.password.clone()),
                        timeout: Duration::from_secs(10),
                    }),
                    ui.ctx().clone(),
                ));

                if let Some(connection) = self.connection.as_mut() {
                    connection.connect();
                }

                self.password_input.zeroize();
            }

            if ui
                .add_enabled(
                    self.state == ConnectionState::Connected,
                    egui::Button::new("Disconnect"),
                )
                .clicked()
            {
                if let Some(connection) = self.connection.as_mut() {
                    connection.disconnect();
                }
            }

            ui.label(format!("{:?}", self.state))
        });

        egui::CentralPanel::default().show(ui, |ui| {
            for entry in self.history.iter() {
                ui.with_layout(egui::Layout::left_to_right(egui::Align::TOP), |ui| {
                    ui.label(entry.executed_at.strftime("%T").to_string());

                    let text_color = match entry.r#type {
                        HistoryEntryType::Info => Color32::WHITE,
                        HistoryEntryType::Error => Color32::RED,
                    };
                    ui.colored_label(text_color, &entry.command);
                });
            }

            egui::Panel::bottom("command_input")
                .resizable(false)
                .show(ui, |ui| {
                    let response = ui.add_sized(
                        ui.available_size(),
                        egui::TextEdit::singleline(&mut self.command_input),
                    );

                    if response.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                        self.history.push(HistoryEntry {
                            r#type: HistoryEntryType::Info,
                            executed_at: Timestamp::now(),
                            command: self.command_input.clone(),
                        });

                        if let Some(connection) = self.connection.as_mut() {
                            match connection.execute(&self.command_input) {
                                Ok(receiver) => self.pending = Some(receiver),
                                Err(err) => self.history.push(HistoryEntry {
                                    r#type: HistoryEntryType::Error,
                                    executed_at: Timestamp::now(),
                                    command: err.to_string(),
                                }),
                            }
                        }

                        self.command_input.clear();
                    };
                });
        });
    }
}
