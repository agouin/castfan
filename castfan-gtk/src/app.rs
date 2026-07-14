//! Root component: header (connection dot + daemon address), now-playing
//! card, device list (factory), toast overlay. All I/O runs in relm4
//! commands on its tokio runtime; results come back as `AppCmd` messages on
//! the main thread.

use std::time::Duration;

use castfan_types::{ApiEvent, DeviceInfo, Health, NowPlaying, PlaybackState};
use relm4::abstractions::Toaster;
use relm4::adw::prelude::*;
use relm4::prelude::*;
use relm4::RelmWidgetExt;

use crate::client::Client;
use crate::widgets::device_row::{DeviceRow, RowInit, RowMsg, RowOutput};

pub struct App {
    client: Client,
    devices: FactoryVecDeque<DeviceRow>,
    toaster: Toaster,
    connected: bool,
    was_connected: bool,
    now_playing: NowPlaying,
    art: Option<gtk::gdk::Texture>,
    art_url: Option<String>,
    delay_bounds: (f64, f64),
}

#[derive(Debug)]
pub enum AppMsg {
    Toast(String),
}

#[derive(Debug)]
pub enum AppCmd {
    SseOpen,
    SseClosed(String),
    SseEvent(ApiEvent),
    Fetched(Box<(Vec<DeviceInfo>, Health, NowPlaying)>),
    FetchFailed(String),
    Art { url: String, bytes: Option<Vec<u8>> },
}

impl App {
    fn refetch(&self, sender: &ComponentSender<Self>) {
        let client = self.client.clone();
        sender.oneshot_command(async move {
            let (devices, health, np) =
                tokio::join!(client.devices(), client.health(), client.now_playing());
            match (devices, health, np) {
                (Ok(d), Ok(h), Ok(n)) => AppCmd::Fetched(Box::new((d, h, n))),
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => {
                    AppCmd::FetchFailed(e.to_string())
                }
            }
        });
    }

    fn set_now_playing(&mut self, np: NowPlaying, sender: &ComponentSender<Self>) {
        if np.art_url != self.art_url {
            self.art_url = np.art_url.clone();
            self.art = None;
            if let Some(url) = np.art_url.clone() {
                let client = self.client.clone();
                sender.oneshot_command(async move {
                    let bytes = client.fetch_bytes(&url).await.ok();
                    AppCmd::Art { url, bytes }
                });
            }
        }
        self.now_playing = np;
    }

    fn apply_device(&mut self, device: DeviceInfo) {
        let idx = self.devices.iter().position(|r| r.info.id == device.id);
        match idx {
            Some(i) => self.devices.send(i, RowMsg::Remote(device)),
            None => {
                self.devices.guard().push_back(RowInit {
                    info: device,
                    client: self.client.clone(),
                    delay_bounds: self.delay_bounds,
                });
            }
        }
    }
}

#[relm4::component(pub)]
impl Component for App {
    type Init = String;
    type Input = AppMsg;
    type Output = ();
    type CommandOutput = AppCmd;

    view! {
        adw::ApplicationWindow {
            set_title: Some("castfan"),
            set_default_size: (620, 700),

            adw::ToolbarView {
                add_top_bar = &adw::HeaderBar {
                    pack_start = &gtk::Label {
                        set_label: "●",
                        set_margin_start: 6,
                        #[watch]
                        set_class_active: ("success", model.connected),
                        #[watch]
                        set_class_active: ("error", !model.connected),
                        #[watch]
                        set_tooltip_text: Some(if model.connected { "Connected" } else { "Daemon unreachable" }),
                    },
                    #[wrap(Some)]
                    set_title_widget = &adw::WindowTitle {
                        set_title: "castfan",
                        set_subtitle: model.client.base(),
                    },
                },

                #[local_ref]
                toast_overlay -> adw::ToastOverlay {
                    gtk::ScrolledWindow {
                        set_vexpand: true,

                        gtk::Box {
                            set_orientation: gtk::Orientation::Vertical,
                            set_spacing: 14,
                            set_margin_all: 14,

                            // Now-playing card
                            gtk::Box {
                                add_css_class: "card",
                                set_orientation: gtk::Orientation::Horizontal,
                                set_spacing: 14,
                                // Padding via margins on children keeps it simple.
                                gtk::Overlay {
                                    set_margin_all: 12,
                                    set_size_request: (72, 72),
                                    gtk::Image {
                                        set_icon_name: Some("audio-x-generic-symbolic"),
                                        set_pixel_size: 40,
                                        #[watch]
                                        set_visible: model.art.is_none(),
                                    },
                                    add_overlay = &gtk::Picture {
                                        set_size_request: (72, 72),
                                        set_content_fit: gtk::ContentFit::Cover,
                                        #[watch]
                                        set_paintable: model.art.as_ref(),
                                        #[watch]
                                        set_visible: model.art.is_some(),
                                    },
                                },
                                gtk::Box {
                                    set_orientation: gtk::Orientation::Vertical,
                                    set_valign: gtk::Align::Center,
                                    set_spacing: 3,
                                    set_margin_end: 12,
                                    gtk::Label {
                                        set_halign: gtk::Align::Start,
                                        add_css_class: "title-4",
                                        set_ellipsize: gtk::pango::EllipsizeMode::End,
                                        #[watch]
                                        set_label: model.now_playing.title.as_deref().unwrap_or("Nothing playing"),
                                    },
                                    gtk::Label {
                                        set_halign: gtk::Align::Start,
                                        add_css_class: "dim-label",
                                        set_ellipsize: gtk::pango::EllipsizeMode::End,
                                        #[watch]
                                        set_label: &{
                                            let np = &model.now_playing;
                                            [np.artist.as_deref(), np.album.as_deref()]
                                                .into_iter()
                                                .flatten()
                                                .collect::<Vec<_>>()
                                                .join(" — ")
                                        },
                                    },
                                    gtk::Label {
                                        set_halign: gtk::Align::Start,
                                        add_css_class: "caption",
                                        #[watch]
                                        set_label: match model.now_playing.state {
                                            PlaybackState::Playing => "Playing",
                                            PlaybackState::Paused => "Paused",
                                            PlaybackState::Idle => "Idle",
                                        },
                                    },
                                },
                            },

                            #[local_ref]
                            device_list -> gtk::ListBox {
                                set_selection_mode: gtk::SelectionMode::None,
                                add_css_class: "boxed-list",
                                set_valign: gtk::Align::Start,
                            },
                        },
                    },
                },
            },
        }
    }

    fn init(
        url: Self::Init,
        root: Self::Root,
        sender: ComponentSender<Self>,
    ) -> ComponentParts<Self> {
        let client = Client::new(url);
        let devices = FactoryVecDeque::builder()
            .launch(gtk::ListBox::default())
            .forward(sender.input_sender(), |out| match out {
                RowOutput::Toast(text) => AppMsg::Toast(text),
            });

        let model = App {
            client: client.clone(),
            devices,
            toaster: Toaster::default(),
            connected: false,
            was_connected: false,
            now_playing: NowPlaying::default(),
            art: None,
            art_url: None,
            delay_bounds: (-3000.0, 27_000.0),
        };
        let device_list = model.devices.widget();
        let toast_overlay = model.toaster.overlay_widget();
        let widgets = view_output!();

        model.refetch(&sender);

        // Long-lived SSE subscription; reconnects until the app closes.
        sender.command(move |out, shutdown| {
            shutdown
                .register(async move {
                    loop {
                        let opened = out.clone();
                        let events = out.clone();
                        let result = client
                            .events(
                                || {
                                    let _ = opened.send(AppCmd::SseOpen);
                                },
                                |ev| {
                                    let _ = events.send(AppCmd::SseEvent(ev));
                                },
                            )
                            .await;
                        let reason = match result {
                            Ok(()) => "event stream ended".to_string(),
                            Err(e) => e.to_string(),
                        };
                        if out.send(AppCmd::SseClosed(reason)).is_err() {
                            return;
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                })
                .drop_on_shutdown()
        });

        ComponentParts { model, widgets }
    }

    fn update(&mut self, msg: Self::Input, _sender: ComponentSender<Self>, _root: &Self::Root) {
        match msg {
            AppMsg::Toast(text) => self.toaster.toast(&text),
        }
    }

    fn update_cmd(
        &mut self,
        msg: Self::CommandOutput,
        sender: ComponentSender<Self>,
        _root: &Self::Root,
    ) {
        match msg {
            AppCmd::SseOpen => {
                self.connected = true;
                self.was_connected = true;
                // SSE replays a full snapshot, but health/bounds need a fetch.
                self.refetch(&sender);
            }
            AppCmd::SseClosed(reason) => {
                self.connected = false;
                if self.was_connected {
                    self.was_connected = false;
                    self.toaster
                        .toast(&format!("Daemon disconnected: {reason}"));
                }
            }
            AppCmd::SseEvent(ApiEvent::DeviceChanged { device }) => self.apply_device(device),
            AppCmd::SseEvent(ApiEvent::NowPlayingChanged { now_playing }) => {
                self.set_now_playing(now_playing, &sender);
            }
            AppCmd::Fetched(data) => {
                let (devices, health, np) = *data;
                self.delay_bounds = (health.delay_min_ms as f64, health.delay_max_ms as f64);
                self.devices
                    .broadcast(RowMsg::SetBounds(self.delay_bounds.0, self.delay_bounds.1));
                // Drop rows for devices that no longer exist (daemon config
                // changed across a reconnect).
                let known: std::collections::HashSet<String> =
                    devices.iter().map(|d| d.id.clone()).collect();
                let stale: Vec<usize> = self
                    .devices
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| !known.contains(&r.info.id))
                    .map(|(i, _)| i)
                    .collect();
                if !stale.is_empty() {
                    let mut guard = self.devices.guard();
                    for i in stale.into_iter().rev() {
                        guard.remove(i);
                    }
                }
                for d in devices {
                    self.apply_device(d);
                }
                self.set_now_playing(np, &sender);
            }
            AppCmd::FetchFailed(e) => {
                if self.was_connected {
                    self.toaster.toast(&format!("Fetch failed: {e}"));
                }
            }
            AppCmd::Art { url, bytes } => {
                // Ignore stale fetches (track changed again meanwhile).
                if self.art_url.as_deref() == Some(url.as_str()) {
                    self.art = bytes.and_then(|b| {
                        gtk::gdk::Texture::from_bytes(&gtk::glib::Bytes::from_owned(b)).ok()
                    });
                }
            }
        }
    }
}
