//! One device = one `AdwActionRow` with delay spinner, volume slider and
//! enable switch.
//!
//! Echo suppression: programmatic `set_value`/`set_active` (from SSE
//! updates) are wrapped in `#[block_signal]` so they never re-POST; and
//! while a local edit is in flight (debounce pending) remote values for that
//! control are ignored so the daemon echo can't fight the user's drag.

use std::time::Duration;

use castfan_types::DeviceInfo;
use relm4::adw::prelude::*;
use relm4::prelude::*;

use crate::client::Client;

pub struct DeviceRow {
    pub info: DeviceInfo,
    client: Client,
    delay_bounds: (f64, f64),
    vol_gen: u64,
    delay_gen: u64,
    vol_dirty: bool,
    delay_dirty: bool,
    /// Remote state that arrived while a local edit was in flight; applied
    /// once the dirty window closes (otherwise the last daemon update would
    /// be lost and the control would show stale local values forever).
    pending_remote: Option<DeviceInfo>,
}

impl DeviceRow {
    fn apply_remote(&mut self, d: DeviceInfo) {
        if !self.vol_dirty {
            self.info.volume = d.volume;
            self.info.desired_volume = d.desired_volume;
        }
        if !self.delay_dirty {
            self.info.delay_ms = d.delay_ms;
        }
        self.pending_remote = (self.vol_dirty || self.delay_dirty).then(|| d.clone());
        self.info.enabled = d.enabled;
        self.info.state = d.state;
        self.info.name = d.name;
        self.info.ip = d.ip;
        self.info.measured_latency_ms = d.measured_latency_ms;
    }

    fn drain_pending_remote(&mut self) {
        if let Some(d) = self.pending_remote.take() {
            self.apply_remote(d);
        }
    }
}

/// Daemon-side ramp in flight: actual is still traveling toward desired.
fn ramping(info: &DeviceInfo) -> bool {
    info.enabled && (info.desired_volume - info.volume).abs() > 0.025
}

#[derive(Debug, Clone)]
pub enum RowMsg {
    VolumeInput(f64),
    DelayInput(f64),
    EnabledInput(bool),
    /// Authoritative state from the daemon (SSE).
    Remote(DeviceInfo),
    SetBounds(f64, f64),
}

#[derive(Debug)]
pub enum RowCmd {
    VolDebounced { generation: u64, v: f32 },
    DelayDebounced { generation: u64, ms: i64 },
    Posted(Result<(), String>),
}

#[derive(Debug)]
pub enum RowOutput {
    Toast(String),
}

pub struct RowInit {
    pub info: DeviceInfo,
    pub client: Client,
    pub delay_bounds: (f64, f64),
}

const DEBOUNCE: Duration = Duration::from_millis(150);

#[relm4::factory(pub)]
impl FactoryComponent for DeviceRow {
    type Init = RowInit;
    type Input = RowMsg;
    type Output = RowOutput;
    type CommandOutput = RowCmd;
    type ParentWidget = gtk::ListBox;

    view! {
        adw::ActionRow {
            #[watch]
            set_title: &self.info.name,
            #[watch]
            set_subtitle: &{
                let mut subtitle = self.info.state.label().to_string();
                if self.info.state == castfan_types::DeviceState::Connected {
                    if let Some(ms) = self.info.measured_latency_ms {
                        subtitle = format!("{subtitle} · {:.1}s behind live", ms as f64 / 1000.0);
                    }
                }
                if ramping(&self.info) {
                    subtitle =
                        format!("{subtitle} · volume → {:.0}%", self.info.desired_volume * 100.0);
                }
                subtitle
            },

            add_suffix = &gtk::Box {
                set_orientation: gtk::Orientation::Horizontal,
                set_spacing: 10,
                set_valign: gtk::Align::Center,

                gtk::SpinButton::with_range(-3000.0, 57_000.0, 10.0) {
                    set_tooltip_text: Some("Delay in ms — earlier ⟵ 0 ⟶ later"),
                    set_digits: 0,
                    set_width_chars: 6,
                    #[watch]
                    set_range: (self.delay_bounds.0, self.delay_bounds.1),
                    #[watch]
                    #[block_signal(delay_handler)]
                    set_value: self.info.delay_ms as f64,
                    connect_value_changed[sender] => move |spin| {
                        sender.input(RowMsg::DelayInput(spin.value()));
                    } @delay_handler,
                },

                #[name(vol_scale)]
                gtk::Scale::with_range(gtk::Orientation::Horizontal, 0.0, 1.0, 0.01) {
                    set_tooltip_text: Some("Volume (thumb = actual; mark = ramp target)"),
                    set_width_request: 150,
                    #[watch]
                    #[block_signal(vol_handler)]
                    set_value: self.info.volume as f64,
                    connect_value_changed[sender] => move |scale| {
                        sender.input(RowMsg::VolumeInput(scale.value()));
                    } @vol_handler,
                },

                gtk::Switch {
                    set_tooltip_text: Some("Enable this device"),
                    set_valign: gtk::Align::Center,
                    #[watch]
                    #[block_signal(switch_handler)]
                    set_active: self.info.enabled,
                    connect_active_notify[sender] => move |sw| {
                        sender.input(RowMsg::EnabledInput(sw.is_active()));
                    } @switch_handler,
                },
            },
        }
    }

    /// Runs after every view update: maintain the ramp-target mark on the
    /// volume scale (a native GtkScale mark at the desired position).
    fn post_view() {
        widgets.vol_scale.clear_marks();
        if ramping(&self.info) {
            widgets.vol_scale.add_mark(
                self.info.desired_volume as f64,
                gtk::PositionType::Top,
                None,
            );
        }
    }

    fn init_model(init: Self::Init, _index: &DynamicIndex, _sender: FactorySender<Self>) -> Self {
        DeviceRow {
            info: init.info,
            client: init.client,
            delay_bounds: init.delay_bounds,
            vol_gen: 0,
            delay_gen: 0,
            vol_dirty: false,
            delay_dirty: false,
            pending_remote: None,
        }
    }

    fn update(&mut self, msg: Self::Input, sender: FactorySender<Self>) {
        match msg {
            RowMsg::VolumeInput(v) => {
                // Under the finger, thumb and (optimistic) target coincide;
                // the SSE echo separates them again if the device is slow.
                self.info.volume = v as f32;
                self.info.desired_volume = v as f32;
                self.vol_dirty = true;
                self.vol_gen = self.vol_gen.wrapping_add(1);
                let generation = self.vol_gen;
                sender.oneshot_command(async move {
                    tokio::time::sleep(DEBOUNCE).await;
                    RowCmd::VolDebounced {
                        generation,
                        v: v as f32,
                    }
                });
            }
            RowMsg::DelayInput(v) => {
                let ms = v.round() as i64;
                self.info.delay_ms = ms;
                self.delay_dirty = true;
                self.delay_gen = self.delay_gen.wrapping_add(1);
                let generation = self.delay_gen;
                sender.oneshot_command(async move {
                    tokio::time::sleep(DEBOUNCE).await;
                    RowCmd::DelayDebounced { generation, ms }
                });
            }
            RowMsg::EnabledInput(on) => {
                self.info.enabled = on;
                let client = self.client.clone();
                let id = self.info.id.clone();
                sender.oneshot_command(async move {
                    RowCmd::Posted(client.set_enabled(&id, on).await.map_err(|e| e.to_string()))
                });
            }
            RowMsg::Remote(d) => self.apply_remote(d),
            RowMsg::SetBounds(min, max) => {
                self.delay_bounds = (min, max);
            }
        }
    }

    fn update_cmd(&mut self, msg: Self::CommandOutput, sender: FactorySender<Self>) {
        match msg {
            RowCmd::VolDebounced { generation, v } => {
                if generation != self.vol_gen {
                    return; // superseded by a newer drag position
                }
                self.vol_dirty = false;
                self.drain_pending_remote();
                let client = self.client.clone();
                let id = self.info.id.clone();
                sender.oneshot_command(async move {
                    RowCmd::Posted(client.set_volume(&id, v).await.map_err(|e| e.to_string()))
                });
            }
            RowCmd::DelayDebounced { generation, ms } => {
                if generation != self.delay_gen {
                    return;
                }
                self.delay_dirty = false;
                self.drain_pending_remote();
                let client = self.client.clone();
                let id = self.info.id.clone();
                sender.oneshot_command(async move {
                    RowCmd::Posted(client.set_delay(&id, ms).await.map_err(|e| e.to_string()))
                });
            }
            RowCmd::Posted(Err(e)) => {
                let _ = sender.output(RowOutput::Toast(format!("{}: {e}", self.info.name)));
            }
            RowCmd::Posted(Ok(())) => {}
        }
    }
}
