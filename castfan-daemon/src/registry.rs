//! Runtime device registry: the single shared view of every output device —
//! configured ones from birth, discovered ones (mDNS/SSDP) added live as
//! disabled entries the user can enable. Stream readers poll delay
//! atomically; session tasks watch the event bus for changes; the REST API
//! mutates through here so every change is published exactly once.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use castfan_types::{ApiEvent, DeviceInfo, DeviceKind, DeviceState};
use parking_lot::{Mutex, RwLock};

use crate::config::{Config, RuntimeState};
use crate::events::Bus;

pub struct Device {
    pub id: String,
    pub name: String,
    pub kind: DeviceKind,
    /// Live track metadata on this device's display (config `metadata`).
    pub metadata: bool,
    enabled: AtomicBool,
    /// Last known ACTUAL volume (device-observed for Cast; what UIs show).
    /// f32 stored as bits (atomics have no f32 on stable).
    volume_bits: AtomicU64,
    /// DESIRED volume — user/config intent. For Cast devices the volume
    /// controller drives the device toward this (slow HDMI-ARC chains take
    /// many requests); for Local it applies instantly. Persisted.
    desired_volume_bits: AtomicU64,
    /// Whether castfan asserts the desired volume at startup/reconnect
    /// (config had a `volume` key, or the device is local). Without it the
    /// daemon meets the device at its current volume and only ramps on
    /// explicit slider input.
    pub authoritative_volume: bool,
    delay_ms: AtomicI64,
    state: Mutex<DeviceState>,
    addr: Mutex<Option<SocketAddr>>,
    /// Cache-buster appended to the stream URL; bumped on every LOAD.
    nonce: AtomicU64,
    /// Inherent device buffering (ms), subtracted from stream priming so
    /// device buffers don't stack on top of base+delay.
    pub latency_ms: u64,
    /// Frame index of the FIRST sample byte of the current stream response
    /// (adjusted on delay jumps), for latency measurement: the device's
    /// reported playback position maps to `epoch + position×rate`.
    /// i64::MIN = no active stream.
    stream_epoch_frame: AtomicI64,
    /// Measured audible lag in ms (from device position reports);
    /// i64::MIN = unknown.
    measured_latency_ms: AtomicI64,
    /// Target of the volume controller's active ramp (0 = none;
    /// else f32 bits + 1). While set, observed volumes AT the target are
    /// held back until confirmed by a consecutive report — HDMI-ARC chains
    /// echo a requested value once before reverting to their real level,
    /// and publishing the echo makes UIs flicker.
    ramp_target_enc: AtomicU64,
    observe_pending_at_target: AtomicBool,
}

impl Device {
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub fn volume(&self) -> f32 {
        f32::from_bits(self.volume_bits.load(Ordering::Relaxed) as u32)
    }
    pub fn desired_volume(&self) -> f32 {
        f32::from_bits(self.desired_volume_bits.load(Ordering::Relaxed) as u32)
    }
    pub fn delay_ms(&self) -> i64 {
        self.delay_ms.load(Ordering::Relaxed)
    }
    pub fn state(&self) -> DeviceState {
        *self.state.lock()
    }
    pub fn addr(&self) -> Option<SocketAddr> {
        *self.addr.lock()
    }
    pub fn bump_nonce(&self) -> u64 {
        self.nonce.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Stream reader bookkeeping for latency measurement: set on anchor,
    /// shifted on delay jumps (a jump of +Δ frames back means subsequent
    /// bytes replay older audio → epoch moves by −Δ).
    pub fn set_stream_epoch(&self, anchor_frame: i64) {
        self.stream_epoch_frame
            .store(anchor_frame, Ordering::Relaxed);
    }
    pub fn adjust_stream_epoch(&self, delta_frames: i64) {
        let cur = self.stream_epoch_frame.load(Ordering::Relaxed);
        if cur != i64::MIN {
            self.stream_epoch_frame
                .store(cur + delta_frames, Ordering::Relaxed);
        }
    }
    pub fn stream_epoch(&self) -> Option<i64> {
        match self.stream_epoch_frame.load(Ordering::Relaxed) {
            i64::MIN => None,
            v => Some(v),
        }
    }

    pub fn set_measured_latency_ms(&self, ms: i64) {
        self.measured_latency_ms.store(ms, Ordering::Relaxed);
    }
    pub fn measured_latency_ms(&self) -> Option<i64> {
        match self.measured_latency_ms.load(Ordering::Relaxed) {
            i64::MIN => None,
            v => Some(v),
        }
    }

    /// The volume controller marks its active ramp target here so
    /// [`Registry::observe_volume`] can filter target echoes.
    pub fn set_ramp_target(&self, target: Option<f32>) {
        let enc = match target {
            Some(v) => v.to_bits() as u64 + 1,
            None => 0,
        };
        if self.ramp_target_enc.swap(enc, Ordering::Relaxed) != enc {
            self.observe_pending_at_target
                .store(false, Ordering::Relaxed);
        }
    }

    fn ramp_target(&self) -> Option<f32> {
        match self.ramp_target_enc.load(Ordering::Relaxed) {
            0 => None,
            enc => Some(f32::from_bits((enc - 1) as u32)),
        }
    }

    pub fn info(&self) -> DeviceInfo {
        DeviceInfo {
            id: self.id.clone(),
            name: self.name.clone(),
            kind: self.kind,
            ip: self.addr().map(|a| a.ip().to_string()),
            enabled: self.enabled(),
            state: self.state(),
            volume: self.volume(),
            desired_volume: self.desired_volume(),
            delay_ms: self.delay_ms(),
            measured_latency_ms: self.measured_latency_ms(),
        }
    }
}

pub struct Registry {
    devices: RwLock<Vec<Arc<Device>>>,
    /// Persisted runtime overrides, kept so devices discovered later can
    /// pick up their saved enabled/delay values.
    overrides: RuntimeState,
    pub base_delay_ms: u64,
    /// Valid per-device delay range (from config bounds).
    pub delay_bounds: (i64, i64),
    bus: Bus,
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("unknown device")]
    UnknownDevice,
    #[error("{0}")]
    InvalidValue(String),
}

impl Registry {
    /// Build from config, applying persisted runtime overrides on top.
    pub fn new(cfg: &Config, state: &RuntimeState, bus: Bus) -> Registry {
        let devices = cfg
            .devices
            .iter()
            .map(|d| {
                let id = castfan_types::device_id_from_name(&d.name);
                let ov = state.devices.get(&id);
                let enabled = ov.and_then(|o| o.enabled).unwrap_or(d.enabled);
                // Local outputs are inherently ours to control; Cast devices
                // are authoritative only when the config names a volume.
                let authoritative_volume = d.kind == DeviceKind::Local || d.volume.is_some();
                // Persisted slider values only matter when authoritative;
                // otherwise 0.5 is a display placeholder until the device
                // reports its real volume.
                let volume = if authoritative_volume {
                    ov.and_then(|o| o.volume)
                        .or(d.volume)
                        .unwrap_or(0.5)
                        .clamp(0.0, 1.0)
                } else {
                    0.5
                };
                let (min, max) = cfg.delay_bounds();
                let delay_ms = ov
                    .and_then(|o| o.delay_ms)
                    .unwrap_or(d.delay_ms)
                    .clamp(min, max);
                Arc::new(Device {
                    id,
                    name: d.name.clone(),
                    kind: d.kind,
                    metadata: d.metadata,
                    enabled: AtomicBool::new(enabled),
                    volume_bits: AtomicU64::new(volume.to_bits() as u64),
                    desired_volume_bits: AtomicU64::new(volume.to_bits() as u64),
                    authoritative_volume,
                    delay_ms: AtomicI64::new(delay_ms),
                    state: Mutex::new(if enabled {
                        DeviceState::Discovering
                    } else {
                        DeviceState::Disabled
                    }),
                    addr: Mutex::new(None),
                    nonce: AtomicU64::new(0),
                    // Configured devices default to 0 (legacy behavior);
                    // set latency_ms explicitly to stop device buffering
                    // stacking on top of base+delay.
                    latency_ms: d.latency_ms.unwrap_or(0),
                    stream_epoch_frame: AtomicI64::new(i64::MIN),
                    measured_latency_ms: AtomicI64::new(i64::MIN),
                    ramp_target_enc: AtomicU64::new(0),
                    observe_pending_at_target: AtomicBool::new(false),
                })
            })
            .collect();
        Registry {
            devices: RwLock::new(devices),
            overrides: state.clone(),
            base_delay_ms: cfg.daemon.base_delay_ms,
            delay_bounds: cfg.delay_bounds(),
            bus,
        }
    }

    /// Add a device found on the network but absent from the config. It
    /// appears in UIs as DISABLED (non-authoritative volume, delay 0)
    /// unless persisted overrides say otherwise — enabling it once means it
    /// auto-connects whenever it is rediscovered. Returns `None` if the id
    /// already exists (config-listed or discovered earlier, any kind).
    pub fn add_discovered(&self, name: &str, kind: DeviceKind) -> Option<Arc<Device>> {
        let id = castfan_types::device_id_from_name(name);
        if id.is_empty() {
            return None;
        }
        let mut devices = self.devices.write();
        if let Some(existing) = devices.iter().find(|d| d.id == id) {
            if existing.kind != kind {
                tracing::debug!(
                    %id, ?kind, existing = ?existing.kind,
                    "discovered device collides with an existing id; keeping the existing one"
                );
            }
            return None;
        }
        let ov = self.overrides.devices.get(&id);
        let enabled = ov.and_then(|o| o.enabled).unwrap_or(false);
        let (min, max) = self.delay_bounds;
        let delay_ms = ov.and_then(|o| o.delay_ms).unwrap_or(0).clamp(min, max);
        let device = Arc::new(Device {
            id,
            name: name.to_string(),
            kind,
            metadata: false,
            enabled: AtomicBool::new(enabled),
            volume_bits: AtomicU64::new(0.5f32.to_bits() as u64),
            desired_volume_bits: AtomicU64::new(0.5f32.to_bits() as u64),
            authoritative_volume: false,
            delay_ms: AtomicI64::new(delay_ms),
            state: Mutex::new(if enabled {
                DeviceState::Discovering
            } else {
                DeviceState::Disabled
            }),
            addr: Mutex::new(None),
            nonce: AtomicU64::new(0),
            // Discovered devices have no legacy trims to preserve — start
            // them with typical inherent latencies for their protocol.
            latency_ms: match kind {
                DeviceKind::Cast => 5000,
                DeviceKind::Dlna => 10_000,
                DeviceKind::Local => 0,
            },
            stream_epoch_frame: AtomicI64::new(i64::MIN),
            measured_latency_ms: AtomicI64::new(i64::MIN),
            ramp_target_enc: AtomicU64::new(0),
            observe_pending_at_target: AtomicBool::new(false),
        });
        devices.push(device.clone());
        drop(devices);
        tracing::info!(device = %device.id, ?kind, enabled, "discovered new device");
        self.publish(&device);
        Some(device)
    }

    pub fn all(&self) -> Vec<Arc<Device>> {
        self.devices.read().clone()
    }

    pub fn get(&self, id: &str) -> Option<Arc<Device>> {
        self.devices.read().iter().find(|d| d.id == id).cloned()
    }

    pub fn snapshot(&self) -> Vec<DeviceInfo> {
        self.devices.read().iter().map(|d| d.info()).collect()
    }

    /// Current runtime values as a persistable override set. Seeded from
    /// the startup overrides so saved settings of discovered devices that
    /// are NOT currently present (powered off, not yet re-scanned) survive
    /// rewrites — without this, any slider move would erase e.g. the
    /// persisted enabled=true of an absent renderer.
    pub fn runtime_state(&self) -> RuntimeState {
        let mut st = self.overrides.clone();
        for d in self.all() {
            st.devices.insert(
                d.id.clone(),
                crate::config::DeviceOverride {
                    // Persist intent, not transient device-reported values —
                    // and only where castfan owns the volume at all.
                    volume: d.authoritative_volume.then(|| d.desired_volume()),
                    delay_ms: Some(d.delay_ms()),
                    enabled: Some(d.enabled()),
                },
            );
        }
        st
    }

    fn publish(&self, device: &Device) {
        // Errors just mean no subscribers; fine.
        let _ = self.bus.send(ApiEvent::DeviceChanged {
            device: device.info(),
        });
    }

    /// Set the DESIRED volume (user intent). For Local devices this is also
    /// the actual volume (applied instantly in the audio callback); for Cast
    /// devices the volume controller ramps the device toward it, and the
    /// displayed `volume` keeps tracking what the device reports.
    pub fn set_volume(&self, id: &str, v: f32) -> Result<DeviceInfo, RegistryError> {
        if !(0.0..=1.0).contains(&v) || v.is_nan() {
            return Err(RegistryError::InvalidValue("volume must be 0.0–1.0".into()));
        }
        let d = self.get(id).ok_or(RegistryError::UnknownDevice)?;
        d.desired_volume_bits
            .store(v.to_bits() as u64, Ordering::Relaxed);
        if d.kind == DeviceKind::Local {
            d.volume_bits.store(v.to_bits() as u64, Ordering::Relaxed);
        }
        self.publish(&d);
        Ok(d.info())
    }

    /// The volume controller adopts an externally-set volume as the new
    /// intent (so reconnects restore the current shared truth, not a stale
    /// target). CAS so a racing user slider change always wins; returns
    /// whether the adoption happened. No publish — nothing displayed moves.
    pub fn adopt_volume(&self, id: &str, expected_desired: f32, new_desired: f32) -> bool {
        let Some(d) = self.get(id) else { return false };
        d.desired_volume_bits
            .compare_exchange(
                expected_desired.to_bits() as u64,
                new_desired.to_bits() as u64,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Volume observed from the device itself (physical buttons, other
    /// remotes). Updates state + publishes, but no API validation error.
    ///
    /// While a ramp is active, a report AT the target is only accepted once
    /// the NEXT report is also at target: slow chains (HDMI-ARC) echo the
    /// requested value once per request before reverting to their real
    /// level, and publishing those echoes strobes the UIs. Genuine
    /// convergence confirms within one extra report.
    pub fn observe_volume(&self, id: &str, v: f32) {
        let Some(d) = self.get(id) else { return };
        let v = v.clamp(0.0, 1.0);
        if let Some(target) = d.ramp_target() {
            if (v - target).abs() <= 0.02 {
                if !d.observe_pending_at_target.swap(true, Ordering::Relaxed) {
                    return; // first at-target report: unconfirmed echo
                }
            } else {
                d.observe_pending_at_target.store(false, Ordering::Relaxed);
            }
        }
        if (d.volume() - v).abs() > 0.005 {
            d.volume_bits.store(v.to_bits() as u64, Ordering::Relaxed);
            self.publish(&d);
        }
    }

    pub fn set_delay(&self, id: &str, ms: i64) -> Result<DeviceInfo, RegistryError> {
        let (min, max) = self.delay_bounds;
        if ms < min || ms > max {
            return Err(RegistryError::InvalidValue(format!(
                "delay_ms must be within {min}..={max}"
            )));
        }
        let d = self.get(id).ok_or(RegistryError::UnknownDevice)?;
        d.delay_ms.store(ms, Ordering::Relaxed);
        self.publish(&d);
        Ok(d.info())
    }

    pub fn set_enabled(&self, id: &str, on: bool) -> Result<DeviceInfo, RegistryError> {
        let d = self.get(id).ok_or(RegistryError::UnknownDevice)?;
        d.enabled.store(on, Ordering::Relaxed);
        // Session supervisor owns the detailed lifecycle; reflect intent
        // immediately so UIs don't lag.
        {
            let mut st = d.state.lock();
            *st = if on {
                DeviceState::Discovering
            } else {
                DeviceState::Disabled
            };
        }
        self.publish(&d);
        Ok(d.info())
    }

    /// Store + publish a device's measured audible latency (only when it
    /// moved by ≥250 ms — measurement jitter shouldn't spam the bus).
    pub fn set_measured_latency(&self, id: &str, ms: i64) {
        if let Some(d) = self.get(id) {
            let changed = match d.measured_latency_ms() {
                Some(prev) => (prev - ms).abs() >= 250,
                None => true,
            };
            if changed {
                d.set_measured_latency_ms(ms);
                self.publish(&d);
            }
        }
    }

    /// Used by cast sessions / discovery to report progress.
    pub fn set_state(&self, id: &str, state: DeviceState) {
        if let Some(d) = self.get(id) {
            let changed = {
                let mut st = d.state.lock();
                let changed = *st != state;
                *st = state;
                changed
            };
            if changed {
                self.publish(&d);
            }
        }
    }

    pub fn set_addr(&self, id: &str, addr: Option<SocketAddr>) {
        if let Some(d) = self.get(id) {
            let changed = {
                let mut a = d.addr.lock();
                let changed = *a != addr;
                *a = addr;
                changed
            };
            if changed {
                self.publish(&d);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DeviceOverride;
    use crate::events::new_bus;

    fn test_config() -> Config {
        toml::from_str(
            r#"
            [[devices]]
            name = "Kitchen speaker"
            volume = 0.6
            [[devices]]
            name = "Bedroom"
            enabled = false
            [[devices]]
            name = "This computer"
            type = "local"
            volume = 0.4
            "#,
        )
        .unwrap()
    }

    #[test]
    fn overrides_apply_over_config() {
        let cfg = test_config();
        let mut st = RuntimeState::default();
        st.devices.insert(
            "kitchen-speaker".into(),
            DeviceOverride {
                volume: Some(0.9),
                delay_ms: Some(-100),
                enabled: None,
            },
        );
        let reg = Registry::new(&cfg, &st, new_bus());
        let d = reg.get("kitchen-speaker").unwrap();
        assert_eq!(d.volume(), 0.9);
        assert_eq!(d.delay_ms(), -100);
        assert!(d.enabled());
        let b = reg.get("bedroom").unwrap();
        assert!(!b.enabled());
        assert_eq!(b.state(), DeviceState::Disabled);
    }

    #[test]
    fn mutations_publish_and_validate() {
        let cfg = test_config();
        let bus = new_bus();
        let mut rx = bus.subscribe();
        let reg = Registry::new(&cfg, &RuntimeState::default(), bus);

        assert!(reg.set_volume("kitchen-speaker", 1.5).is_err());
        assert!(reg.set_volume("nope", 0.5).is_err());
        assert!(reg.set_delay("kitchen-speaker", -99_999).is_err());

        reg.set_volume("kitchen-speaker", 0.25).unwrap();
        match rx.try_recv().unwrap() {
            ApiEvent::DeviceChanged { device } => {
                assert_eq!(device.id, "kitchen-speaker");
                // Cast: the DESIRED volume changes; the displayed (actual)
                // volume only moves when the device reports it.
                assert_eq!(device.volume, 0.6);
                assert_eq!(device.desired_volume, 0.25);
            }
            other => panic!("unexpected event {other:?}"),
        }
        let d = reg.get("kitchen-speaker").unwrap();
        assert_eq!(d.desired_volume(), 0.25);
        assert_eq!(d.volume(), 0.6);
        // Device reports progress → actual follows.
        reg.observe_volume("kitchen-speaker", 0.25);
        assert_eq!(d.volume(), 0.25);

        // Local devices apply instantly: desired == actual.
        reg.set_volume("this-computer", 0.9).unwrap();
        let l = reg.get("this-computer").unwrap();
        assert_eq!(l.volume(), 0.9);
        assert_eq!(l.desired_volume(), 0.9);

        // ARC echo filter: during a ramp, a report AT the target only
        // publishes once confirmed by the next consecutive report.
        let d = reg.get("kitchen-speaker").unwrap();
        reg.observe_volume("kitchen-speaker", 0.6); // baseline actual
        d.set_ramp_target(Some(0.2));
        reg.observe_volume("kitchen-speaker", 0.2); // echo → suppressed
        assert_eq!(d.volume(), 0.6);
        reg.observe_volume("kitchen-speaker", 0.5); // real level → published
        assert_eq!(d.volume(), 0.5);
        reg.observe_volume("kitchen-speaker", 0.2); // echo again → suppressed
        assert_eq!(d.volume(), 0.5);
        reg.observe_volume("kitchen-speaker", 0.21); // consecutive at-target → real
        assert_eq!(d.volume(), 0.21);
        // Ramp over: reports pass through unfiltered.
        d.set_ramp_target(None);
        reg.observe_volume("kitchen-speaker", 0.8);
        assert_eq!(d.volume(), 0.8);

        // Unchanged state does not spam the bus.
        while rx.try_recv().is_ok() {} // drain events from the block above
        reg.set_state("kitchen-speaker", DeviceState::Discovering);
        assert!(rx.try_recv().is_err());

        let st = reg.runtime_state();
        assert_eq!(st.devices["kitchen-speaker"].volume, Some(0.25));
    }
}
