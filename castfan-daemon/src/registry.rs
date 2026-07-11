//! Runtime device registry: the single shared view of every configured Cast
//! device. Stream readers poll delay atomically; cast session tasks watch
//! the event bus for changes; the REST API mutates through here so every
//! change is published exactly once.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use castfan_types::{ApiEvent, DeviceInfo, DeviceKind, DeviceState};
use parking_lot::Mutex;

use crate::config::{Config, RuntimeState};
use crate::events::Bus;

pub struct Device {
    pub id: String,
    pub name: String,
    pub kind: DeviceKind,
    enabled: AtomicBool,
    /// f32 volume stored as bits (atomics have no f32 on stable).
    volume_bits: AtomicU64,
    delay_ms: AtomicI64,
    state: Mutex<DeviceState>,
    addr: Mutex<Option<SocketAddr>>,
    /// Cache-buster appended to the stream URL; bumped on every LOAD.
    nonce: AtomicU64,
}

impl Device {
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub fn volume(&self) -> f32 {
        f32::from_bits(self.volume_bits.load(Ordering::Relaxed) as u32)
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

    pub fn info(&self) -> DeviceInfo {
        DeviceInfo {
            id: self.id.clone(),
            name: self.name.clone(),
            kind: self.kind,
            ip: self.addr().map(|a| a.ip().to_string()),
            enabled: self.enabled(),
            state: self.state(),
            volume: self.volume(),
            delay_ms: self.delay_ms(),
        }
    }
}

pub struct Registry {
    devices: Vec<Arc<Device>>,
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
                let volume = ov
                    .and_then(|o| o.volume)
                    .unwrap_or(d.volume)
                    .clamp(0.0, 1.0);
                let (min, max) = cfg.delay_bounds();
                let delay_ms = ov
                    .and_then(|o| o.delay_ms)
                    .unwrap_or(d.delay_ms)
                    .clamp(min, max);
                Arc::new(Device {
                    id,
                    name: d.name.clone(),
                    kind: d.kind,
                    enabled: AtomicBool::new(enabled),
                    volume_bits: AtomicU64::new(volume.to_bits() as u64),
                    delay_ms: AtomicI64::new(delay_ms),
                    state: Mutex::new(if enabled {
                        DeviceState::Discovering
                    } else {
                        DeviceState::Disabled
                    }),
                    addr: Mutex::new(None),
                    nonce: AtomicU64::new(0),
                })
            })
            .collect();
        Registry {
            devices,
            base_delay_ms: cfg.daemon.base_delay_ms,
            delay_bounds: cfg.delay_bounds(),
            bus,
        }
    }

    pub fn all(&self) -> &[Arc<Device>] {
        &self.devices
    }

    pub fn get(&self, id: &str) -> Option<Arc<Device>> {
        self.devices.iter().find(|d| d.id == id).cloned()
    }

    pub fn snapshot(&self) -> Vec<DeviceInfo> {
        self.devices.iter().map(|d| d.info()).collect()
    }

    /// Current runtime values as a persistable override set.
    pub fn runtime_state(&self) -> RuntimeState {
        let mut st = RuntimeState::default();
        for d in &self.devices {
            st.devices.insert(
                d.id.clone(),
                crate::config::DeviceOverride {
                    volume: Some(d.volume()),
                    delay_ms: Some(d.delay_ms()),
                    enabled: Some(d.enabled()),
                },
            );
        }
        st
    }

    fn publish(&self, device: &Device) {
        // Errors just mean no subscribers; fine.
        let _ = self.bus.send(ApiEvent::DeviceChanged { device: device.info() });
    }

    pub fn set_volume(&self, id: &str, v: f32) -> Result<DeviceInfo, RegistryError> {
        if !(0.0..=1.0).contains(&v) || v.is_nan() {
            return Err(RegistryError::InvalidValue("volume must be 0.0–1.0".into()));
        }
        let d = self.get(id).ok_or(RegistryError::UnknownDevice)?;
        d.volume_bits.store(v.to_bits() as u64, Ordering::Relaxed);
        self.publish(&d);
        Ok(d.info())
    }

    /// Volume observed from the device itself (physical buttons, other
    /// remotes). Updates state + publishes, but no API validation error.
    pub fn observe_volume(&self, id: &str, v: f32) {
        if let Some(d) = self.get(id) {
            let v = v.clamp(0.0, 1.0);
            if (d.volume() - v).abs() > 0.005 {
                d.volume_bits.store(v.to_bits() as u64, Ordering::Relaxed);
                self.publish(&d);
            }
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
            *st = if on { DeviceState::Discovering } else { DeviceState::Disabled };
        }
        self.publish(&d);
        Ok(d.info())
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
            DeviceOverride { volume: Some(0.9), delay_ms: Some(-100), enabled: None },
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
                assert_eq!(device.volume, 0.25);
            }
            other => panic!("unexpected event {other:?}"),
        }

        // Unchanged state does not spam the bus.
        reg.set_state("kitchen-speaker", DeviceState::Discovering);
        assert!(rx.try_recv().is_err());

        let st = reg.runtime_state();
        assert_eq!(st.devices["kitchen-speaker"].volume, Some(0.25));
    }
}
