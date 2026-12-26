//! TOML config (user-authored, kept pristine) + runtime state file
//! (volume/delay/enabled changes made through the API, persisted separately).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub daemon: DaemonConfig,
    #[serde(default)]
    pub spotify: SpotifyConfig,
    #[serde(default)]
    pub devices: Vec<DeviceConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonConfig {
    /// HTTP bind address (REST + web UI + audio streams).
    #[serde(default = "d_bind")]
    pub bind: String,
    /// Shared delay applied to every device, so per-device trim can go
    /// negative (range effectively ±base). Milliseconds.
    #[serde(default = "d_base_delay")]
    pub base_delay_ms: u64,
    /// Ring buffer length in seconds.
    #[serde(default = "d_buffer_seconds")]
    pub buffer_seconds: u64,
    /// Host (IP or name) Cast devices use to reach this daemon's stream
    /// URLs. Autodetected per device when unset (recommended).
    #[serde(default)]
    pub advertise_host: Option<String>,
    /// Where runtime slider changes are persisted.
    /// Default: `<config dir>/castfan.state.toml`.
    #[serde(default)]
    pub state_file: Option<PathBuf>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        DaemonConfig {
            bind: d_bind(),
            base_delay_ms: d_base_delay(),
            buffer_seconds: d_buffer_seconds(),
            advertise_host: None,
            state_file: None,
        }
    }
}

/// Which Spotify client feeds the ring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpotifyBackend {
    /// Soloist when its binary is installed, librespot otherwise.
    #[default]
    Auto,
    /// Spotify's official headless client (needs PipeWire/PulseAudio).
    Soloist,
    /// Embedded librespot. Spotify refuses it audio keys on many accounts.
    Librespot,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SpotifyConfig {
    #[serde(default)]
    pub backend: SpotifyBackend,
    /// Soloist binary. Default: `soloist` on `$PATH` or in `~/.local/bin`.
    #[serde(default)]
    pub soloist_path: Option<PathBuf>,
    /// Soloist data directory (API key, login). Default: Soloist's own.
    #[serde(default)]
    pub soloist_data_dir: Option<PathBuf>,
    /// Name shown in the Spotify device picker.
    #[serde(default = "d_device_name")]
    pub device_name: String,
    /// Spotify stream bitrate: 96, 160 or 320 kbit/s (librespot only).
    #[serde(default = "d_bitrate")]
    pub bitrate: u16,
    /// Credential/audio cache directory.
    /// Default: `$XDG_CACHE_HOME/castfan` (or `~/.cache/castfan`).
    #[serde(default)]
    pub cache_dir: Option<PathBuf>,
}

impl Default for SpotifyConfig {
    fn default() -> Self {
        SpotifyConfig {
            backend: SpotifyBackend::default(),
            soloist_path: None,
            soloist_data_dir: None,
            device_name: d_device_name(),
            bitrate: d_bitrate(),
            cache_dir: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceConfig {
    /// Friendly name; for Cast devices it is matched against the mDNS `fn`
    /// TXT property.
    pub name: String,
    /// `"cast"` (default) or `"local"` (this machine's audio output).
    #[serde(default, rename = "type")]
    pub kind: castfan_types::DeviceKind,
    #[serde(default = "d_true")]
    pub enabled: bool,
    /// 0.0–1.0. PRESENCE of this key makes castfan authoritative for the
    /// device's volume: it asserts this value (or the persisted slider
    /// value) at startup and on every reconnect. Absent → castfan meets
    /// the device at whatever volume it already has and only ramps when a
    /// slider moves. `volume = 0` is authoritative zero, not absent.
    #[serde(default)]
    pub volume: Option<f32>,
    /// Milliseconds relative to base delay (may be negative down to -base).
    #[serde(default)]
    pub delay_ms: i64,
    /// The device's own inherent buffering latency in ms, SUBTRACTED from
    /// stream priming so it doesn't stack on top of base+delay. With this
    /// set correctly for every device (cast ≈5000, dlna ≈10000, local 0),
    /// trims converge to ~0 and `base_delay_ms` becomes the single
    /// end-to-end latency knob (its useful floor = the slowest enabled
    /// device's inherent latency). Default when omitted: 0 for configured
    /// devices (legacy behavior), kind-based for discovered ones.
    #[serde(default)]
    pub latency_ms: Option<u64>,
    /// Show live track metadata (title/artist/art) on this device's display.
    /// Costs a stream re-LOAD per track change: ~1 s dropout and ~1 s of
    /// sync wobble on THIS device — enable for TVs, leave off for speakers.
    #[serde(default)]
    pub metadata: bool,
}

fn d_bind() -> String {
    "0.0.0.0:8977".into()
}
fn d_base_delay() -> u64 {
    3000
}
fn d_buffer_seconds() -> u64 {
    60
}
fn d_device_name() -> String {
    "Whole Home".into()
}
fn d_bitrate() -> u16 {
    320
}
fn d_true() -> bool {
    true
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Config> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let cfg: Config =
            toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if !matches!(self.spotify.bitrate, 96 | 160 | 320) {
            bail!("spotify.bitrate must be 96, 160 or 320");
        }
        if self.daemon.buffer_seconds < 10 {
            bail!("daemon.buffer_seconds must be at least 10");
        }
        if self.daemon.base_delay_ms + 5000 > self.daemon.buffer_seconds * 1000 {
            bail!(
                "daemon.base_delay_ms ({}) must leave 5 s of ring headroom \
                 (at most buffer_seconds*1000 - 5000 = {})",
                self.daemon.base_delay_ms,
                self.daemon.buffer_seconds * 1000 - 5000
            );
        }
        let (min, max) = self.delay_bounds();
        let mut seen = BTreeMap::new();
        for d in &self.devices {
            let id = castfan_types::device_id_from_name(&d.name);
            if id.is_empty() {
                bail!("device name {:?} produces an empty id", d.name);
            }
            if let Some(prev) = seen.insert(id.clone(), &d.name) {
                bail!("devices {:?} and {:?} collide on id {:?}", prev, d.name, id);
            }
            if let Some(v) = d.volume {
                if !(0.0..=1.0).contains(&v) {
                    bail!("device {:?}: volume must be within 0.0–1.0", d.name);
                }
            }
            if d.delay_ms < min || d.delay_ms > max {
                bail!("device {:?}: delay_ms must be within {min}..={max}", d.name);
            }
        }
        Ok(())
    }

    /// Valid per-device `delay_ms` range given base delay and ring length:
    /// total delay (base + device) must stay within `[0, buffer - 5 s]`
    /// (validate() guarantees the base itself fits).
    pub fn delay_bounds(&self) -> (i64, i64) {
        let base = self.daemon.base_delay_ms as i64;
        let max_total = self.daemon.buffer_seconds as i64 * 1000 - 5000;
        (-base, max_total - base)
    }

    /// Resolved runtime-state file path.
    pub fn state_path(&self, config_path: &Path) -> PathBuf {
        self.daemon.state_file.clone().unwrap_or_else(|| {
            config_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("castfan.state.toml")
        })
    }

    /// Resolved credential cache directory.
    pub fn cache_dir(&self) -> PathBuf {
        self.spotify.cache_dir.clone().unwrap_or_else(|| {
            std::env::var_os("XDG_CACHE_HOME")
                .map(PathBuf::from)
                .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache")))
                .unwrap_or_else(|| PathBuf::from("."))
                .join("castfan")
        })
    }
}

/// Runtime overrides persisted when sliders move. Keyed by device id.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RuntimeState {
    #[serde(default)]
    pub devices: BTreeMap<String, DeviceOverride>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct DeviceOverride {
    pub volume: Option<f32>,
    pub delay_ms: Option<i64>,
    pub enabled: Option<bool>,
}

impl RuntimeState {
    /// Missing or unreadable file → pristine state (config values win).
    pub fn load(path: &Path) -> RuntimeState {
        match std::fs::read_to_string(path) {
            Ok(raw) => toml::from_str(&raw).unwrap_or_else(|e| {
                tracing::warn!("ignoring corrupt state file {}: {e}", path.display());
                RuntimeState::default()
            }),
            Err(_) => RuntimeState::default(),
        }
    }

    /// Atomic save (tmp + rename).
    pub fn save(&self, path: &Path) -> anyhow::Result<()> {
        let raw = toml::to_string_pretty(self)?;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let tmp = path.with_extension("toml.tmp");
        std::fs::write(&tmp, raw)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses_with_defaults() {
        let cfg: Config = toml::from_str(
            r#"
            [daemon]
            bind = "0.0.0.0:8977"
            base_delay_ms = 3000
            buffer_seconds = 60

            [spotify]
            device_name = "Whole Home"
            bitrate = 320

            [[devices]]
            name = "Kitchen speaker"
            enabled = true
            volume = 0.6
            delay_ms = 0

            [[devices]]
            name = "Living Room TV"
            "#,
        )
        .unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.devices.len(), 2);
        // No volume key → castfan is not authoritative for that device.
        assert_eq!(cfg.devices[1].volume, None);
        assert_eq!(cfg.devices[0].volume, Some(0.6));
        assert!(cfg.devices[1].enabled);
        assert_eq!(cfg.delay_bounds(), (-3000, 52_000));
    }

    #[test]
    fn empty_config_is_valid() {
        let cfg: Config = toml::from_str("").unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.daemon.bind, "0.0.0.0:8977");
        assert_eq!(cfg.daemon.base_delay_ms, 3000);
        assert_eq!(cfg.spotify.device_name, "Whole Home");
        assert_eq!(cfg.spotify.backend, SpotifyBackend::Auto);
    }

    #[test]
    fn backend_names() {
        let cfg: Config = toml::from_str("[spotify]\nbackend = \"soloist\"").unwrap();
        assert_eq!(cfg.spotify.backend, SpotifyBackend::Soloist);
        assert!(toml::from_str::<Config>("[spotify]\nbackend = \"nope\"").is_err());
    }

    #[test]
    fn rejects_bad_values() {
        let cfg: Config = toml::from_str(
            r#"
            [[devices]]
            name = "A"
            volume = 1.5
            "#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());

        let cfg: Config = toml::from_str(
            r#"
            [[devices]]
            name = "Same!"
            [[devices]]
            name = "same"
            "#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());

        let cfg: Config = toml::from_str(
            r#"
            [[devices]]
            name = "A"
            delay_ms = -4000
            "#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());

        // Base delay must leave ring headroom, or stream readers could
        // anchor outside the ring entirely.
        let cfg: Config = toml::from_str(
            r#"
            [daemon]
            base_delay_ms = 8000
            buffer_seconds = 10
            "#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn state_roundtrip() {
        let dir = std::env::temp_dir().join(format!("castfan-test-{}", std::process::id()));
        let path = dir.join("state.toml");
        let mut st = RuntimeState::default();
        st.devices.insert(
            "kitchen-speaker".into(),
            DeviceOverride {
                volume: Some(0.8),
                delay_ms: Some(-250),
                enabled: Some(false),
            },
        );
        st.save(&path).unwrap();
        assert_eq!(RuntimeState::load(&path), st);
        std::fs::remove_dir_all(&dir).ok();
    }
}
