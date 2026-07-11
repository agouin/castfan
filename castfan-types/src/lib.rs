//! Shared API payload types between the castfan daemon and its clients
//! (web UI, GTK app). Kept dependency-light: serde only.
//!
//! Everything the REST API and the SSE event stream exchange lives here so
//! the daemon and the GUI cannot drift.

use serde::{Deserialize, Serialize};

/// Connection lifecycle of a single Cast device, as reported by the daemon.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeviceState {
    /// Device is disabled in config/UI; no session is attempted.
    Disabled,
    /// Enabled but not yet found via mDNS.
    Discovering,
    /// TCP/TLS session being established.
    Connecting,
    /// Session up, media loaded (or loading).
    Connected,
    /// Session dropped; backoff/retry in progress.
    Reconnecting,
    /// Another sender took over the device; we stand down until re-enabled.
    Hijacked,
}

impl DeviceState {
    /// Human-readable label, used as row subtitle in UIs.
    pub fn label(&self) -> &'static str {
        match self {
            DeviceState::Disabled => "Disabled",
            DeviceState::Discovering => "Searching…",
            DeviceState::Connecting => "Connecting…",
            DeviceState::Connected => "Connected",
            DeviceState::Reconnecting => "Reconnecting…",
            DeviceState::Hijacked => "Taken over by another app",
        }
    }
}

/// What kind of output a device is.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    /// A Google Cast device on the LAN (default).
    #[default]
    Cast,
    /// This machine's own audio output.
    Local,
    /// A DLNA/UPnP-AV MediaRenderer (AV receivers, smart TVs, …).
    Dlna,
}

/// One output device as exposed by `GET /api/devices` and SSE `device_changed`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct DeviceInfo {
    /// Stable identifier derived from the configured name (URL-safe slug).
    pub id: String,
    /// Friendly name (matched against the mDNS `fn` property for Cast).
    pub name: String,
    #[serde(default)]
    pub kind: DeviceKind,
    /// Resolved LAN address, if discovered.
    pub ip: Option<String>,
    pub enabled: bool,
    pub state: DeviceState,
    /// ACTUAL volume as last reported by the device, 0.0–1.0. Sliders bind
    /// here so external masters (TV remote, receiver knob) stay visible.
    pub volume: f32,
    /// DESIRED volume (user/config intent) the daemon is driving toward.
    /// Differs from `volume` only while a ramp is in flight.
    #[serde(default)]
    pub desired_volume: f32,
    /// Delay relative to the shared base delay, in milliseconds.
    /// Negative values play *earlier* than the group (bounded by base delay).
    pub delay_ms: i64,
    /// Actual audible lag behind the live write head, in ms, computed from
    /// the device's own playback-position reports (Cast currentTime / DLNA
    /// RelTime). `None` until a report arrives. Approximate after delay
    /// jumps until the next report.
    #[serde(default)]
    pub measured_latency_ms: Option<i64>,
}

/// Source (Spotify) playback state.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackState {
    Playing,
    Paused,
    #[default]
    Idle,
}

/// Current track info, `GET /api/now-playing` and SSE `now_playing_changed`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct NowPlaying {
    pub state: PlaybackState,
    pub title: Option<String>,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub art_url: Option<String>,
}

/// `GET /api/health`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Health {
    pub status: String,
    pub version: String,
    /// Name shown in the Spotify device picker.
    pub spotify_device_name: String,
    pub uptime_s: u64,
    /// Monotonic frame counter of the ring buffer write head (diagnostics).
    pub ring_write_frame: u64,
    /// Shared delay applied to all devices (config value, read-only here).
    pub base_delay_ms: u64,
    /// Valid range for per-device `delay_ms` (clients use it for sliders).
    pub delay_min_ms: i64,
    pub delay_max_ms: i64,
}

/// Body of `POST /api/devices/{id}/volume`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug)]
pub struct SetVolume {
    /// 0.0–1.0
    pub v: f32,
}

/// Body of `POST /api/devices/{id}/delay`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug)]
pub struct SetDelay {
    /// Milliseconds relative to base delay; may be negative down to -base.
    pub ms: i64,
}

/// Body of `POST /api/devices/{id}/enabled`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug)]
pub struct SetEnabled {
    pub on: bool,
}

/// Events emitted on `GET /api/events` (SSE). The SSE `data:` payload is this
/// enum serialized as JSON, tagged by `type`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApiEvent {
    DeviceChanged { device: DeviceInfo },
    NowPlayingChanged { now_playing: NowPlaying },
}

/// Derive the stable device id used in API paths from a configured
/// friendly name: lowercase, alphanumerics kept, everything else collapsed
/// to single dashes. `"Kitchen speaker"` → `"kitchen-speaker"`.
pub fn device_id_from_name(name: &str) -> String {
    let mut id = String::with_capacity(name.len());
    let mut last_dash = true; // suppress leading dash
    for c in name.chars() {
        if c.is_ascii_alphanumeric() {
            id.push(c.to_ascii_lowercase());
            last_dash = false;
        } else if !last_dash {
            id.push('-');
            last_dash = true;
        }
    }
    while id.ends_with('-') {
        id.pop();
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs() {
        assert_eq!(device_id_from_name("Kitchen speaker"), "kitchen-speaker");
        assert_eq!(device_id_from_name("  Living Room TV  "), "living-room-tv");
        assert_eq!(device_id_from_name("Büro!!box"), "b-ro-box");
        assert_eq!(device_id_from_name("ok"), "ok");
    }
}
