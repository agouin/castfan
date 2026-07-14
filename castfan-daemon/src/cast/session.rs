//! One Cast device session = one dedicated OS thread owning the (blocking,
//! `!Send`) `CastDevice` connection. The thread does BOTH the receive loop
//! and command execution — rust_cast's command helpers read the socket
//! internally, so a concurrent `receive()` from another thread would steal
//! their responses and hang the protocol.
//!
//! Commands arrive via `std::sync::mpsc` and are drained after every
//! inbound message. The device PINGs every ~5 s, which bounds command
//! latency (there is no socket read timeout API); latency-sensitive volume
//! changes therefore bypass this thread via transient connections (see
//! `cast::apply_volume`).
//!
//! rust_cast exposes no socket timeout, so a silently-dead peer (power cut,
//! IP change) blocks `receive()` indefinitely. The thread reports liveness
//! through an `activity` timestamp; the supervisor abandons unresponsive
//! threads (they die whenever the kernel gives up on the socket) and starts
//! a fresh session — which is why sessions run on plain detached threads,
//! never `spawn_blocking` (an abandoned blocking task would stall runtime
//! shutdown forever).

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, TryRecvError};
use std::sync::Arc;

use castfan_types::{DeviceState, NowPlaying};
use parking_lot::Mutex;
use rust_cast::channels::connection::ConnectionResponse;
use rust_cast::channels::heartbeat::HeartbeatResponse;
use rust_cast::channels::media::{
    IdleReason, Image, Media, MediaResponse, Metadata, MusicTrackMediaMetadata, PlayerState,
    StreamType,
};
use rust_cast::channels::receiver::{CastDeviceApp, ReceiverResponse};
use rust_cast::errors::Error as CastError;
use rust_cast::{CastDevice, ChannelMessage};

use super::now_secs;
use crate::registry::{Device, Registry};

/// The crate keeps its DEFAULT_RECEIVER_ID private.
const RECEIVER_0: &str = "receiver-0";

#[derive(Debug)]
pub enum Cmd {
    /// Re-LOAD the stream with fresh track metadata (metadata-enabled
    /// devices only; the display can't be updated any other way).
    ReloadMetadata,
    Quit,
}

#[derive(Debug)]
pub enum SessionEnd {
    /// Another sender took over (politeness: stand down until re-enabled).
    Hijacked,
    /// We were asked to stop (device disabled or daemon shutdown).
    Quit,
    /// Connection/protocol failure — supervisor retries with backoff.
    Error(String),
}

pub struct SessionParams {
    pub device: Arc<Device>,
    pub addr: SocketAddr,
    /// Stream URL without the cache-busting nonce (appended per LOAD).
    pub stream_url_base: String,
    /// Shown on device displays (the Spotify device name).
    pub stream_title: String,
    /// Current track info, read fresh at every LOAD.
    pub now_playing: Arc<Mutex<NowPlaying>>,
}

impl SessionParams {
    fn next_url(&self) -> String {
        format!(
            "{}?nonce={}",
            self.stream_url_base,
            self.device.bump_nonce()
        )
    }

    /// Metadata-enabled devices show the current track; others just the
    /// stream title.
    fn build_media(&self, url: String) -> Media {
        let meta = if self.device.metadata {
            let np = self.now_playing.lock().clone();
            MusicTrackMediaMetadata {
                title: np.title.or_else(|| Some(self.stream_title.clone())),
                artist: np.artist,
                album_name: np.album,
                images: np.art_url.map(Image::new).into_iter().collect(),
                ..Default::default()
            }
        } else {
            MusicTrackMediaMetadata {
                title: Some(self.stream_title.clone()),
                ..Default::default()
            }
        };
        Media {
            content_id: url,
            stream_type: StreamType::Live,
            content_type: "audio/wav".into(),
            metadata: Some(Metadata::MusicTrack(meta)),
            duration: None,
        }
    }
}

/// Blocking; run on a dedicated detached thread. Marks the device
/// `Connected` in the registry once media is loaded. Bumps `activity`
/// (unix seconds) around every blocking step so the supervisor can detect
/// a wedged connection.
pub fn run_session(
    registry: Arc<Registry>,
    params: SessionParams,
    cmds: Receiver<Cmd>,
    activity: Arc<AtomicU64>,
) -> SessionEnd {
    match session_inner(&registry, &params, &cmds, &activity) {
        Ok(end) => end,
        Err(e) => SessionEnd::Error(e.to_string()),
    }
}

fn session_inner(
    registry: &Registry,
    params: &SessionParams,
    cmds: &Receiver<Cmd>,
    activity: &AtomicU64,
) -> Result<SessionEnd, CastError> {
    let device_id = params.device.id.as_str();
    let touch = || activity.store(now_secs(), Ordering::Relaxed);

    touch();
    // Real Cast devices use self-signed certs; the verifying connect cannot work.
    let device = CastDevice::connect_without_host_verification(
        params.addr.ip().to_string(),
        params.addr.port(),
    )?;
    device.connection.connect(RECEIVER_0)?;
    device.heartbeat.ping()?;
    touch();

    let app = device
        .receiver
        .launch_app(&CastDeviceApp::DefaultMediaReceiver)?;
    // Media commands are NAKed without a virtual connection to the app.
    device.connection.connect(app.transport_id.as_str())?;
    touch();

    let url = params.next_url();
    let media = params.build_media(url.clone());
    let load_status =
        device
            .media
            .load(app.transport_id.as_str(), app.session_id.as_str(), &media)?;
    // Track OUR media session so that metadata re-LOADs (which make the
    // receiver report the replaced media as Interrupted) are never mistaken
    // for a hijack.
    let mut current_media = load_status.entries.first().map(|e| e.media_session_id);
    touch();
    if params.device.authoritative_volume {
        // First nudge toward the DESIRED volume; the volume controller
        // keeps ramping if the device's chain (e.g. HDMI-ARC) is slow.
        device.receiver.set_volume(params.device.desired_volume())?;
    }
    // Learn the device's actual volume right away (meet it where it is).
    if let Ok(status) = device.receiver.get_status() {
        if let Some(level) = status.volume.level {
            registry.observe_volume(device_id, level);
        }
    }
    touch();
    registry.set_state(device_id, DeviceState::Connected);
    tracing::info!(device = %device_id, %url, "cast session up");

    loop {
        // Blocks until the next inbound message (device PINGs every ~5 s).
        let received = device.receive();
        touch();
        match received {
            Ok(ChannelMessage::Heartbeat(HeartbeatResponse::Ping)) => {
                device.heartbeat.pong()?;
            }
            Ok(ChannelMessage::Heartbeat(_)) => {}
            Ok(ChannelMessage::Connection(ConnectionResponse::Close)) => {
                tracing::warn!(device = %device_id, "transport closed by receiver");
                return Ok(SessionEnd::Hijacked);
            }
            Ok(ChannelMessage::Connection(_)) => {}
            Ok(ChannelMessage::Receiver(ReceiverResponse::Status(status))) => {
                // Devices broadcast standby wake-up statuses with EMPTY
                // application lists during launch; those get queued while
                // our blocking connect/LOAD calls run and arrive here right
                // after — they are stale, not a hijack. A real takeover
                // shows another app (and a user-initiated stop arrives as
                // ConnectionResponse::Close / media Interrupted).
                let ours = status
                    .applications
                    .iter()
                    .any(|a| a.session_id == app.session_id);
                if !status.applications.is_empty() && !ours {
                    tracing::warn!(device = %device_id, "another app took over the receiver");
                    return Ok(SessionEnd::Hijacked);
                }
                if let Some(level) = status.volume.level {
                    registry.observe_volume(device_id, level);
                }
            }
            Ok(ChannelMessage::Receiver(_)) => {}
            Ok(ChannelMessage::Media(MediaResponse::Status(status))) => {
                for entry in &status.entries {
                    // Stale statuses of media we ourselves replaced via a
                    // metadata re-LOAD are not hijacks.
                    if current_media.is_some_and(|m| m != entry.media_session_id) {
                        continue;
                    }
                    if entry.player_state == PlayerState::Idle {
                        match entry.idle_reason {
                            Some(IdleReason::Cancelled) | Some(IdleReason::Interrupted) => {
                                // Someone loaded other media into our session.
                                tracing::warn!(device = %device_id, reason = ?entry.idle_reason, "media replaced");
                                return Ok(SessionEnd::Hijacked);
                            }
                            Some(IdleReason::Finished) | Some(IdleReason::Error) => {
                                // Our (infinite) stream should never finish:
                                // the HTTP side broke. Reconnect + re-LOAD.
                                return Ok(SessionEnd::Error(format!(
                                    "media went idle ({:?})",
                                    entry.idle_reason
                                )));
                            }
                            None => {}
                        }
                    }
                }
            }
            Ok(ChannelMessage::Media(_)) | Ok(ChannelMessage::Raw(_)) => {}
            Err(e @ CastError::Io(_)) => return Err(e),
            Err(e) => tracing::warn!(device = %device_id, "cast receive error: {e}"),
        }

        // Commands run on THIS thread only (see module docs).
        loop {
            match cmds.try_recv() {
                Ok(Cmd::ReloadMetadata) if params.device.metadata => {
                    let url = params.next_url();
                    let media = params.build_media(url.clone());
                    tracing::info!(device = %device_id, %url, "re-LOADing stream with fresh track metadata");
                    let status = device.media.load(
                        app.transport_id.as_str(),
                        app.session_id.as_str(),
                        &media,
                    )?;
                    if let Some(entry) = status.entries.first() {
                        current_media = Some(entry.media_session_id);
                    }
                    touch();
                }
                Ok(Cmd::ReloadMetadata) => {} // metadata disabled: ignore
                Ok(Cmd::Quit) | Err(TryRecvError::Disconnected) => {
                    let _ = device.receiver.stop_app(app.session_id.as_str());
                    let _ = device.connection.disconnect(app.transport_id.as_str());
                    return Ok(SessionEnd::Quit);
                }
                Err(TryRecvError::Empty) => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, RuntimeState};
    use crate::events::new_bus;
    use crate::registry::Registry;

    #[test]
    fn media_metadata_follows_now_playing() {
        let cfg: Config = toml::from_str(
            r#"
            [[devices]]
            name = "TV"
            metadata = true
            [[devices]]
            name = "Speaker"
            "#,
        )
        .unwrap();
        let reg = Registry::new(&cfg, &RuntimeState::default(), new_bus());
        let now_playing = Arc::new(Mutex::new(NowPlaying {
            state: castfan_types::PlaybackState::Playing,
            title: Some("Song".into()),
            artist: Some("Artist".into()),
            album: Some("Album".into()),
            art_url: Some("https://art.example/x.jpg".into()),
        }));
        let params = |id: &str| SessionParams {
            device: reg.get(id).unwrap(),
            addr: "127.0.0.1:8009".parse().unwrap(),
            stream_url_base: "http://h:1/stream/x".into(),
            stream_title: "Whole Home".into(),
            now_playing: now_playing.clone(),
        };

        let tv = params("tv");
        let url = tv.next_url();
        assert!(url.starts_with("http://h:1/stream/x?nonce="));
        let media = tv.build_media(url);
        let Some(Metadata::MusicTrack(meta)) = media.metadata else {
            panic!("expected music metadata")
        };
        assert_eq!(meta.title.as_deref(), Some("Song"));
        assert_eq!(meta.artist.as_deref(), Some("Artist"));
        assert_eq!(meta.album_name.as_deref(), Some("Album"));
        assert_eq!(meta.images.len(), 1);

        // Metadata-disabled devices show the stream title only.
        let sp = params("speaker");
        let media = sp.build_media(sp.next_url());
        let Some(Metadata::MusicTrack(meta)) = media.metadata else {
            panic!("expected music metadata")
        };
        assert_eq!(meta.title.as_deref(), Some("Whole Home"));
        assert!(meta.images.is_empty());
    }
}
