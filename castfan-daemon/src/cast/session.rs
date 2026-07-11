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

use castfan_types::DeviceState;
use rust_cast::channels::connection::ConnectionResponse;
use rust_cast::channels::heartbeat::HeartbeatResponse;
use rust_cast::channels::media::{
    IdleReason, Media, MediaResponse, Metadata, MusicTrackMediaMetadata, PlayerState, StreamType,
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
    /// Full stream URL including the cache-busting nonce.
    pub stream_url: String,
    /// Shown on device displays (the Spotify device name).
    pub stream_title: String,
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
    let device =
        CastDevice::connect_without_host_verification(params.addr.ip().to_string(), params.addr.port())?;
    device.connection.connect(RECEIVER_0)?;
    device.heartbeat.ping()?;
    touch();

    let app = device.receiver.launch_app(&CastDeviceApp::DefaultMediaReceiver)?;
    // Media commands are NAKed without a virtual connection to the app.
    device.connection.connect(app.transport_id.as_str())?;
    touch();

    let media = Media {
        content_id: params.stream_url.clone(),
        stream_type: StreamType::Live,
        content_type: "audio/wav".into(),
        metadata: Some(Metadata::MusicTrack(MusicTrackMediaMetadata {
            title: Some(params.stream_title.clone()),
            ..Default::default()
        })),
        duration: None,
    };
    device
        .media
        .load(app.transport_id.as_str(), app.session_id.as_str(), &media)?;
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
    tracing::info!(device = %device_id, url = %params.stream_url, "cast session up");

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
                let ours = status.applications.iter().any(|a| a.session_id == app.session_id);
                if !ours {
                    tracing::warn!(device = %device_id, "our app vanished from receiver status");
                    return Ok(SessionEnd::Hijacked);
                }
                if let Some(level) = status.volume.level {
                    registry.observe_volume(device_id, level);
                }
            }
            Ok(ChannelMessage::Receiver(_)) => {}
            Ok(ChannelMessage::Media(MediaResponse::Status(status))) => {
                for entry in &status.entries {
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
        match cmds.try_recv() {
            Ok(Cmd::Quit) | Err(TryRecvError::Disconnected) => {
                let _ = device.receiver.stop_app(app.session_id.as_str());
                let _ = device.connection.disconnect(app.transport_id.as_str());
                return Ok(SessionEnd::Quit);
            }
            Err(TryRecvError::Empty) => {}
        }
    }
}
