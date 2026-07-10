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

use std::net::SocketAddr;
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

use crate::registry::Registry;

/// The crate keeps its DEFAULT_RECEIVER_ID private.
const RECEIVER_0: &str = "receiver-0";

#[derive(Debug)]
pub enum Cmd {
    SetVolume(f32),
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
    pub device_id: String,
    pub addr: SocketAddr,
    /// Full stream URL including the cache-busting nonce.
    pub stream_url: String,
    /// Shown on device displays (the Spotify device name).
    pub stream_title: String,
    pub initial_volume: f32,
}

/// Blocking; run via `spawn_blocking`. Marks the device `Connected` in the
/// registry once media is loaded.
pub fn run_session(registry: Arc<Registry>, params: SessionParams, cmds: Receiver<Cmd>) -> SessionEnd {
    match session_inner(&registry, &params, &cmds) {
        Ok(end) => end,
        Err(e) => SessionEnd::Error(e.to_string()),
    }
}

fn session_inner(
    registry: &Registry,
    params: &SessionParams,
    cmds: &Receiver<Cmd>,
) -> Result<SessionEnd, CastError> {
    // Real Cast devices use self-signed certs; the verifying connect cannot work.
    let device =
        CastDevice::connect_without_host_verification(params.addr.ip().to_string(), params.addr.port())?;
    device.connection.connect(RECEIVER_0)?;
    device.heartbeat.ping()?;

    let app = device.receiver.launch_app(&CastDeviceApp::DefaultMediaReceiver)?;
    // Media commands are NAKed without a virtual connection to the app.
    device.connection.connect(app.transport_id.as_str())?;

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
    device.receiver.set_volume(params.initial_volume)?;
    registry.set_state(&params.device_id, DeviceState::Connected);
    tracing::info!(device = %params.device_id, url = %params.stream_url, "cast session up");

    loop {
        // Blocks until the next inbound message (device PINGs every ~5 s).
        match device.receive() {
            Ok(ChannelMessage::Heartbeat(HeartbeatResponse::Ping)) => {
                device.heartbeat.pong()?;
            }
            Ok(ChannelMessage::Heartbeat(_)) => {}
            Ok(ChannelMessage::Connection(ConnectionResponse::Close)) => {
                tracing::warn!(device = %params.device_id, "transport closed by receiver");
                return Ok(SessionEnd::Hijacked);
            }
            Ok(ChannelMessage::Connection(_)) => {}
            Ok(ChannelMessage::Receiver(ReceiverResponse::Status(status))) => {
                let ours = status.applications.iter().any(|a| a.session_id == app.session_id);
                if !ours {
                    tracing::warn!(device = %params.device_id, "our app vanished from receiver status");
                    return Ok(SessionEnd::Hijacked);
                }
                if let Some(level) = status.volume.level {
                    registry.observe_volume(&params.device_id, level);
                }
            }
            Ok(ChannelMessage::Receiver(_)) => {}
            Ok(ChannelMessage::Media(MediaResponse::Status(status))) => {
                for entry in &status.entries {
                    if entry.player_state == PlayerState::Idle {
                        match entry.idle_reason {
                            Some(IdleReason::Cancelled) | Some(IdleReason::Interrupted) => {
                                // Someone loaded other media into our session.
                                tracing::warn!(device = %params.device_id, reason = ?entry.idle_reason, "media replaced");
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
            Err(e) => tracing::warn!(device = %params.device_id, "cast receive error: {e}"),
        }

        // Commands run on THIS thread only (see module docs).
        loop {
            match cmds.try_recv() {
                Ok(Cmd::SetVolume(v)) => {
                    let _ = device.receiver.set_volume(v);
                }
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
