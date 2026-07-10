//! Google Cast: mDNS discovery, per-device session supervision.
//!
//! STUB — full implementation in progress (contract: internal/DESIGN_NOTES.md).

pub mod session;

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::events::Bus;
use crate::registry::Registry;

pub struct CastOptions {
    /// Config override for the host part of stream URLs; autodetected
    /// per device when `None`.
    pub advertise_host: Option<String>,
    /// Actual bound HTTP port of the daemon.
    pub http_port: u16,
    /// Title shown on device displays (the Spotify device name).
    pub stream_title: String,
}

#[allow(unused_variables)]
pub async fn run(
    registry: Arc<Registry>,
    bus: Bus,
    opts: CastOptions,
    shutdown: CancellationToken,
) {
    tracing::warn!("cast controller not implemented yet");
    shutdown.cancelled().await;
}
