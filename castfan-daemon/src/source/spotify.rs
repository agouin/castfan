//! Spotify Connect source: librespot session, custom Sink → ring queue,
//! player events → now-playing + event bus.
//!
//! STUB — full implementation in progress (contract: internal/DESIGN_NOTES.md).

use std::path::PathBuf;
use std::sync::Arc;

use castfan_types::NowPlaying;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::SpotifyConfig;
use crate::events::Bus;
use crate::ring::SourceQueue;

#[allow(unused_variables)]
pub async fn run(
    cfg: SpotifyConfig,
    cache_dir: PathBuf,
    queue: SourceQueue,
    bus: Bus,
    now_playing: Arc<Mutex<NowPlaying>>,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    tracing::warn!("spotify source not implemented yet");
    shutdown.cancelled().await;
    Ok(())
}
