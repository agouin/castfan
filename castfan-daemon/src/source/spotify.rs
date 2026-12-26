//! Spotify Connect source: embedded librespot session with a custom Sink
//! feeding the ring queue, zeroconf discovery so the daemon shows up in the
//! Spotify device picker, and player-event mapping onto the bus.
//!
//! Volume design: the Player gets `NoOpVolume` so the Spotify app's volume
//! slider never scales the PCM; `ConnectConfig.disable_volume` hides that
//! slider entirely (per-device volume is castfan's job). Spirc still needs a
//! mixer to store volume state — a `SoftMixer` we otherwise ignore.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use castfan_types::{ApiEvent, NowPlaying, PlaybackState};
use futures_util::StreamExt;
use librespot_connect::{ConnectConfig, Spirc};
use librespot_core::cache::Cache;
use librespot_core::{Session, SessionConfig};
use librespot_discovery::{DeviceType, Discovery};
use librespot_metadata::audio::{AudioItem, UniqueFields};
use librespot_playback::audio_backend::{Sink, SinkError, SinkResult};
use librespot_playback::config::{Bitrate, PlayerConfig};
use librespot_playback::convert::Converter;
use librespot_playback::decoder::AudioPacket;
use librespot_playback::mixer::softmixer::SoftMixer;
use librespot_playback::mixer::{Mixer, MixerConfig, NoOpVolume};
use librespot_playback::player::{Player, PlayerEvent};
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::SpotifyConfig;
use crate::events::Bus;
use crate::ring::SourceQueue;

/// Sink handed to librespot's player thread. `queue.send` blocks on
/// backpressure, which is exactly how the player paces itself; `write` runs
/// on the player's own OS thread, so blocking is fine (never .await here).
struct ChannelSink {
    queue: SourceQueue,
}

impl Sink for ChannelSink {
    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        if let AudioPacket::Samples(samples) = packet {
            let pcm = converter.f64_to_s16(&samples);
            if !self.queue.send(pcm) {
                return Err(SinkError::NotConnected("castfan is shutting down".into()));
            }
        }
        Ok(())
    }
}

/// Spotify wants a 40-char hex device id, stable across restarts so the
/// picker treats us as the same device. Derived from the configured name.
fn stable_device_id(name: &str) -> String {
    let mut id: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    id.truncate(40);
    while id.len() < 40 {
        id.push('0');
    }
    id
}

/// The updates the event pump derives from librespot events; a plain enum so
/// the merge logic is unit-testable without constructing librespot types.
#[derive(Debug, Clone, PartialEq)]
enum Update {
    State(PlaybackState),
    Track {
        title: String,
        artist: Option<String>,
        album: Option<String>,
        art_url: Option<String>,
    },
}

fn update_from_event(ev: &PlayerEvent) -> Option<Update> {
    match ev {
        PlayerEvent::Playing { .. } => Some(Update::State(PlaybackState::Playing)),
        PlayerEvent::Paused { .. } => Some(Update::State(PlaybackState::Paused)),
        PlayerEvent::Stopped { .. } | PlayerEvent::SessionDisconnected { .. } => {
            Some(Update::State(PlaybackState::Idle))
        }
        PlayerEvent::TrackChanged { audio_item } => Some(track_update(audio_item)),
        _ => None,
    }
}

fn track_update(item: &AudioItem) -> Update {
    // Covers are sorted largest first; a middle size is plenty for UIs.
    let art_url = if item.covers.is_empty() {
        None
    } else {
        Some(item.covers[item.covers.len() / 2].url.clone())
    };
    let (artist, album) = match &item.unique_fields {
        UniqueFields::Track { artists, album, .. } => {
            let names: Vec<&str> = artists.0.iter().map(|a| a.name.as_str()).collect();
            (Some(names.join(", ")), Some(album.clone()))
        }
        UniqueFields::Episode { show_name, .. } => (Some(show_name.clone()), None),
        UniqueFields::Local { artists, album, .. } => (artists.clone(), album.clone()),
    };
    Update::Track {
        title: item.name.clone(),
        artist: artist.filter(|s| !s.is_empty()),
        album: album.filter(|s| !s.is_empty()),
        art_url,
    }
}

/// Apply an update; returns the new value only if it actually changed.
fn merge(current: &NowPlaying, update: Update) -> Option<NowPlaying> {
    let mut next = current.clone();
    match update {
        Update::State(s) => next.state = s,
        Update::Track {
            title,
            artist,
            album,
            art_url,
        } => {
            next.title = Some(title);
            next.artist = artist;
            next.album = album;
            next.art_url = art_url;
        }
    }
    (next != *current).then_some(next)
}

/// Long-lived event pump: librespot player events → now-playing + bus.
async fn pump_events(
    mut events: tokio::sync::mpsc::UnboundedReceiver<PlayerEvent>,
    now_playing: Arc<Mutex<NowPlaying>>,
    bus: Bus,
) {
    while let Some(ev) = events.recv().await {
        tracing::trace!(?ev, "player event");
        if matches!(ev, PlayerEvent::Unavailable { .. }) {
            tracing::error!(
                "Spotify would not let librespot play this track. If every track fails with \
                 \"error audio key\", Spotify has cut your account off from librespot: \
                 install Soloist (see README, \"Spotify backends\")"
            );
        }
        if let Some(update) = update_from_event(&ev) {
            let changed = {
                let mut np = now_playing.lock();
                match merge(&np, update) {
                    Some(next) => {
                        *np = next.clone();
                        Some(next)
                    }
                    None => None,
                }
            };
            if let Some(now_playing) = changed {
                let _ = bus.send(ApiEvent::NowPlayingChanged { now_playing });
            }
        }
    }
}

fn set_idle(now_playing: &Arc<Mutex<NowPlaying>>, bus: &Bus) {
    let changed = {
        let mut np = now_playing.lock();
        match merge(&np, Update::State(PlaybackState::Idle)) {
            Some(next) => {
                *np = next.clone();
                Some(next)
            }
            None => None,
        }
    };
    if let Some(now_playing) = changed {
        let _ = bus.send(ApiEvent::NowPlayingChanged { now_playing });
    }
}

struct ActiveSession {
    spirc: Spirc,
    session: Session,
    /// Resolves when the spirc event loop ends (event pump aborts with it).
    task: tokio::task::JoinHandle<()>,
    /// When the session came up — backoff resets only after it proves
    /// healthy for a while, so connect-then-die flapping still escalates.
    since: tokio::time::Instant,
}

/// Everything reused across session (re)starts.
struct Stack {
    session_config: SessionConfig,
    player_config: PlayerConfig,
    connect_config: ConnectConfig,
    cache: Cache,
    mixer: Arc<dyn Mixer>,
    queue: SourceQueue,
    now_playing: Arc<Mutex<NowPlaying>>,
    bus: Bus,
}

async fn start_session(
    stack: &Stack,
    credentials: librespot_core::authentication::Credentials,
) -> anyhow::Result<ActiveSession> {
    let session = Session::new(stack.session_config.clone(), Some(stack.cache.clone()));
    let sink_queue = stack.queue.clone();
    let player = Player::new(
        stack.player_config.clone(),
        session.clone(),
        Box::new(NoOpVolume),
        move || Box::new(ChannelSink { queue: sink_queue }),
    );
    let pump = tokio::spawn(pump_events(
        player.get_player_event_channel(),
        stack.now_playing.clone(),
        stack.bus.clone(),
    ));

    // Spirc::new connects the session itself (and caches credentials).
    let (spirc, spirc_fut) = Spirc::new(
        stack.connect_config.clone(),
        session.clone(),
        credentials,
        player,
        stack.mixer.clone(),
    )
    .await
    .context("starting Spotify Connect (Spirc)")?;

    let task = tokio::spawn(async move {
        spirc_fut.await;
        pump.abort();
    });
    Ok(ActiveSession {
        spirc,
        session,
        task,
        since: tokio::time::Instant::now(),
    })
}

async fn stop_session(active: &mut Option<ActiveSession>) {
    if let Some(mut s) = active.take() {
        let _ = s.spirc.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), &mut s.task).await;
        s.session.shutdown();
    }
}

/// Run the Spotify source until shutdown. Survives auth/network hiccups:
/// cached credentials are retried with backoff, and the zeroconf discovery
/// stream keeps accepting fresh picker selections the whole time.
pub async fn run(
    cfg: SpotifyConfig,
    cache_dir: PathBuf,
    queue: SourceQueue,
    bus: Bus,
    now_playing: Arc<Mutex<NowPlaying>>,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(&cache_dir)
        .with_context(|| format!("creating cache dir {}", cache_dir.display()))?;
    let device_id = stable_device_id(&cfg.device_name);
    let session_config = SessionConfig {
        device_id: device_id.clone(),
        ..SessionConfig::default()
    };
    let cache = Cache::new(Some(&cache_dir), Some(&cache_dir), None, None)
        .context("opening credential cache")?;

    // Backend preference is compile-time (avahi > libmdns) with no runtime
    // fallback in librespot, so fall back to libmdns ourselves: avahi needs
    // a running avahi-daemon, libmdns needs port 5353 to itself.
    let build_discovery = || {
        Discovery::builder(device_id.clone(), session_config.client_id.clone())
            .name(cfg.device_name.clone())
            .device_type(DeviceType::Speaker)
            .port(0)
    };
    let mut discovery = match build_discovery().launch() {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!("default zeroconf backend failed ({e}); trying libmdns");
            build_discovery()
                .zeroconf_backend(
                    librespot_discovery::find(Some("libmdns"))
                        .context("libmdns backend not compiled in")?,
                )
                .launch()
                .context("launching Spotify zeroconf discovery (all backends failed)")?
        }
    };
    tracing::info!(name = %cfg.device_name, "visible in the Spotify device picker");

    let mixer: Arc<dyn Mixer> =
        Arc::new(SoftMixer::open(MixerConfig::default()).context("opening soft mixer")?);
    let player_config = PlayerConfig {
        bitrate: match cfg.bitrate {
            96 => Bitrate::Bitrate96,
            160 => Bitrate::Bitrate160,
            _ => Bitrate::Bitrate320,
        },
        normalisation: false,
        ..PlayerConfig::default()
    };
    let connect_config = ConnectConfig {
        name: cfg.device_name.clone(),
        device_type: DeviceType::Speaker,
        // Per-device volume is castfan's; hide Spotify's volume control.
        disable_volume: true,
        ..ConnectConfig::default()
    };
    let stack = Stack {
        session_config,
        player_config,
        connect_config,
        cache,
        mixer,
        queue,
        now_playing: now_playing.clone(),
        bus: bus.clone(),
    };

    let mut active: Option<ActiveSession> = None;
    let mut pending = stack.cache.credentials();
    if pending.is_some() {
        tracing::info!("found cached Spotify credentials; connecting");
    }
    let mut backoff = Duration::from_secs(1);
    let mut discovery_alive = true;

    loop {
        if let Some(credentials) = pending.take() {
            stop_session(&mut active).await;
            match start_session(&stack, credentials).await {
                Ok(s) => {
                    tracing::info!("Spotify Connect session up");
                    active = Some(s);
                }
                Err(e) => {
                    tracing::warn!("Spotify session failed: {e:#} (retrying in {backoff:?})");
                    set_idle(&now_playing, &bus);
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    // Always retry cached credentials (a network outage
                    // must never permanently silence the daemon); a fresh
                    // picker selection can interrupt at any time.
                    pending = stack.cache.credentials();
                    continue;
                }
            }
        }

        enum Wake {
            Shutdown,
            Creds(Option<librespot_core::authentication::Credentials>),
            SessionEnded,
        }
        // Scope the select so its borrow of `active` ends before the arms
        // below mutate it.
        let wake = {
            let session_ended = async {
                match active.as_mut() {
                    Some(s) => {
                        let _ = (&mut s.task).await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(session_ended);
            tokio::select! {
                _ = shutdown.cancelled() => Wake::Shutdown,
                creds = discovery.next(), if discovery_alive => Wake::Creds(creds),
                _ = &mut session_ended => Wake::SessionEnded,
            }
        };
        match wake {
            Wake::Shutdown => break,
            Wake::Creds(Some(c)) => {
                tracing::info!("credentials received from Spotify picker");
                pending = Some(c);
            }
            Wake::Creds(None) => {
                // Fatal zeroconf error; without discovery, new picker
                // selections can't reach us. Keep any active session alive
                // but report loudly.
                tracing::error!(
                    "Spotify discovery stream ended; restart the daemon to re-enable the device picker"
                );
                discovery_alive = false;
            }
            Wake::SessionEnded => {
                tracing::warn!("Spotify Connect session ended; will reconnect");
                set_idle(&now_playing, &bus);
                if let Some(s) = active.take() {
                    if s.since.elapsed() > Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    }
                    s.session.shutdown();
                }
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
                pending = stack.cache.credentials();
            }
        }
    }

    stop_session(&mut active).await;
    discovery.shutdown().await;
    set_idle(&now_playing, &bus);
    tracing::info!("spotify source stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_id_is_stable_40_hex() {
        let a = stable_device_id("Whole Home");
        assert_eq!(a.len(), 40);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(a, stable_device_id("Whole Home"));
        assert_ne!(a, stable_device_id("Other"));
        // Long names truncate rather than overflow.
        assert_eq!(stable_device_id("x".repeat(100).as_str()).len(), 40);
    }

    #[test]
    fn merge_reports_real_changes_only() {
        let np = NowPlaying::default();
        assert!(merge(&np, Update::State(PlaybackState::Idle)).is_none());

        let playing = merge(&np, Update::State(PlaybackState::Playing)).unwrap();
        assert_eq!(playing.state, PlaybackState::Playing);

        let with_track = merge(
            &playing,
            Update::Track {
                title: "Song".into(),
                artist: Some("Artist".into()),
                album: Some("Album".into()),
                art_url: None,
            },
        )
        .unwrap();
        assert_eq!(with_track.title.as_deref(), Some("Song"));
        assert_eq!(with_track.state, PlaybackState::Playing);

        // Same track again: no event.
        assert!(merge(
            &with_track,
            Update::Track {
                title: "Song".into(),
                artist: Some("Artist".into()),
                album: Some("Album".into()),
                art_url: None,
            },
        )
        .is_none());

        // Pause keeps the track info.
        let paused = merge(&with_track, Update::State(PlaybackState::Paused)).unwrap();
        assert_eq!(paused.title.as_deref(), Some("Song"));
    }
}
