//! castfan daemon binary: config load, subsystem wiring, graceful shutdown.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use castfan_daemon::api::{self, AppState};
use castfan_daemon::config::{Config, RuntimeState, SpotifyBackend};
use castfan_daemon::events::new_bus;
use castfan_daemon::registry::Registry;
use castfan_daemon::ring::{self, RingBuffer, SAMPLE_RATE};
use castfan_daemon::{cast, dlna, local, source};
use castfan_types::NowPlaying;
use clap::Parser;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "Spotify Connect → multi-Cast fan-out daemon")]
struct Args {
    /// Path to the TOML config file.
    #[arg(short, long, default_value = "castfan.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,castfan_daemon=debug".into()),
        )
        .init();

    let args = Args::parse();
    let cfg = if args.config.exists() {
        Config::load(&args.config)?
    } else {
        tracing::warn!(
            "config {} not found; starting with defaults (no devices)",
            args.config.display()
        );
        Config::default()
    };
    let state_path = cfg.state_path(&args.config);
    let runtime_state = RuntimeState::load(&state_path);

    let bus = new_bus();
    let registry = Arc::new(Registry::new(&cfg, &runtime_state, bus.clone()));
    let ring = Arc::new(RingBuffer::new(cfg.daemon.buffer_seconds * SAMPLE_RATE));
    let (queue, clock) = ring::source_channel(ring.clone(), 64);
    let now_playing = Arc::new(Mutex::new(NowPlaying::default()));
    let shutdown = CancellationToken::new();

    let clock_task = tokio::spawn(clock.run(shutdown.clone()));

    // Supervised: a setup-phase failure (zeroconf not ready at boot, cache
    // dir permissions, …) must be loud and retried, not a silently dead
    // subsystem in an otherwise healthy daemon.
    let spotify_task = tokio::spawn({
        let spotify_cfg = cfg.spotify.clone();
        let cache_dir = cfg.cache_dir();
        let bus = bus.clone();
        let now_playing = now_playing.clone();
        let shutdown = shutdown.clone();
        async move {
            let use_soloist = match spotify_cfg.backend {
                SpotifyBackend::Soloist => true,
                SpotifyBackend::Librespot => false,
                SpotifyBackend::Auto => source::soloist::find_binary(&spotify_cfg).is_some(),
            };
            tracing::info!(
                backend = if use_soloist { "soloist" } else { "librespot" },
                "starting Spotify source"
            );
            loop {
                let result = if use_soloist {
                    source::soloist::run(
                        spotify_cfg.clone(),
                        queue.clone(),
                        bus.clone(),
                        now_playing.clone(),
                        shutdown.clone(),
                    )
                    .await
                } else {
                    source::spotify::run(
                        spotify_cfg.clone(),
                        cache_dir.clone(),
                        queue.clone(),
                        bus.clone(),
                        now_playing.clone(),
                        shutdown.clone(),
                    )
                    .await
                };
                match result {
                    Ok(()) => break, // clean shutdown
                    Err(e) => {
                        tracing::error!("spotify source failed: {e:#}; restarting in 5s");
                        tokio::select! {
                            _ = shutdown.cancelled() => break,
                            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        }
                    }
                }
            }
        }
    });

    let listener = tokio::net::TcpListener::bind(&cfg.daemon.bind)
        .await
        .with_context(|| format!("binding {}", cfg.daemon.bind))?;
    let local_addr = listener.local_addr()?;
    tracing::info!("http listening on {local_addr}");
    // Small audio chunks should hit the wire immediately.
    use axum::serve::ListenerExt;
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });

    let cast_task = tokio::spawn(cast::run(
        registry.clone(),
        bus.clone(),
        cast::CastOptions {
            advertise_host: cfg.daemon.advertise_host.clone(),
            http_port: local_addr.port(),
            stream_title: cfg.spotify.device_name.clone(),
            now_playing: now_playing.clone(),
            ring: ring.clone(),
        },
        shutdown.clone(),
    ));

    let dlna_task = tokio::spawn(dlna::run(
        registry.clone(),
        bus.clone(),
        dlna::DlnaOptions {
            advertise_host: cfg.daemon.advertise_host.clone(),
            http_port: local_addr.port(),
            stream_title: cfg.spotify.device_name.clone(),
            now_playing: now_playing.clone(),
            ring: ring.clone(),
        },
        shutdown.clone(),
    ));

    // Local ("this computer") outputs: one supervisor per configured device.
    let mut local_tasks = Vec::new();
    for device in registry.all().iter().cloned() {
        if device.kind == castfan_types::DeviceKind::Local {
            local_tasks.push(tokio::spawn(local::run(
                registry.clone(),
                device,
                ring.clone(),
                bus.clone(),
                shutdown.clone(),
            )));
        }
    }

    let app_state = Arc::new(AppState {
        registry,
        ring,
        bus,
        now_playing,
        started: Instant::now(),
        spotify_device_name: cfg.spotify.device_name.clone(),
        state_path,
        shutdown: shutdown.clone(),
        persist_lock: parking_lot::Mutex::new(()),
    });

    // Ctrl-C / SIGTERM → cancel everything (which also ends the otherwise
    // infinite HTTP bodies, letting graceful shutdown complete).
    {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let ctrl_c = tokio::signal::ctrl_c();
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("install SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => {},
                _ = term.recv() => {},
            }
            tracing::info!("signal received; shutting down");
            shutdown.cancel();
        });
    }

    axum::serve(listener, api::router(app_state))
        .with_graceful_shutdown(shutdown.clone().cancelled_owned())
        .await?;

    // Bounded wind-down for the subsystems (cast sessions stop their apps).
    let _ = tokio::time::timeout(Duration::from_secs(8), async {
        let _ = cast_task.await;
        let _ = dlna_task.await;
        for t in local_tasks {
            let _ = t.await;
        }
        let _ = spotify_task.await;
        let _ = clock_task.await;
    })
    .await;
    tracing::info!("bye");
    Ok(())
}
