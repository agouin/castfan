//! Spike C: prove the infinite-WAV pipeline — a 440 Hz tone through the REAL
//! daemon plumbing (ring buffer + clocked writer + wav_stream + the full API
//! router), optionally cast to a device. If a Cast device plays this tone
//! for 10+ minutes, the transport design is sound.
//!
//! ```sh
//! cargo run -p castfan-daemon --bin spike-sine                       # serve only
//! mpv http://<this-host>:8978/stream/sine                            # local check
//! cargo run -p castfan-daemon --bin spike-sine -- --cast "Kitchen speaker"
//! ```

use std::f32::consts::TAU;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use castfan_daemon::api::{self, AppState};
use castfan_daemon::cast::local_ip_for;
use castfan_daemon::config::{Config, RuntimeState};
use castfan_daemon::events::new_bus;
use castfan_daemon::registry::Registry;
use castfan_daemon::ring::{self, RingBuffer, CHANNELS, SAMPLE_RATE};
use clap::Parser;
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(about = "Spike C: infinite sine WAV through the real pipeline")]
struct Args {
    #[arg(long, default_value = "0.0.0.0:8978")]
    bind: String,
    /// Also LOAD the stream on this Cast device (friendly name).
    #[arg(long)]
    cast: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();

    // Real daemon plumbing, one fake device, no base delay.
    let cfg: Config = toml::from_str(
        r#"
        [daemon]
        base_delay_ms = 0
        buffer_seconds = 10
        [[devices]]
        name = "sine"
        "#,
    )?;
    let bus = new_bus();
    let registry = Arc::new(Registry::new(&cfg, &RuntimeState::default(), bus.clone()));
    let ring = Arc::new(RingBuffer::new(cfg.daemon.buffer_seconds * SAMPLE_RATE));
    let (queue, clock) = ring::source_channel(ring.clone(), 16);
    let shutdown = CancellationToken::new();
    tokio::spawn(clock.run(shutdown.clone()));

    // Tone generator: the blocking queue send self-paces against the clock.
    std::thread::spawn(move || {
        let mut phase = 0f32;
        let step = TAU * 440.0 / SAMPLE_RATE as f32;
        loop {
            let mut chunk = Vec::with_capacity(4410 * CHANNELS);
            for _ in 0..4410 {
                let s = ((phase).sin() * 0.3 * i16::MAX as f32) as i16;
                phase = (phase + step) % TAU;
                chunk.push(s);
                chunk.push(s);
            }
            if !queue.send(chunk) {
                return;
            }
        }
    });

    let listener = tokio::net::TcpListener::bind(&args.bind)
        .await
        .with_context(|| format!("binding {}", args.bind))?;
    let port = listener.local_addr()?.port();
    let state = Arc::new(AppState {
        registry: registry.clone(),
        ring,
        bus,
        now_playing: Arc::new(Mutex::new(Default::default())),
        started: Instant::now(),
        spotify_device_name: "spike-sine".into(),
        state_path: std::env::temp_dir().join("castfan-spike-sine-state.toml"),
        shutdown: shutdown.clone(),
        persist_lock: Mutex::new(()),
    });
    println!("→ serving 440 Hz: http://<this-host>:{port}/stream/sine");
    println!("  local check:   mpv http://127.0.0.1:{port}/stream/sine");

    if let Some(name) = args.cast.clone() {
        std::thread::spawn(move || {
            if let Err(e) = cast_tone(&name, port) {
                eprintln!("cast failed: {e:#}");
            }
        });
    }

    let signal = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    });
    axum::serve(listener, api::router(state))
        .with_graceful_shutdown(shutdown.clone().cancelled_owned())
        .await?;
    Ok(())
}

/// Minimal blocking cast: discover, launch, LOAD, keep heartbeat alive.
fn cast_tone(name: &str, port: u16) -> anyhow::Result<()> {
    use mdns_sd::{ServiceDaemon, ServiceEvent};
    use rust_cast::channels::heartbeat::HeartbeatResponse;
    use rust_cast::channels::media::{Media, StreamType};
    use rust_cast::channels::receiver::CastDeviceApp;
    use rust_cast::{CastDevice, ChannelMessage};

    println!("→ discovering “{name}”…");
    let mdns = ServiceDaemon::new()?;
    let rx = mdns.browse("_googlecast._tcp.local.")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut addr = None;
    while addr.is_none() && Instant::now() < deadline {
        if let Ok(ServiceEvent::ServiceResolved(info)) = rx.recv_timeout(Duration::from_millis(250))
        {
            if info.get_property_val_str("fn") == Some(name) {
                if let Some(ip) = info.get_addresses_v4().into_iter().next() {
                    addr = Some(std::net::SocketAddr::new(
                        std::net::IpAddr::V4(ip),
                        info.get_port(),
                    ));
                }
            }
        }
    }
    let _ = mdns.shutdown();
    let addr = addr.with_context(|| format!("device “{name}” not found"))?;

    let host = local_ip_for(addr).context("no route to device")?;
    let url = format!("http://{host}:{port}/stream/sine");
    println!("→ LOADing {url} on {addr}");

    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    let app = device
        .receiver
        .launch_app(&CastDeviceApp::DefaultMediaReceiver)?;
    device.connection.connect(app.transport_id.as_str())?;
    device.media.load(
        app.transport_id.as_str(),
        app.session_id.as_str(),
        &Media {
            content_id: url,
            stream_type: StreamType::Live,
            content_type: "audio/wav".into(),
            metadata: None,
            duration: None,
        },
    )?;
    println!("→ TONE PLAYING on {name} — let it run ≥10 min to validate");

    loop {
        match device.receive() {
            Ok(ChannelMessage::Heartbeat(HeartbeatResponse::Ping)) => device.heartbeat.pong()?,
            Ok(_) => {}
            Err(e) => anyhow::bail!("connection lost: {e}"),
        }
    }
}
