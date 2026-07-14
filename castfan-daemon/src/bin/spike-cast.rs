//! Spike B: prove rust_cast against a real device — discover it via mDNS,
//! launch the Default Media Receiver, LOAD a URL, optionally set volume,
//! then print every protocol message. Ctrl-C to quit.
//!
//! ```sh
//! cargo run -p castfan-daemon --bin spike-cast -- --name "Kitchen speaker"
//! cargo run -p castfan-daemon --bin spike-cast -- --ip 192.168.1.50 --volume 0.3
//! ```

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use clap::Parser;
use mdns_sd::{ServiceDaemon, ServiceEvent};
use rust_cast::channels::heartbeat::HeartbeatResponse;
use rust_cast::channels::media::{Media, Metadata, MusicTrackMediaMetadata, StreamType};
use rust_cast::channels::receiver::CastDeviceApp;
use rust_cast::{CastDevice, ChannelMessage};

#[derive(Parser)]
#[command(about = "Spike B: cast a URL to a device and watch the protocol")]
struct Args {
    /// Discover the device by its friendly name (mDNS `fn` property).
    #[arg(long, conflicts_with = "ip")]
    name: Option<String>,
    /// Or connect directly (IP or IP:port; default port 8009).
    #[arg(long)]
    ip: Option<String>,
    /// Media URL to load.
    #[arg(
        long,
        default_value = "https://ia800905.us.archive.org/19/items/FREE_background_music_dhalius/backsound.mp3"
    )]
    url: String,
    #[arg(long, default_value = "audio/mpeg")]
    content_type: String,
    /// Receiver volume 0.0–1.0.
    #[arg(long)]
    volume: Option<f32>,
    /// LOAD as LIVE stream type (for unbounded streams).
    #[arg(long)]
    live: bool,
}

fn discover(name: &str, timeout: Duration) -> anyhow::Result<SocketAddr> {
    println!("→ discovering “{name}” via mDNS…");
    let mdns = ServiceDaemon::new()?;
    let rx = mdns.browse("_googlecast._tcp.local.")?;
    let deadline = Instant::now() + timeout;
    let mut found = None;
    while found.is_none() && Instant::now() < deadline {
        if let Ok(ServiceEvent::ServiceResolved(info)) = rx.recv_timeout(Duration::from_millis(250))
        {
            let friendly = info
                .get_property_val_str("fn")
                .unwrap_or_default()
                .to_string();
            println!("  seen: {friendly}");
            if friendly == name {
                if let Some(ip) = info.get_addresses_v4().into_iter().next() {
                    found = Some(SocketAddr::new(std::net::IpAddr::V4(ip), info.get_port()));
                }
            }
        }
    }
    let _ = mdns.stop_browse("_googlecast._tcp.local.");
    let _ = mdns.shutdown();
    found.with_context(|| format!("device “{name}” not found within {timeout:?}"))
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let addr = match (&args.name, &args.ip) {
        (Some(name), None) => discover(name, Duration::from_secs(10))?,
        (None, Some(ip)) => {
            if ip.contains(':') {
                ip.parse()?
            } else {
                format!("{ip}:8009").parse()?
            }
        }
        _ => bail!("pass exactly one of --name or --ip"),
    };

    println!("→ connecting to {addr}");
    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    device.heartbeat.ping()?;

    let app = device
        .receiver
        .launch_app(&CastDeviceApp::DefaultMediaReceiver)?;
    println!(
        "→ launched {} (session {})",
        app.display_name, app.session_id
    );
    device.connection.connect(app.transport_id.as_str())?;

    let media = Media {
        content_id: args.url.clone(),
        stream_type: if args.live {
            StreamType::Live
        } else {
            StreamType::Buffered
        },
        content_type: args.content_type.clone(),
        metadata: Some(Metadata::MusicTrack(MusicTrackMediaMetadata {
            title: Some("castfan spike".into()),
            ..Default::default()
        })),
        duration: None,
    };
    let status = device
        .media
        .load(app.transport_id.as_str(), app.session_id.as_str(), &media)?;
    for entry in &status.entries {
        println!("→ MEDIA {:?} on {addr} ({})", entry.player_state, args.url);
    }

    if let Some(v) = args.volume {
        let applied = device.receiver.set_volume(v)?;
        println!("→ volume set to {:?}", applied.level);
    }

    println!("→ watching protocol messages (Ctrl-C to quit)…");
    loop {
        match device.receive() {
            Ok(ChannelMessage::Heartbeat(HeartbeatResponse::Ping)) => {
                device.heartbeat.pong()?;
                println!("  PING → PONG");
            }
            Ok(msg) => println!("  {msg:?}"),
            Err(e) => {
                println!("  receive error: {e}");
                bail!("connection lost");
            }
        }
    }
}
