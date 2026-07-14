//! Spike A: prove the librespot embedding end-to-end — zeroconf discovery,
//! Spotify Connect session, custom Sink dumping raw PCM to a file.
//!
//! Run it, pick the device in the Spotify app on your phone, play a song,
//! Ctrl-C, then verify the capture:
//!
//! ```sh
//! cargo run -p castfan-daemon --bin spike-spotify
//! aplay -f S16_LE -r 44100 -c 2 spike.pcm     # or: ffplay -f s16le -ar 44100 -ch_layout stereo spike.pcm
//! ```

use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use futures_util::StreamExt;
use librespot_connect::{ConnectConfig, Spirc};
use librespot_core::cache::Cache;
use librespot_core::{Session, SessionConfig};
use librespot_discovery::{DeviceType, Discovery};
use librespot_playback::audio_backend::{Sink, SinkError, SinkResult};
use librespot_playback::config::PlayerConfig;
use librespot_playback::convert::Converter;
use librespot_playback::decoder::AudioPacket;
use librespot_playback::mixer::softmixer::SoftMixer;
use librespot_playback::mixer::{Mixer, MixerConfig, NoOpVolume};
use librespot_playback::player::Player;

#[derive(Parser)]
#[command(about = "Spike A: librespot → raw PCM file")]
struct Args {
    /// Name shown in the Spotify device picker.
    #[arg(long, default_value = "castfan spike")]
    name: String,
    /// Output file (raw interleaved s16le stereo 44.1 kHz).
    #[arg(long, default_value = "spike.pcm")]
    out: PathBuf,
    /// Credential cache directory.
    #[arg(long, default_value = "/tmp/castfan-spike-cache")]
    cache: PathBuf,
}

struct FileSink {
    file: File,
    bytes: Arc<AtomicU64>,
}

impl Sink for FileSink {
    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        if let AudioPacket::Samples(samples) = packet {
            let pcm = converter.f64_to_s16(&samples);
            let mut buf = Vec::with_capacity(pcm.len() * 2);
            for s in &pcm {
                buf.extend_from_slice(&s.to_le_bytes());
            }
            self.file
                .write_all(&buf)
                .map_err(|e| SinkError::OnWrite(e.to_string()))?;
            self.bytes.fetch_add(buf.len() as u64, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn device_id(name: &str) -> String {
    let mut id: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    id.truncate(40);
    while id.len() < 40 {
        id.push('0');
    }
    id
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();

    std::fs::create_dir_all(&args.cache)?;
    let device_id = device_id(&args.name);
    let session_config = SessionConfig {
        device_id: device_id.clone(),
        ..SessionConfig::default()
    };
    let cache = Cache::new(Some(&args.cache), Some(&args.cache), None, None)?;

    let mut discovery = Discovery::builder(device_id, session_config.client_id.clone())
        .name(args.name.clone())
        .device_type(DeviceType::Speaker)
        .port(0)
        .launch()
        .context("launching zeroconf discovery")?;
    println!(
        "→ open Spotify on your phone and pick “{}” in the device picker",
        args.name
    );

    let credentials = match cache.credentials() {
        Some(c) => {
            println!("→ using cached credentials");
            c
        }
        None => discovery
            .next()
            .await
            .context("discovery ended before credentials")?,
    };

    let bytes = Arc::new(AtomicU64::new(0));
    let file = File::create(&args.out)?;
    let session = Session::new(session_config, Some(cache));
    let sink_bytes = bytes.clone();
    let player = Player::new(
        PlayerConfig::default(),
        session.clone(),
        Box::new(NoOpVolume),
        move || {
            Box::new(FileSink {
                file,
                bytes: sink_bytes,
            })
        },
    );
    let mixer: Arc<dyn Mixer> = Arc::new(SoftMixer::open(MixerConfig::default())?);
    let (spirc, spirc_fut) = Spirc::new(
        ConnectConfig {
            name: args.name.clone(),
            ..ConnectConfig::default()
        },
        session,
        credentials,
        player,
        mixer,
    )
    .await
    .context("starting Spirc")?;
    let spirc_task = tokio::spawn(spirc_fut);

    // Throughput meter: healthy playback is 176 400 bytes/s.
    let meter = tokio::spawn({
        let bytes = bytes.clone();
        async move {
            let mut last = 0u64;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let now = bytes.load(Ordering::Relaxed);
                if now != last {
                    println!("  {} bytes/s ({} total)", now - last, now);
                    last = now;
                }
            }
        }
    });

    tokio::signal::ctrl_c().await?;
    println!("\n→ shutting down");
    meter.abort();
    let _ = spirc.shutdown();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), spirc_task).await;
    discovery.shutdown().await;

    let total = bytes.load(Ordering::Relaxed);
    println!("captured {total} bytes to {}", args.out.display());
    println!(
        "verify:  aplay -f S16_LE -r 44100 -c 2 {}",
        args.out.display()
    );
    Ok(())
}
