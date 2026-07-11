//! Spike E: validate the DLNA/UPnP renderer path against real hardware
//! (e.g. a Yamaha RX-V6A) — discover renderers, print their control
//! endpoints, optionally LOAD a URL and watch the transport state.
//!
//! ```sh
//! cargo run -p castfan-daemon --bin spike-dlna                       # discover only
//! cargo run -p castfan-daemon --bin spike-dlna -- --name "RX-V6A BD3B32" \
//!     --url http://<this-host>:8978/stream/sine.wav --volume 0.25
//! ```
//! (pair with `spike-sine` for a tone source; note the .wav suffix)

use anyhow::Context;
use castfan_daemon::dlna;
use clap::Parser;

#[derive(Parser)]
#[command(about = "Spike E: drive a DLNA MediaRenderer")]
struct Args {
    /// Renderer friendly name; omit to just list what's discovered.
    #[arg(long)]
    name: Option<String>,
    /// Media URL to LOAD (no query strings — Yamaha chokes on '&').
    #[arg(long)]
    url: Option<String>,
    /// Volume 0.0–1.0 to set after Play.
    #[arg(long)]
    volume: Option<f32>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();

    println!("→ scanning for MediaRenderers (SSDP, ~4s)…");
    let renderers = dlna::discover_once().await?;
    if renderers.is_empty() {
        println!("  none found. (Receiver in network standby? DMC Control disabled?)");
        return Ok(());
    }
    for (addr, eps) in &renderers {
        println!(
            "  “{}” @ {addr}\n     AVTransport      {}\n     RenderingControl {} (vol max {})",
            eps.friendly_name, eps.av_control, eps.rc_control, eps.vol_max
        );
    }

    let Some(name) = args.name else { return Ok(()) };
    let (_, eps) = renderers
        .iter()
        .find(|(_, e)| e.friendly_name == name)
        .with_context(|| format!("renderer “{name}” not found"))?;

    if let Some(url) = &args.url {
        println!("→ SetAVTransportURI {url}");
        dlna::set_uri(eps, url, "castfan spike").await?;
        println!("→ Play");
        dlna::play(eps).await?;
    }
    if let Some(v) = args.volume {
        println!("→ SetVolume {v}");
        dlna::set_volume(eps, v).await?;
        println!("   GetVolume → {:?}", dlna::get_volume(eps).await?);
    }

    println!("→ polling transport state (Ctrl-C to quit; leaves media playing)…");
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("→ Stop");
                let _ = dlna::stop(eps).await;
                return Ok(());
            }
            _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => {
                match dlna::transport_state(eps).await {
                    Ok(s) => println!("  {s}"),
                    Err(e) => println!("  transport error: {e:#}"),
                }
            }
        }
    }
}
