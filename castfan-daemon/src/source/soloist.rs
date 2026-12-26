//! Spotify source backed by Soloist, Spotify's official headless client.
//!
//! Spotify refuses audio keys to librespot for a growing set of accounts
//! ("error audio key 0 1"), so this backend lets Soloist do the Connect and
//! decoding work. Soloist only plays to PipeWire/PulseAudio: we give it a
//! private null sink, record that sink's monitor into the ring queue, and
//! follow its loopback WebSocket for now-playing state.
//!
//! The null sink's clock is a CLOCK_MONOTONIC timer, the same clock that
//! drives the ring, so capture and ring do not drift apart.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use castfan_types::{ApiEvent, NowPlaying, PlaybackState};
use futures_util::StreamExt;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio_util::sync::CancellationToken;

use crate::config::SpotifyConfig;
use crate::events::Bus;
use crate::ring::{SourceQueue, CHANNELS, SAMPLE_RATE};

const SINK_PREFIX: &str = "castfan_capture_";
/// Exit code Soloist uses once a build is past its 90-day lifetime.
const EXIT_BUILD_EXPIRED: i32 = 10;
/// Silence queued ahead of the capture so scheduling jitter doesn't underrun
/// the ring clock (which would punch silent holes into the music).
const CUSHION_MS: u64 = 200;
/// Beyond this backlog (e.g. after a suspend) drop audio, not add latency.
const MAX_BACKLOG_MS: u64 = 1000;

const fn samples(ms: u64) -> usize {
    (SAMPLE_RATE * ms / 1000) as usize * CHANNELS
}

/// Locate the Soloist binary: explicit path, then `$PATH`, then `~/.local/bin`.
pub fn find_binary(cfg: &SpotifyConfig) -> Option<PathBuf> {
    if let Some(p) = &cfg.soloist_path {
        return p.is_file().then(|| p.clone());
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    let home = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/bin"));
    std::env::split_paths(&path)
        .chain(home)
        .map(|dir| dir.join("soloist"))
        .find(|p| p.is_file())
}

async fn pactl(args: &[&str]) -> anyhow::Result<String> {
    let out = Command::new("pactl")
        .args(args)
        .output()
        .await
        .context("running pactl (install pulseaudio-utils)")?;
    if !out.status.success() {
        bail!(
            "pactl {} failed: {}",
            args[0],
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// `(module id, owner pid)` of every castfan capture sink in the output of
/// `pactl list short modules`.
fn capture_modules(list: &str) -> Vec<(String, u32)> {
    list.lines()
        .filter_map(|line| {
            let id = line.split_whitespace().next()?;
            let rest = line.split_once(&format!("sink_name={SINK_PREFIX}"))?.1;
            let pid: String = rest.chars().take_while(char::is_ascii_digit).collect();
            Some((id.to_owned(), pid.parse().ok()?))
        })
        .collect()
}

/// Private null sink; unloaded on drop.
struct CaptureSink {
    name: String,
    module: String,
}

impl CaptureSink {
    async fn create() -> anyhow::Result<Self> {
        // A killed daemon can't clean up; sweep sinks whose owner is gone.
        let own = std::process::id();
        for (id, pid) in capture_modules(&pactl(&["list", "short", "modules"]).await?) {
            if pid == own || !Path::new(&format!("/proc/{pid}")).exists() {
                let _ = pactl(&["unload-module", &id]).await;
            }
        }
        let name = format!("{SINK_PREFIX}{own}");
        let module = pactl(&[
            "load-module",
            "module-null-sink",
            &format!("sink_name={name}"),
            &format!("rate={SAMPLE_RATE}"),
            &format!("channels={CHANNELS}"),
            "sink_properties=device.description=castfan-capture",
        ])
        .await
        .context("creating the capture sink")?;
        Ok(CaptureSink { name, module })
    }
}

impl Drop for CaptureSink {
    fn drop(&mut self) {
        let _ = std::process::Command::new("pactl")
            .args(["unload-module", &self.module])
            .stderr(Stdio::null())
            .status();
    }
}

/// Copy captured PCM into the ring queue until EOF or daemon shutdown.
fn pump_pcm(mut pcm: impl Read, queue: SourceQueue) {
    if !queue.send(vec![0; samples(CUSHION_MS)]) {
        return;
    }
    let mut buf = vec![0u8; samples(20) * 2];
    while pcm.read_exact(&mut buf).is_ok() {
        if queue.queued_samples() > samples(MAX_BACKLOG_MS) as i64 {
            continue;
        }
        let chunk = buf
            .chunks_exact(2)
            .map(|b| i16::from_le_bytes([b[0], b[1]]))
            .collect();
        if !queue.send(chunk) {
            return;
        }
    }
}

fn text(v: &Value, pointer: &str) -> Option<String> {
    v.pointer(pointer)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Fold one Soloist WebSocket event into the now-playing state. Every track
/// or status change comes with a full `playback_state`; the rest is ignored.
fn apply_event(current: &NowPlaying, ev: &Value) -> NowPlaying {
    let mut next = current.clone();
    let kind = ev["type"].as_str().unwrap_or_default();
    match kind {
        "playback_state" | "playback_changed" => {
            match ev["status"].as_str() {
                Some("playing") => next.state = PlaybackState::Playing,
                Some("paused") => next.state = PlaybackState::Paused,
                Some("idle") => next.state = PlaybackState::Idle,
                // "buffering" is transient: keep the state so devices
                // aren't muted and unmuted around every track change.
                _ => {}
            }
            let item = &ev["item"];
            if let Some(title) = text(item, "/decorations/identity/name") {
                let creators: Vec<String> = item
                    .pointer("/decorations/creators")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|c| text(c, "/entity/decorations/identity/name"))
                    .collect();
                let covers = item
                    .pointer("/decorations/visual_identity/cover")
                    .and_then(Value::as_array);
                next.title = Some(title);
                next.artist = (!creators.is_empty()).then(|| creators.join(", "));
                next.album = text(item, "/decorations/parent/entity/decorations/identity/name");
                next.art_url = covers.and_then(|c| {
                    c.iter()
                        .find(|i| i["size"] == "default")
                        .or(c.first())
                        .and_then(|i| text(i, "/url"))
                });
            }
        }
        "auth_state" => {}
        _ => return next,
    }
    // Playback moved to another Connect device (or logged out).
    if ev["is_active"] == false {
        next.state = PlaybackState::Idle;
    }
    next
}

fn publish(now_playing: &Mutex<NowPlaying>, bus: &Bus, f: impl FnOnce(&NowPlaying) -> NowPlaying) {
    let changed = {
        let mut np = now_playing.lock();
        let next = f(&np);
        (next != *np).then(|| {
            *np = next.clone();
            next
        })
    };
    if let Some(now_playing) = changed {
        let _ = bus.send(ApiEvent::NowPlayingChanged { now_playing });
    }
}

/// Follow Soloist's event WebSocket forever, reconnecting as needed.
async fn follow_events(port: u16, now_playing: Arc<Mutex<NowPlaying>>, bus: Bus) {
    let url = format!("ws://127.0.0.1:{port}");
    loop {
        if let Ok((mut ws, _)) = tokio_tungstenite::connect_async(&url).await {
            tracing::debug!("following Soloist events on {url}");
            while let Some(Ok(msg)) = ws.next().await {
                let Ok(raw) = msg.to_text() else { continue };
                if let Ok(ev) = serde_json::from_str::<Value>(raw) {
                    publish(&now_playing, &bus, |np| apply_event(np, &ev));
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn forward_log(stream: impl AsyncRead + Unpin + Send + 'static) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stream).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            tracing::info!(target: "castfan_daemon::soloist", "{line}");
        }
    });
}

/// SIGTERM first so Soloist can sign off from Connect, then SIGKILL.
async fn stop(child: &mut Child) {
    if let Some(pid) = child.id() {
        // SAFETY: plain syscall; `id()` is Some only while unreaped, so the
        // pid still belongs to our child.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        if tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .is_err()
        {
            let _ = child.kill().await;
        }
    }
}

/// Run until shutdown (`Ok`) or until a piece dies (`Err`; the caller
/// restarts us).
pub async fn run(
    cfg: SpotifyConfig,
    queue: SourceQueue,
    bus: Bus,
    now_playing: Arc<Mutex<NowPlaying>>,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let binary = find_binary(&cfg).context(
        "Soloist binary not found; install it from \
         https://developer.spotify.com/documentation/soloist or set spotify.soloist_path",
    )?;
    let sink = CaptureSink::create().await?;

    let mut recorder = std::process::Command::new("parec")
        .arg(format!("--device={}.monitor", sink.name))
        .args(["--format=s16le", "--latency-msec=50"])
        .arg(format!("--rate={SAMPLE_RATE}"))
        .arg(format!("--channels={CHANNELS}"))
        .arg("--client-name=castfan")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .context("running parec (install pulseaudio-utils)")?;
    let pcm = recorder.stdout.take().expect("stdout is piped");
    // Queue sends block on backpressure, so this can't live on the runtime.
    let mut pump = tokio::task::spawn_blocking(move || pump_pcm(pcm, queue));

    let result = async {
        // Soloist can pick a port itself, but reports it through a file that
        // may be stale; choosing one here avoids reading the wrong port.
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let mut cmd = Command::new(&binary);
        cmd.args(["--device-name", &cfg.device_name])
            .args(["--integrator-name", "castfan"])
            .args(["--audio-device", &sink.name])
            // Loudness is castfan's job, per device: full-scale PCM here.
            .args(["--volume-passthrough", "--volume-normalization", "off"])
            .args(["--ws", &format!("127.0.0.1:{port}")]);
        if let Some(dir) = &cfg.soloist_data_dir {
            cmd.arg("--data-dir").arg(dir);
        }
        let mut soloist = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("starting {}", binary.display()))?;
        forward_log(soloist.stdout.take().expect("stdout is piped"));
        forward_log(soloist.stderr.take().expect("stderr is piped"));
        tracing::info!(name = %cfg.device_name, "Soloist started");

        tokio::select! {
            _ = shutdown.cancelled() => {
                stop(&mut soloist).await;
                Ok(())
            }
            status = soloist.wait() => {
                let status = status?;
                if status.code() == Some(EXIT_BUILD_EXPIRED) {
                    bail!(
                        "this Soloist build has expired (they last 90 days); download a new \
                         one from https://developer.spotify.com/documentation/soloist"
                    );
                }
                bail!(
                    "Soloist exited ({status}); see its log lines above. If it has no API \
                     key yet, run: soloist setup-api-key"
                )
            }
            _ = &mut pump => {
                stop(&mut soloist).await;
                bail!("audio capture stopped")
            }
            _ = follow_events(port, now_playing.clone(), bus.clone()) => unreachable!(),
        }
    }
    .await;

    let _ = recorder.kill();
    let _ = recorder.wait();
    publish(&now_playing, &bus, |np| NowPlaying {
        state: PlaybackState::Idle,
        ..np.clone()
    });
    match result {
        // Ctrl-C reaches the children too, so they may die first.
        Err(_) if shutdown.is_cancelled() => Ok(()),
        r => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn track(status: &str) -> Value {
        // Trimmed from a real Soloist 2.1.1 event.
        json!({
            "type": "playback_state", "status": status, "is_active": true,
            "item": {"decorations": {
                "identity": {"name": "Mele Kalikimaka"},
                "visual_identity": {"cover": [
                    {"url": "https://img/small", "size": "small"},
                    {"url": "https://img/default", "size": "default"}
                ]},
                "parent": {"entity": {"decorations": {"identity": {"name": "White Christmas"}}}},
                "creators": [
                    {"entity": {"decorations": {"identity": {"name": "Bing Crosby"}}}},
                    {"entity": {"decorations": {"identity": {"name": "The Andrews Sisters"}}}}
                ]
            }}
        })
    }

    #[test]
    fn playback_state_maps_to_now_playing() {
        let np = apply_event(&NowPlaying::default(), &track("playing"));
        assert_eq!(np.state, PlaybackState::Playing);
        assert_eq!(np.title.as_deref(), Some("Mele Kalikimaka"));
        assert_eq!(
            np.artist.as_deref(),
            Some("Bing Crosby, The Andrews Sisters")
        );
        assert_eq!(np.album.as_deref(), Some("White Christmas"));
        assert_eq!(np.art_url.as_deref(), Some("https://img/default"));
    }

    #[test]
    fn status_changes_keep_the_track() {
        let playing = apply_event(&NowPlaying::default(), &track("playing"));
        let paused = apply_event(
            &playing,
            &json!({"type": "playback_changed", "status": "paused"}),
        );
        assert_eq!(paused.state, PlaybackState::Paused);
        assert_eq!(paused.title, playing.title);
        // Buffering must not flap the state (it would mute the devices).
        assert_eq!(apply_event(&playing, &track("buffering")), playing);
        // Unknown events are ignored.
        assert_eq!(
            apply_event(&playing, &json!({"type": "volume_changed", "volume": 3})),
            playing
        );
    }

    #[test]
    fn losing_the_active_device_goes_idle() {
        let playing = apply_event(&NowPlaying::default(), &track("playing"));
        let mut elsewhere = track("playing");
        elsewhere["is_active"] = json!(false);
        assert_eq!(apply_event(&playing, &elsewhere).state, PlaybackState::Idle);
        let auth = json!({"type": "auth_state", "logged_in": true, "is_active": false});
        assert_eq!(apply_event(&playing, &auth).state, PlaybackState::Idle);
    }

    #[test]
    fn finds_only_our_capture_modules() {
        let list = "1\tlibpipewire-module-rt\t{ }\n\
            536870913\tmodule-null-sink\tsink_name=castfan_capture_4242 rate=44100\n\
            536870914\tmodule-null-sink\tsink_name=someone_else rate=44100";
        assert_eq!(capture_modules(list), vec![("536870913".to_owned(), 4242)]);
    }

    #[test]
    fn pump_forwards_pcm_after_the_cushion() {
        let ring = Arc::new(crate::ring::RingBuffer::new(SAMPLE_RATE));
        let (queue, _clock) = crate::ring::source_channel(ring, 64);
        let pcm: Vec<u8> = (0..samples(40)).flat_map(|_| 7i16.to_le_bytes()).collect();
        pump_pcm(&pcm[..], queue.clone());
        assert_eq!(
            queue.queued_samples() as usize,
            samples(CUSHION_MS) + samples(40)
        );
    }
}
