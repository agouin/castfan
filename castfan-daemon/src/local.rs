//! Local audio output ("this computer"): a cpal output stream that pulls
//! from the shared ring with the same delay/volume semantics as any Cast
//! device — it is just another ring consumer, clocked by the sound card.
//!
//! Positioning mirrors `stream::wav_stream`: anchor `total` frames behind
//! the write head, relative jumps on delay changes, negative positions are
//! pre-start silence. Two local twists:
//! - the sound card clock drifts against the ring clock (tens of ppm ⇒
//!   seconds/day), so when the actual offset deviates >250 ms from the
//!   target the cursor hard re-anchors (tiny audible skip, self-healing —
//!   also covers machine suspend);
//! - volume is applied in software (a `v²` taper, roughly matching how
//!   Cast receivers feel), read atomically from the registry per buffer.
//!
//! cpal 0.18 notes (verified against source): `Stream` is Send+Sync, so the
//! supervisor task owns it directly; streams never auto-start (`play()`);
//! `ErrorKind::Xrun` is recoverable (worker restarts itself) while
//! `DeviceNotAvailable`/`StreamInvalidated` kill the stream → rebuild.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use castfan_types::{ApiEvent, DeviceState, PlaybackState};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{BufferSize, ErrorKind, StreamConfig};
use tokio_util::sync::CancellationToken;

use crate::cast::wait_for_change;
use crate::events::Bus;
use crate::registry::{Device, Registry};
use crate::ring::{ReadResult, RingBuffer, CHANNELS, SAMPLE_RATE};

/// Re-anchor when the real offset drifts this far from the target.
const DRIFT_LIMIT_MS: i64 = 250;

fn ms_to_frames(ms: i64) -> i64 {
    ms * SAMPLE_RATE as i64 / 1000
}

/// Cursor state carried across audio callbacks. Pure logic — unit-testable
/// without any audio device.
struct Cursor {
    pos: i64,
    last_delay_ms: Option<i64>,
    base_delay_ms: i64,
    /// Inherent output latency compensation (config `latency_ms`; ~0 for
    /// PipeWire, but honored for symmetry with cast/dlna).
    latency_ms: i64,
}

impl Cursor {
    fn new(base_delay_ms: u64, latency_ms: u64) -> Self {
        Cursor {
            pos: 0,
            last_delay_ms: None,
            base_delay_ms: base_delay_ms as i64,
            latency_ms: latency_ms as i64,
        }
    }

    /// Fill `out` (interleaved) from the ring at the cursor, honoring the
    /// current delay knob and applying `gain`. Shortfalls become silence.
    fn fill(&mut self, ring: &RingBuffer, delay_ms: i64, gain: f32, out: &mut [i16]) {
        let head = ring.write_frame() as i64;
        let total = ms_to_frames((self.base_delay_ms + delay_ms - self.latency_ms).max(0));

        match self.last_delay_ms {
            None => self.pos = head - total,
            Some(prev) if prev != delay_ms => self.pos -= ms_to_frames(delay_ms - prev),
            _ => {}
        }
        self.last_delay_ms = Some(delay_ms);

        // Sound-card clock drift / machine suspend: hard re-anchor once the
        // real offset strays too far from the target.
        if (head - self.pos - total).abs() > ms_to_frames(DRIFT_LIMIT_MS) {
            self.pos = head - total;
        }

        out.fill(0);
        let mut filled_frames = 0usize;
        let want_frames = out.len() / CHANNELS;

        // Pre-start portion stays silence but advances the cursor.
        if self.pos < 0 {
            let n = want_frames.min((-self.pos) as usize);
            self.pos += n as i64;
            filled_frames += n;
        }

        if filled_frames < want_frames {
            let dst = &mut out[filled_frames * CHANNELS..];
            match ring.read_at(self.pos as u64, dst) {
                ReadResult::Ok(n) => {
                    self.pos += n as i64;
                    // Anything past `n` stays silence; the cursor does NOT
                    // advance past unwritten frames (they'll be played next
                    // callback — the offset check above bounds the creep).
                }
                ReadResult::NotYetWritten => {}
                ReadResult::TooOld { oldest } => {
                    self.pos = (head - total).max(oldest as i64);
                }
            }
        }

        if (gain - 1.0).abs() > f32::EPSILON {
            // v² taper ≈ perceptual volume; linear 0.5 would be barely
            // quieter, v² lands near -12 dB like most device volumes.
            let g = gain * gain;
            for s in out.iter_mut() {
                *s = (*s as f32 * g) as i16;
            }
        }
    }
}

fn fatal(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::DeviceNotAvailable | ErrorKind::StreamInvalidated
    )
}

fn build_stream(
    ring: Arc<RingBuffer>,
    device: Arc<Device>,
    base_delay_ms: u64,
    muted: Arc<AtomicBool>,
    err_tx: tokio::sync::mpsc::UnboundedSender<cpal::Error>,
) -> Result<cpal::Stream, cpal::Error> {
    let host = cpal::default_host();
    let output = host.default_output_device().ok_or_else(|| {
        cpal::Error::with_message(ErrorKind::DeviceNotAvailable, "no default output device")
    })?;
    let name = output
        .description()
        .map(|d| d.name().to_owned())
        .unwrap_or_else(|_| "unknown".into());
    tracing::info!(device = %device.id, output = %name, "opening local audio output");

    // 44.1 kHz stereo i16, exactly what the ring holds. On PipeWire's ALSA
    // "default" PCM this always opens (the graph resamples); f32 fallback
    // for the rare host that rejects i16.
    let config = StreamConfig {
        channels: CHANNELS as u16,
        sample_rate: SAMPLE_RATE as u32,
        buffer_size: BufferSize::Default,
    };

    let make_err_cb = |tx: tokio::sync::mpsc::UnboundedSender<cpal::Error>| {
        move |e: cpal::Error| {
            let _ = tx.send(e);
        }
    };

    let mut cursor = Cursor::new(base_delay_ms, device.latency_ms);
    let stream = {
        let ring_i16 = ring.clone();
        let dev_i16 = device.clone();
        let muted_i16 = muted.clone();
        match output.build_output_stream::<i16, _, _>(
            config,
            move |data: &mut [i16], _| {
                cursor.fill(&ring_i16, dev_i16.delay_ms(), dev_i16.volume(), data);
                // Pause-mute: cursor keeps advancing (timeline preserved);
                // the doomed buffered audio drains silently.
                if muted_i16.load(Ordering::Relaxed) {
                    data.fill(0);
                }
            },
            make_err_cb(err_tx.clone()),
            None,
        ) {
            Ok(s) => s,
            Err(e) if e.kind() == ErrorKind::UnsupportedConfig => {
                tracing::info!(device = %device.id, "i16 output unsupported; using f32");
                let mut cursor = Cursor::new(base_delay_ms, device.latency_ms);
                let mut scratch: Vec<i16> = Vec::new();
                output.build_output_stream::<f32, _, _>(
                    config,
                    move |data: &mut [f32], _| {
                        scratch.clear();
                        scratch.resize(data.len(), 0);
                        cursor.fill(&ring, device.delay_ms(), device.volume(), &mut scratch);
                        if muted.load(Ordering::Relaxed) {
                            data.fill(0.0);
                            return;
                        }
                        for (dst, src) in data.iter_mut().zip(&scratch) {
                            *dst = *src as f32 / 32768.0;
                        }
                    },
                    make_err_cb(err_tx),
                    None,
                )?
            }
            Err(e) => return Err(e),
        }
    };
    // cpal 0.18: streams never start on their own.
    stream.play()?;
    Ok(stream)
}

/// Supervise one local output device until shutdown: build the stream when
/// enabled, rebuild with backoff on fatal errors, tear down when disabled.
pub async fn run(
    registry: Arc<Registry>,
    device: Arc<Device>,
    ring: Arc<RingBuffer>,
    bus: Bus,
    shutdown: CancellationToken,
) {
    // Pause-mute flag, flipped by playback-state events, read per buffer
    // in the audio callback.
    let muted = Arc::new(AtomicBool::new(false));
    tokio::spawn({
        let muted = muted.clone();
        let bus = bus.clone();
        let shutdown = shutdown.clone();
        async move {
            let mut rx = bus.subscribe();
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    ev = rx.recv() => match ev {
                        Ok(ApiEvent::NowPlayingChanged { now_playing }) => {
                            muted.store(now_playing.state == PlaybackState::Paused, Ordering::Relaxed);
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    }
                }
            }
        }
    });

    let mut rx = bus.subscribe();
    let mut backoff = Duration::from_secs(1);
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if !device.enabled() {
            registry.set_state(&device.id, DeviceState::Disabled);
            if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                return;
            }
            continue;
        }

        registry.set_state(&device.id, DeviceState::Connecting);
        let (err_tx, mut err_rx) = tokio::sync::mpsc::unbounded_channel();
        let stream = match build_stream(
            ring.clone(),
            device.clone(),
            registry.base_delay_ms,
            muted.clone(),
            err_tx,
        ) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(device = %device.id, "local output failed: {e}; retrying in {backoff:?}");
                registry.set_state(&device.id, DeviceState::Reconnecting);
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
                continue;
            }
        };
        registry.set_state(&device.id, DeviceState::Connected);
        let since = tokio::time::Instant::now();
        // Local playback latency is deterministic: exactly the primed
        // backlog (plus a few ms of output buffer). Publish it so the UIs
        // show all devices in the same terms.
        let report_latency = |registry: &Registry| {
            let ms = (registry.base_delay_ms as i64 + device.delay_ms() - device.latency_ms as i64)
                .max(0);
            registry.set_measured_latency(&device.id, ms);
        };
        report_latency(&registry);

        // Hold the stream until something changes.
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return, // stream drops with us
                err = err_rx.recv() => match err {
                    Some(e) if fatal(e.kind()) => {
                        tracing::warn!(device = %device.id, "local output died: {e}; rebuilding");
                        break;
                    }
                    Some(e) => tracing::debug!(device = %device.id, "audio warning: {e}"),
                    None => break,
                },
                alive = wait_for_change(&mut rx, &device.id, &shutdown) => {
                    if !alive {
                        return;
                    }
                    if !device.enabled() {
                        break; // drop the stream; loop top shows Disabled
                    }
                    // volume/delay changes are read inside the callback;
                    // keep the reported latency in step with the knob.
                    report_latency(&registry);
                }
            }
        }
        drop(stream);
        // Reset backoff only after a stream that proved stable — a device
        // that builds fine but dies right away (flapping sink) must still
        // escalate instead of rebuilding at 1 Hz forever.
        if since.elapsed() > Duration::from_secs(60) {
            backoff = Duration::from_secs(1);
        }
        if device.enabled() && !shutdown.is_cancelled() {
            registry.set_state(&device.id, DeviceState::Reconnecting);
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(start: u64, frames: usize) -> Vec<i16> {
        (0..frames)
            .flat_map(|i| {
                let v = ((start as usize + i) % 30_000) as i16;
                [v, -v]
            })
            .collect()
    }

    #[test]
    fn cursor_anchors_and_reads() {
        let ring = RingBuffer::new(SAMPLE_RATE); // 1 s
        ring.write(&pattern(0, 8820)); // 200 ms
        let mut c = Cursor::new(100, 0); // 100 ms base delay

        let mut out = vec![0i16; 4410 * CHANNELS];
        c.fill(&ring, 0, 1.0, &mut out);
        // Anchored 4410 behind head 8820 → frames 4410..8820.
        assert_eq!(out, pattern(4410, 4410));
    }

    #[test]
    fn cursor_prestart_silence_then_audio() {
        let ring = RingBuffer::new(SAMPLE_RATE);
        ring.write(&pattern(0, 2205)); // only 50 ms exists
        let mut c = Cursor::new(100, 0); // wants 100 ms of backlog

        let mut out = vec![0i16; 4410 * CHANNELS];
        c.fill(&ring, 0, 1.0, &mut out);
        // First 2205 frames silence (pre-start), then frames 0..2205.
        assert!(out[..2205 * CHANNELS].iter().all(|&s| s == 0));
        assert_eq!(&out[2205 * CHANNELS..], &pattern(0, 2205)[..]);
    }

    #[test]
    fn cursor_underrun_is_silence_without_advancing() {
        let ring = RingBuffer::new(SAMPLE_RATE);
        ring.write(&pattern(0, 8820));
        let mut c = Cursor::new(100, 0); // total 4410 behind head 8820

        // Consume the entire backlog → cursor reaches the head.
        let mut out = vec![0i16; 4410 * CHANNELS];
        c.fill(&ring, 0, 1.0, &mut out);
        assert_eq!(out, pattern(4410, 4410));

        // No new audio yet: silence, and the cursor must NOT advance (the
        // late frames play next callback; drift re-anchor bounds the creep).
        let before = c.pos;
        c.fill(&ring, 0, 1.0, &mut out);
        assert!(out.iter().all(|&s| s == 0));
        assert_eq!(c.pos, before);
    }

    #[test]
    fn cursor_delay_jump_and_drift_reanchor() {
        let ring = RingBuffer::new(SAMPLE_RATE * 2);
        ring.write(&pattern(0, 44100)); // 1 s of audio
        let mut c = Cursor::new(200, 0);

        let mut out = vec![0i16; 441 * CHANNELS];
        c.fill(&ring, 0, 1.0, &mut out); // anchor at head-8820
        assert_eq!(out, pattern(44100 - 8820, 441));

        // +100 ms → jump back 4410 (relative), replays earlier audio.
        c.fill(&ring, 100, 1.0, &mut out);
        assert_eq!(out, pattern(44100 - 8820 + 441 - 4410, 441));

        // Simulate massive drift: cursor way off target → re-anchor.
        c.pos = 0;
        c.fill(&ring, 100, 1.0, &mut out);
        let expected_anchor = 44100 - ms_to_frames(300);
        assert_eq!(out, pattern(expected_anchor as u64, 441));
    }

    #[test]
    fn gain_scales_samples() {
        let ring = RingBuffer::new(SAMPLE_RATE);
        ring.write(&vec![10_000i16; 200 * CHANNELS]);
        let mut c = Cursor::new(0, 0);
        c.pos = 0;
        c.last_delay_ms = Some(0); // skip anchoring

        let mut out = vec![0i16; 100 * CHANNELS];
        c.fill(&ring, 0, 0.5, &mut out);
        // v² taper: 0.5 → 0.25 amplitude.
        assert!(out.iter().all(|&s| s == 2500));
    }
}
