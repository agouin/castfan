//! Per-device audio stream: an unbounded WAV body that trails the ring's
//! write head by `base_delay + device_delay`.
//!
//! How delay actually works: on connect we *blast* the whole backlog
//! (`total` frames behind the head) as fast as the client reads, then pace
//! at 1× (bounded by the write head). The Cast device buffers that backlog,
//! so the audible latency is our total delay. Changing the delay knob is a
//! *relative* jump of the read position — back = replay a slice (plays
//! later), forward = skip a slice (plays earlier, consuming device buffer).
//! Absolute re-anchoring only happens on connect and after falling out of
//! the ring (`TooOld`), because only then is the device buffer known-dead.

pub mod wav;

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{self, Stream};

use crate::registry::Device;
use crate::ring::{ReadResult, RingBuffer, CHANNELS, SAMPLE_RATE};

/// Frames per yielded chunk (100 ms).
const CHUNK_FRAMES: usize = (SAMPLE_RATE / 10) as usize;
/// Poll cadence while waiting at the write head.
const HEAD_POLL: Duration = Duration::from_millis(25);

fn ms_to_frames(ms: i64) -> i64 {
    ms * SAMPLE_RATE as i64 / 1000
}

struct ReaderState {
    ring: Arc<RingBuffer>,
    device: Arc<Device>,
    base_delay_ms: u64,
    /// Logical frame position. Negative = "before daemon start": those
    /// frames are synthesized as silence so delay jumps stay calibrated
    /// even when they reach past the beginning of history.
    pos: i64,
    last_delay_ms: Option<i64>,
    header_sent: bool,
}

impl ReaderState {
    /// Frames of backlog to PRIME the device with: the intended audible
    /// delay (base + trim) minus the device's own inherent buffering
    /// (`latency_ms`) — priming that too would stack the two. Floors at 0:
    /// a device whose inherent latency exceeds base+trim simply plays as
    /// close to live as it physically can.
    fn total_frames(&self, device_delay_ms: i64) -> u64 {
        (self.base_delay_ms as i64 + device_delay_ms - self.device.latency_ms as i64).max(0) as u64
            * SAMPLE_RATE
            / 1000
    }
}

/// Infinite WAV byte stream for one device. Ends only when the client
/// disconnects (the stream future is dropped).
pub fn wav_stream(
    ring: Arc<RingBuffer>,
    device: Arc<Device>,
    base_delay_ms: u64,
) -> impl Stream<Item = Result<Bytes, Infallible>> + Send {
    let state = ReaderState {
        ring,
        device,
        base_delay_ms,
        pos: 0,
        last_delay_ms: None,
        header_sent: false,
    };

    stream::unfold(state, |mut st| async move {
        if !st.header_sent {
            st.header_sent = true;
            return Some((Ok(Bytes::copy_from_slice(&wav::infinite_wav_header())), st));
        }

        let mut buf = vec![0i16; CHUNK_FRAMES * CHANNELS];
        loop {
            let delay_ms = st.device.delay_ms();
            match st.last_delay_ms {
                None => {
                    // Fresh connection: prime the device with the full
                    // backlog. Right after daemon start there is less
                    // history than `total`; the shortfall is emitted as
                    // pre-start silence (pos < 0) so calibration holds.
                    st.pos = st.ring.write_frame() as i64 - st.total_frames(delay_ms) as i64;
                    st.last_delay_ms = Some(delay_ms);
                    st.device.set_stream_epoch(st.pos);
                }
                Some(prev) if prev != delay_ms => {
                    // Knob moved: relative jump, keep device buffer intact.
                    let delta = ms_to_frames(delay_ms - prev);
                    st.pos -= delta;
                    st.last_delay_ms = Some(delay_ms);
                    st.device.adjust_stream_epoch(-delta);
                }
                _ => {}
            }

            if st.pos < 0 {
                // Pre-start frames exist only conceptually: pure silence.
                let frames = CHUNK_FRAMES.min((-st.pos) as usize);
                st.pos += frames as i64;
                return Some((
                    Ok(wav::samples_to_bytes(&vec![0i16; frames * CHANNELS])),
                    st,
                ));
            }

            match st.ring.read_at(st.pos as u64, &mut buf) {
                ReadResult::Ok(frames) => {
                    st.pos += frames as i64;
                    buf.truncate(frames * CHANNELS);
                    return Some((Ok(wav::samples_to_bytes(&buf)), st));
                }
                ReadResult::NotYetWritten => {
                    tokio::time::sleep(HEAD_POLL).await;
                }
                ReadResult::TooOld { oldest } => {
                    // Fell out of the ring (client stalled >buffer). The
                    // device buffer state is unknowable; re-prime. Clamp to
                    // `oldest` so this arm can never spin (even if config
                    // ever allowed total delay ≥ ring capacity again).
                    tracing::warn!(device = %st.device.id, "stream reader fell behind; re-anchoring");
                    let old_pos = st.pos;
                    st.pos = st
                        .ring
                        .write_frame()
                        .saturating_sub(st.total_frames(delay_ms))
                        .max(oldest) as i64;
                    st.device.adjust_stream_epoch(st.pos - old_pos);
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, RuntimeState};
    use crate::events::new_bus;
    use crate::registry::Registry;
    use futures_util::StreamExt;

    fn pattern(start: u64, frames: usize) -> Vec<i16> {
        (0..frames)
            .flat_map(|i| {
                let v = ((start as usize + i) % 30_000) as i16;
                [v, -v]
            })
            .collect()
    }

    fn setup(base_delay_ms: u64) -> (Arc<RingBuffer>, Arc<Registry>) {
        let cfg: Config = toml::from_str(&format!(
            r#"
            [daemon]
            base_delay_ms = {base_delay_ms}
            [[devices]]
            name = "Test"
            "#
        ))
        .unwrap();
        let reg = Arc::new(Registry::new(&cfg, &RuntimeState::default(), new_bus()));
        let ring = Arc::new(RingBuffer::new(SAMPLE_RATE)); // 1 s ring
        (ring, reg)
    }

    #[tokio::test(start_paused = true)]
    async fn header_then_backlog_then_paced() {
        let (ring, reg) = setup(100); // 100 ms base delay = 4410 frames
        let device = reg.get("test").unwrap();

        // 200 ms of audio exists before the client connects.
        ring.write(&pattern(0, 8820));

        let mut s = Box::pin(wav_stream(ring.clone(), device, 100));

        let header = s.next().await.unwrap().unwrap();
        assert_eq!(&header[..], &wav::infinite_wav_header()[..]);

        // Backlog: anchored 4410 frames behind head 8820 → frames 4410…8820.
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(4410, 4410)));

        // Caught up with the head; new audio must arrive before more bytes.
        ring.write(&pattern(8820, 441));
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(8820, 441)));
    }

    #[tokio::test(start_paused = true)]
    async fn delay_increase_replays_relative_slice() {
        let (ring, reg) = setup(100);
        let device = reg.get("test").unwrap();
        ring.write(&pattern(0, 8820));

        let mut s = Box::pin(wav_stream(ring.clone(), device.clone(), 100));
        s.next().await.unwrap().unwrap(); // header
        s.next().await.unwrap().unwrap(); // backlog → pos now 8820 (head)

        // +50 ms of delay = jump back 2205 frames from current pos.
        reg.set_delay("test", 50).unwrap();
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(8820 - 2205, 2205)));
    }

    #[tokio::test(start_paused = true)]
    async fn delay_decrease_skips_forward_and_waits() {
        let (ring, reg) = setup(100);
        let device = reg.get("test").unwrap();
        ring.write(&pattern(0, 8820));

        let mut s = Box::pin(wav_stream(ring.clone(), device.clone(), 100));
        s.next().await.unwrap().unwrap(); // header
        let chunk = s.next().await.unwrap().unwrap(); // backlog 4410..8820
        assert_eq!(chunk.len(), 4410 * CHANNELS * 2);

        // -50 ms: skip 2205 frames ahead of the head → stalls until the
        // writer passes that point.
        reg.set_delay("test", -50).unwrap();
        ring.write(&pattern(8820, 2205)); // exactly up to the skip point: still nothing to read
        ring.write(&pattern(11025, 100));
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(11025, 100)));
    }

    #[tokio::test(start_paused = true)]
    async fn latency_compensation_reduces_priming() {
        // Device with 60 ms inherent latency and 100 ms base: prime only
        // 40 ms of backlog — its own buffer supplies the remaining 60 ms.
        let cfg: Config = toml::from_str(
            r#"
            [daemon]
            base_delay_ms = 100
            [[devices]]
            name = "Test"
            latency_ms = 60
            "#,
        )
        .unwrap();
        let reg = Arc::new(Registry::new(&cfg, &RuntimeState::default(), new_bus()));
        let ring = Arc::new(RingBuffer::new(SAMPLE_RATE));
        let device = reg.get("test").unwrap();
        ring.write(&pattern(0, 8820)); // 200 ms of audio

        let mut s = Box::pin(wav_stream(ring.clone(), device.clone(), 100));
        s.next().await.unwrap().unwrap(); // header
                                          // Anchored only 40 ms (1764 frames) behind head 8820.
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(8820 - 1764, 1764)));
        // Epoch recorded for latency measurement.
        assert_eq!(device.stream_epoch(), Some(8820 - 1764));
    }

    #[tokio::test(start_paused = true)]
    async fn under_primed_start_emits_pre_start_silence() {
        let (ring, reg) = setup(100); // wants 4410 frames of backlog…
        let device = reg.get("test").unwrap();
        ring.write(&pattern(0, 2205)); // …but only 2205 exist yet

        let mut s = Box::pin(wav_stream(ring.clone(), device, 100));
        s.next().await.unwrap().unwrap(); // header

        // The missing history is synthesized as silence, keeping the
        // device primed with exactly `total` frames.
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk.len(), 2205 * CHANNELS * 2);
        assert!(chunk.iter().all(|&b| b == 0));

        // Then the real audio from frame 0.
        let chunk = s.next().await.unwrap().unwrap();
        assert_eq!(chunk, wav::samples_to_bytes(&pattern(0, 2205)));
    }
}
