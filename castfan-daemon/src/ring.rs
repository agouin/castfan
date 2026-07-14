//! Timestamped PCM ring buffer with a wall-clock-driven writer.
//!
//! The write head advances at exactly [`SAMPLE_RATE`] frames per second
//! whether or not the source delivers audio; shortfall is filled with
//! silence. This single decision makes pauses, track gaps and source
//! hiccups invisible to the Cast devices: their HTTP streams never starve.
//!
//! Frame positions are monotonic `u64` counters since daemon start. Readers
//! (one per Cast device) trail the write head by `base_delay + device_delay`
//! and never coordinate with the writer beyond the lock in here.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

pub const SAMPLE_RATE: u64 = 44_100;
pub const CHANNELS: usize = 2;

/// Result of [`RingBuffer::read_at`].
#[derive(Debug, PartialEq, Eq)]
pub enum ReadResult {
    /// `n` frames were copied into the output buffer (may be fewer than
    /// requested if the reader is close to the write head).
    Ok(usize),
    /// The requested position has been overwritten. The reader should
    /// re-anchor itself relative to the current write head.
    TooOld { oldest: u64 },
    /// The requested position is at or ahead of the write head; wait.
    NotYetWritten,
}

struct Inner {
    /// Interleaved samples; length = capacity_frames * CHANNELS.
    buf: Vec<i16>,
    /// Total frames ever written (monotonic). The next write lands at
    /// `write_frame % capacity_frames`.
    write_frame: u64,
}

pub struct RingBuffer {
    inner: RwLock<Inner>,
    capacity_frames: u64,
}

impl RingBuffer {
    pub fn new(capacity_frames: u64) -> Self {
        assert!(capacity_frames > 0);
        RingBuffer {
            inner: RwLock::new(Inner {
                buf: vec![0i16; capacity_frames as usize * CHANNELS],
                write_frame: 0,
            }),
            capacity_frames,
        }
    }

    pub fn capacity_frames(&self) -> u64 {
        self.capacity_frames
    }

    /// Current write head (frames written since start).
    pub fn write_frame(&self) -> u64 {
        self.inner.read().write_frame
    }

    /// Append interleaved samples. `samples.len()` must be a multiple of
    /// [`CHANNELS`]. Writing more than the capacity keeps only the tail.
    pub fn write(&self, samples: &[i16]) {
        debug_assert_eq!(samples.len() % CHANNELS, 0);
        let mut inner = self.inner.write();
        let cap_samples = self.capacity_frames as usize * CHANNELS;

        // Only the tail of an oversized write can survive; skip the rest
        // but still account for the skipped frames in write_frame.
        let (skip_samples, samples) = if samples.len() > cap_samples {
            (
                samples.len() - cap_samples,
                &samples[samples.len() - cap_samples..],
            )
        } else {
            (0, samples)
        };
        inner.write_frame += (skip_samples / CHANNELS) as u64;

        let mut pos = (inner.write_frame % self.capacity_frames) as usize * CHANNELS;
        for chunk in samples.chunks(cap_samples - pos) {
            inner.buf[pos..pos + chunk.len()].copy_from_slice(chunk);
            pos = (pos + chunk.len()) % cap_samples;
        }
        inner.write_frame += (samples.len() / CHANNELS) as u64;
    }

    /// Copy frames starting at absolute frame position `frame` into `out`
    /// (interleaved; `out.len()` must be a multiple of [`CHANNELS`]).
    pub fn read_at(&self, frame: u64, out: &mut [i16]) -> ReadResult {
        debug_assert_eq!(out.len() % CHANNELS, 0);
        let inner = self.inner.read();
        let wf = inner.write_frame;
        let oldest = wf.saturating_sub(self.capacity_frames);

        if frame >= wf {
            return ReadResult::NotYetWritten;
        }
        if frame < oldest {
            return ReadResult::TooOld { oldest };
        }

        let want = (out.len() / CHANNELS) as u64;
        let n = want.min(wf - frame) as usize;
        let cap_samples = self.capacity_frames as usize * CHANNELS;
        let mut pos = (frame % self.capacity_frames) as usize * CHANNELS;
        let mut copied = 0usize;
        while copied < n * CHANNELS {
            let run = (cap_samples - pos).min(n * CHANNELS - copied);
            out[copied..copied + run].copy_from_slice(&inner.buf[pos..pos + run]);
            copied += run;
            pos = (pos + run) % cap_samples;
        }
        ReadResult::Ok(n)
    }
}

/// Sender half handed to the audio source (librespot sink). Cheap to clone.
///
/// `send` blocks when the queue is full — librespot's player thread paces
/// itself against real time this way.
#[derive(Clone)]
pub struct SourceQueue {
    tx: SyncSender<Vec<i16>>,
    queued_samples: Arc<AtomicI64>,
}

impl SourceQueue {
    /// Push a chunk of interleaved samples. Blocks on backpressure.
    /// Returns `false` if the clock task is gone (daemon shutting down).
    pub fn send(&self, samples: Vec<i16>) -> bool {
        let n = samples.len() as i64;
        if self.tx.send(samples).is_ok() {
            self.queued_samples.fetch_add(n, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Samples currently sitting in the queue (occupancy diagnostics).
    pub fn queued_samples(&self) -> i64 {
        self.queued_samples.load(Ordering::Relaxed)
    }
}

/// The clock task: advances the ring write head in real time, draining the
/// source queue and padding with silence.
pub struct RingClock {
    ring: Arc<RingBuffer>,
    rx: Receiver<Vec<i16>>,
    queued_samples: Arc<AtomicI64>,
    /// Partially consumed chunk from the queue.
    carry: Vec<i16>,
    carry_off: usize,
}

/// Create the ring's source queue and clock pair. `queue_chunks` bounds the
/// source channel (each chunk is one librespot packet, tens of ms).
pub fn source_channel(ring: Arc<RingBuffer>, queue_chunks: usize) -> (SourceQueue, RingClock) {
    let (tx, rx) = std::sync::mpsc::sync_channel(queue_chunks);
    let queued_samples = Arc::new(AtomicI64::new(0));
    (
        SourceQueue {
            tx,
            queued_samples: queued_samples.clone(),
        },
        RingClock {
            ring,
            rx,
            queued_samples,
            carry: Vec::new(),
            carry_off: 0,
        },
    )
}

impl RingClock {
    /// Run until cancelled. Ticks every 10 ms; each tick writes exactly the
    /// frames owed by wall time (so missed ticks self-correct), sourced from
    /// the queue and padded with silence.
    pub async fn run(mut self, shutdown: CancellationToken) {
        const TICK: Duration = Duration::from_millis(10);
        // Cap a single catch-up at ring capacity: after a long stall
        // (laptop suspend), skip the un-representable frames instead of
        // synthesizing minutes of silence.
        let start = tokio::time::Instant::now();
        let mut written: u64 = 0; // frames this task has accounted for
        let mut interval = tokio::time::interval(TICK);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut scratch: Vec<i16> = Vec::new();
        let mut ticks: u64 = 0;

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = interval.tick() => {}
            }

            let target = (start.elapsed().as_nanos() * SAMPLE_RATE as u128 / 1_000_000_000) as u64;
            let mut owed = target.saturating_sub(written);
            if owed > self.ring.capacity_frames {
                written += owed - self.ring.capacity_frames;
                owed = self.ring.capacity_frames;
            }

            while owed > 0 {
                let chunk_frames = owed.min(SAMPLE_RATE / 10) as usize; // ≤100 ms per write
                scratch.clear();
                scratch.resize(chunk_frames * CHANNELS, 0);
                let filled = self.fill(&mut scratch);
                debug_assert_eq!(filled % CHANNELS, 0);
                self.ring.write(&scratch);
                written += chunk_frames as u64;
                owed -= chunk_frames as u64;
            }

            ticks += 1;
            if ticks.is_multiple_of(1000) {
                tracing::debug!(
                    write_frame = self.ring.write_frame(),
                    queued_samples = self.queued_samples.load(Ordering::Relaxed),
                    "ring clock occupancy"
                );
            }
        }
        tracing::info!("ring clock stopped");
    }

    /// Fill `out` from carry + queue; remainder stays zero (silence).
    /// Returns the number of real (non-silence) samples placed.
    fn fill(&mut self, out: &mut [i16]) -> usize {
        let mut filled = 0usize;
        while filled < out.len() {
            if self.carry_off < self.carry.len() {
                let n = (self.carry.len() - self.carry_off).min(out.len() - filled);
                out[filled..filled + n]
                    .copy_from_slice(&self.carry[self.carry_off..self.carry_off + n]);
                self.carry_off += n;
                filled += n;
                self.queued_samples.fetch_sub(n as i64, Ordering::Relaxed);
                continue;
            }
            match self.rx.try_recv() {
                Ok(chunk) => {
                    self.carry = chunk;
                    self.carry_off = 0;
                }
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }
        filled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(start: u64, frames: usize) -> Vec<i16> {
        // Distinct per-frame values in both channels.
        (0..frames)
            .flat_map(|i| {
                let v = ((start as usize + i) % 30_000) as i16;
                [v, -v]
            })
            .collect()
    }

    #[test]
    fn roundtrip_simple() {
        let ring = RingBuffer::new(100);
        ring.write(&pattern(0, 10));
        let mut out = vec![0i16; 10 * CHANNELS];
        assert_eq!(ring.read_at(0, &mut out), ReadResult::Ok(10));
        assert_eq!(out, pattern(0, 10));
    }

    #[test]
    fn partial_read_near_head() {
        let ring = RingBuffer::new(100);
        ring.write(&pattern(0, 10));
        let mut out = vec![0i16; 20 * CHANNELS];
        assert_eq!(ring.read_at(5, &mut out), ReadResult::Ok(5));
        assert_eq!(&out[..5 * CHANNELS], &pattern(5, 5)[..]);
    }

    #[test]
    fn not_yet_written() {
        let ring = RingBuffer::new(100);
        ring.write(&pattern(0, 10));
        let mut out = vec![0i16; CHANNELS];
        assert_eq!(ring.read_at(10, &mut out), ReadResult::NotYetWritten);
        assert_eq!(ring.read_at(999, &mut out), ReadResult::NotYetWritten);
    }

    #[test]
    fn wraparound_and_too_old() {
        let ring = RingBuffer::new(100);
        // 150 frames through a 100-frame ring: frames 50..150 survive.
        ring.write(&pattern(0, 80));
        ring.write(&pattern(80, 70));
        assert_eq!(ring.write_frame(), 150);

        let mut out = vec![0i16; 100 * CHANNELS];
        assert_eq!(ring.read_at(50, &mut out), ReadResult::Ok(100));
        assert_eq!(out, pattern(50, 100));

        assert_eq!(
            ring.read_at(49, &mut out),
            ReadResult::TooOld { oldest: 50 }
        );

        // Read straddling the physical wrap point.
        let mut out = vec![0i16; 10 * CHANNELS];
        assert_eq!(ring.read_at(95, &mut out), ReadResult::Ok(10));
        assert_eq!(out, pattern(95, 10));
    }

    #[test]
    fn oversized_write_keeps_tail() {
        let ring = RingBuffer::new(100);
        ring.write(&pattern(0, 250));
        assert_eq!(ring.write_frame(), 250);
        let mut out = vec![0i16; 100 * CHANNELS];
        assert_eq!(ring.read_at(150, &mut out), ReadResult::Ok(100));
        assert_eq!(out, pattern(150, 100));
    }

    #[tokio::test(start_paused = true)]
    async fn clock_writes_realtime_with_silence_fill() {
        let ring = Arc::new(RingBuffer::new(SAMPLE_RATE * 2));
        let (queue, clock) = source_channel(ring.clone(), 64);
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(clock.run(shutdown.clone()));
        // Let the clock task start (it anchors its epoch on first poll).
        tokio::task::yield_now().await;

        // 100 ms of real audio, then nothing (source "paused").
        let real = pattern(1, (SAMPLE_RATE / 10) as usize);
        assert!(queue.send(real.clone()));

        tokio::time::advance(Duration::from_millis(500)).await;
        tokio::task::yield_now().await;

        // ~500 ms of frames must exist regardless of source starvation.
        let wf = ring.write_frame();
        assert!(
            (wf as i64 - (SAMPLE_RATE / 2) as i64).abs() <= 441 * 2,
            "write head should track wall time, got {wf}"
        );

        // The first 100 ms is the real audio…
        let mut out = vec![0i16; real.len()];
        assert_eq!(
            ring.read_at(0, &mut out),
            ReadResult::Ok((SAMPLE_RATE / 10) as usize)
        );
        assert_eq!(out, real);
        // …followed by silence.
        let mut out = vec![0i16; 100 * CHANNELS];
        assert_eq!(
            ring.read_at(SAMPLE_RATE / 10, &mut out),
            ReadResult::Ok(100)
        );
        assert!(out.iter().all(|&s| s == 0));

        shutdown.cancel();
        task.await.unwrap();
    }
}
