//! Unbounded ("infinite") WAV framing: a standard RIFF header whose size
//! fields are 0xFFFFFFFF — the well-known trick for endless PCM-over-HTTP;
//! the Cast Default Media Receiver accepts it.

use bytes::Bytes;

use crate::ring::{CHANNELS, SAMPLE_RATE};

pub const BITS_PER_SAMPLE: u16 = 16;
pub const BYTES_PER_FRAME: usize = CHANNELS * (BITS_PER_SAMPLE as usize / 8);

/// 44-byte RIFF/WAVE header for 44.1 kHz stereo S16LE with unbounded size.
pub fn infinite_wav_header() -> [u8; 44] {
    let sample_rate = SAMPLE_RATE as u32;
    let channels = CHANNELS as u16;
    let block_align = BYTES_PER_FRAME as u16;
    let byte_rate = sample_rate * block_align as u32;

    let mut h = [0u8; 44];
    h[0..4].copy_from_slice(b"RIFF");
    h[4..8].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    h[8..12].copy_from_slice(b"WAVE");
    h[12..16].copy_from_slice(b"fmt ");
    h[16..20].copy_from_slice(&16u32.to_le_bytes()); // PCM fmt chunk size
    h[20..22].copy_from_slice(&1u16.to_le_bytes()); // audio format: PCM
    h[22..24].copy_from_slice(&channels.to_le_bytes());
    h[24..28].copy_from_slice(&sample_rate.to_le_bytes());
    h[28..32].copy_from_slice(&byte_rate.to_le_bytes());
    h[32..34].copy_from_slice(&block_align.to_le_bytes());
    h[34..36].copy_from_slice(&BITS_PER_SAMPLE.to_le_bytes());
    h[36..40].copy_from_slice(b"data");
    h[40..44].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    h
}

/// Interleaved i16 samples → little-endian PCM bytes.
pub fn samples_to_bytes(samples: &[i16]) -> Bytes {
    let mut out = Vec::with_capacity(samples.len() * 2);
    for s in samples {
        out.extend_from_slice(&s.to_le_bytes());
    }
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_layout() {
        let h = infinite_wav_header();
        assert_eq!(&h[0..4], b"RIFF");
        assert_eq!(u32::from_le_bytes(h[4..8].try_into().unwrap()), 0xFFFF_FFFF);
        assert_eq!(&h[8..16], b"WAVEfmt ");
        assert_eq!(u32::from_le_bytes(h[16..20].try_into().unwrap()), 16);
        assert_eq!(u16::from_le_bytes(h[20..22].try_into().unwrap()), 1);
        assert_eq!(u16::from_le_bytes(h[22..24].try_into().unwrap()), 2);
        assert_eq!(u32::from_le_bytes(h[24..28].try_into().unwrap()), 44_100);
        assert_eq!(u32::from_le_bytes(h[28..32].try_into().unwrap()), 176_400);
        assert_eq!(u16::from_le_bytes(h[32..34].try_into().unwrap()), 4);
        assert_eq!(u16::from_le_bytes(h[34..36].try_into().unwrap()), 16);
        assert_eq!(&h[36..40], b"data");
        assert_eq!(
            u32::from_le_bytes(h[40..44].try_into().unwrap()),
            0xFFFF_FFFF
        );
    }

    #[test]
    fn sample_bytes_le() {
        let b = samples_to_bytes(&[0x0102, -2]);
        assert_eq!(&b[..], &[0x02, 0x01, 0xFE, 0xFF]);
    }
}
