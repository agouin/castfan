//! Audio sources feeding the ring buffer. v1 ships Spotify (librespot);
//! future PipeWire/AirPlay inputs get their own `run`-style entry points
//! writing into a [`crate::ring::SourceQueue`].

pub mod spotify;
