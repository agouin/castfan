//! Audio sources feeding the ring buffer. Spotify comes in through
//! either Soloist (Spotify's official headless client) or librespot; future PipeWire/AirPlay inputs get their own `run`-style entry points
//! writing into a [`crate::ring::SourceQueue`].

pub mod soloist;
pub mod spotify;
