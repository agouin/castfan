//! castfan daemon library: Spotify Connect in, N Google Cast streams out.
//!
//! The binary (`main.rs`) and the spike/diagnostic binaries (`src/bin/`)
//! wire these modules together.

pub mod api;
pub mod cast;
pub mod config;
pub mod dlna;
pub mod events;
pub mod local;
pub mod registry;
pub mod ring;
pub mod source;
pub mod stream;
