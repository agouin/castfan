//! Broadcast event bus. Everything user-visible that changes — device state,
//! now-playing — is published here as a [`castfan_types::ApiEvent`]; the SSE
//! endpoint, cast sessions (for on-screen metadata) and logs all subscribe.

use castfan_types::ApiEvent;
use tokio::sync::broadcast;

pub type Bus = broadcast::Sender<ApiEvent>;

pub fn new_bus() -> Bus {
    // Slow SSE consumers lag rather than block publishers.
    broadcast::channel(256).0
}
