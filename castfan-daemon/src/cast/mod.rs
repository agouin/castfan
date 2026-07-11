//! Google Cast controller: mDNS discovery, one supervisor + volume applier
//! per configured device, session threads (see `session.rs` for the
//! threading constraints that shape all of this).

pub mod session;

use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use castfan_types::{ApiEvent, DeviceState};
use mdns_sd::{ServiceDaemon, ServiceEvent};
use rust_cast::CastDevice;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;

use crate::events::Bus;
use crate::registry::{Device, Registry};
use session::{Cmd, SessionEnd, SessionParams};

const GOOGLECAST: &str = "_googlecast._tcp.local.";

pub(crate) fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub struct CastOptions {
    /// Config override for the host part of stream URLs; autodetected
    /// per device when `None`.
    pub advertise_host: Option<String>,
    /// Actual bound HTTP port of the daemon.
    pub http_port: u16,
    /// Title shown on device displays (the Spotify device name).
    pub stream_title: String,
}

pub async fn run(
    registry: Arc<Registry>,
    bus: Bus,
    opts: CastOptions,
    shutdown: CancellationToken,
) {
    let opts = Arc::new(opts);
    let mut handles = vec![tokio::spawn(discovery_task(registry.clone(), shutdown.clone()))];
    for device in registry.all().iter().cloned() {
        if device.kind != castfan_types::DeviceKind::Cast {
            continue; // local outputs are driven by crate::local
        }
        handles.push(tokio::spawn(supervise(
            registry.clone(),
            device.clone(),
            bus.clone(),
            opts.clone(),
            shutdown.clone(),
        )));
        handles.push(tokio::spawn(volume_applier(device, bus.clone(), shutdown.clone())));
    }
    for h in handles {
        let _ = h.await;
    }
    tracing::info!("cast controller stopped");
}

/// Browse `_googlecast._tcp` forever, matching the `fn` (friendly name) TXT
/// property against configured device names. Devices move IPs; we just keep
/// updating the registry and let supervisors pick changes up.
async fn discovery_task(registry: Arc<Registry>, shutdown: CancellationToken) {
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let daemon = match ServiceDaemon::new() {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!("mdns daemon failed: {e}; retrying");
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => continue,
                }
            }
        };
        let rx = match daemon.browse(GOOGLECAST) {
            Ok(rx) => rx,
            Err(e) => {
                tracing::warn!("mdns browse failed: {e}; retrying");
                let _ = daemon.shutdown();
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => continue,
                }
            }
        };
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    let _ = daemon.shutdown();
                    return;
                }
                ev = rx.recv_async() => match ev {
                    Ok(ServiceEvent::ServiceResolved(info)) => {
                        let Some(name) = info.get_property_val_str("fn") else { continue };
                        for device in registry.all() {
                            if device.kind == castfan_types::DeviceKind::Cast && device.name == name {
                                if let Some(ip) = info.get_addresses_v4().into_iter().next() {
                                    let addr = SocketAddr::new(IpAddr::V4(ip), info.get_port());
                                    if device.addr() != Some(addr) {
                                        tracing::info!(device = %device.id, %addr, "cast device discovered");
                                    }
                                    registry.set_addr(&device.id, Some(addr));
                                }
                            }
                        }
                    }
                    // ServiceRemoved gives the mDNS instance name (a UUID),
                    // not the friendly name — ignore it; dead devices show
                    // up as session errors and get rediscovered.
                    Ok(_) => {}
                    Err(e) => {
                        tracing::warn!("mdns receive failed: {e}; restarting browser");
                        let _ = daemon.shutdown();
                        // Backoff so a persistently broken daemon can't
                        // rebuild in a tight loop.
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        }
                        break;
                    }
                }
            }
        }
    }
}

/// Wait until something about this device changed (bus event), with a 5 s
/// poll fallback. Returns false on shutdown. (Shared with `crate::local`.)
pub(crate) async fn wait_for_change(
    rx: &mut tokio::sync::broadcast::Receiver<ApiEvent>,
    id: &str,
    shutdown: &CancellationToken,
) -> bool {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return false,
            _ = tokio::time::sleep(Duration::from_secs(5)) => return true,
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device }) if device.id == id => return true,
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => return true,
                Err(RecvError::Closed) => return false,
            }
        }
    }
}

/// While a session runs, forward "stop" intents (device disabled, daemon
/// shutdown) into its command channel. The session sees the command after
/// its next inbound message (≤ ~5 s, the device's PING cadence).
async fn watch_quit(
    device: Arc<Device>,
    bus: Bus,
    shutdown: CancellationToken,
    cmd_tx: std::sync::mpsc::Sender<Cmd>,
) {
    let mut rx = bus.subscribe();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                let _ = cmd_tx.send(Cmd::Quit);
                return;
            }
            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                if !device.enabled() {
                    let _ = cmd_tx.send(Cmd::Quit);
                    return;
                }
            }
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) if d.id == device.id && !d.enabled => {
                    let _ = cmd_tx.send(Cmd::Quit);
                    return;
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => {
                    if !device.enabled() {
                        let _ = cmd_tx.send(Cmd::Quit);
                        return;
                    }
                }
                Err(RecvError::Closed) => return,
            }
        }
    }
}

async fn supervise(
    registry: Arc<Registry>,
    device: Arc<Device>,
    bus: Bus,
    opts: Arc<CastOptions>,
    shutdown: CancellationToken,
) {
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
        let Some(addr) = device.addr() else {
            registry.set_state(&device.id, DeviceState::Discovering);
            if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                return;
            }
            continue;
        };

        registry.set_state(&device.id, DeviceState::Connecting);
        let nonce = device.bump_nonce();
        let stream_url =
            stream_url(opts.advertise_host.as_deref(), addr, opts.http_port, &device.id, nonce);
        let (cmd_tx, cmd_rx) = std::sync::mpsc::channel();
        let watcher = tokio::spawn(watch_quit(
            device.clone(),
            bus.clone(),
            shutdown.clone(),
            cmd_tx,
        ));
        let params = SessionParams {
            device: device.clone(),
            addr,
            stream_url,
            stream_title: opts.stream_title.clone(),
        };
        let started = Instant::now();
        let end = run_session_watched(registry.clone(), &device, params, cmd_rx, &shutdown).await;
        watcher.abort();

        if shutdown.is_cancelled() {
            return;
        }
        match end {
            SessionEnd::Quit => continue, // loop top handles disabled state
            SessionEnd::Hijacked => {
                registry.set_state(&device.id, DeviceState::Hijacked);
                tracing::warn!(device = %device.id, "standing down until re-enabled");
                // Stand down until the user re-enables (POST enabled resets
                // the state to Discovering) or disables outright.
                while device.enabled() && device.state() == DeviceState::Hijacked {
                    if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                        return;
                    }
                }
                backoff = Duration::from_secs(1);
            }
            SessionEnd::Error(e) => {
                if started.elapsed() > Duration::from_secs(60) {
                    backoff = Duration::from_secs(1);
                }
                tracing::warn!(device = %device.id, "session error: {e}; retrying in {backoff:?}");
                registry.set_state(&device.id, DeviceState::Reconnecting);
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

/// Run one session on a detached OS thread, watching its liveness.
///
/// rust_cast has no socket timeouts, so a silently-dead peer wedges the
/// thread in `receive()` forever. Cast devices PING every ~5 s: no activity
/// for 30 s after connect (150 s during connect, where the OS TCP connect
/// timeout rules) means the connection is dead — abandon the thread (it
/// exits whenever the kernel notices; it must NOT be a `spawn_blocking`
/// task or runtime shutdown would wait on it) and let the supervisor retry.
async fn run_session_watched(
    registry: Arc<Registry>,
    device: &Arc<Device>,
    params: SessionParams,
    cmd_rx: std::sync::mpsc::Receiver<Cmd>,
    shutdown: &CancellationToken,
) -> SessionEnd {
    let activity = Arc::new(AtomicU64::new(now_secs()));
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel();
    let thread = std::thread::Builder::new().name(format!("cast-{}", device.id)).spawn({
        let activity = activity.clone();
        move || {
            let _ = done_tx.send(session::run_session(registry, params, cmd_rx, activity));
        }
    });
    if let Err(e) = thread {
        return SessionEnd::Error(format!("failed to spawn session thread: {e}"));
    }

    loop {
        tokio::select! {
            end = &mut done_rx => {
                return end.unwrap_or_else(|_| SessionEnd::Error("session thread died".into()));
            }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {
                let idle = now_secs().saturating_sub(activity.load(Ordering::Relaxed));
                let limit = if device.state() == DeviceState::Connected { 30 } else { 150 };
                if idle > limit {
                    tracing::warn!(
                        device = %device.id,
                        idle_s = idle,
                        "session unresponsive; abandoning its thread and reconnecting"
                    );
                    return SessionEnd::Error(format!("watchdog: no traffic for {idle}s"));
                }
            }
            _ = shutdown.cancelled() => {
                // watch_quit already queued Cmd::Quit; give the thread a
                // moment to stop the receiver app, then move on (it is
                // detached — it cannot block process exit).
                return match tokio::time::timeout(Duration::from_secs(3), &mut done_rx).await {
                    Ok(end) => end.unwrap_or(SessionEnd::Quit),
                    Err(_) => SessionEnd::Quit,
                };
            }
        }
    }
}

/// Latency-sensitive volume path: the persistent session thread only wakes
/// on inbound traffic (≤ ~5 s), so API volume changes are applied through a
/// short-lived dedicated connection instead. Latest value wins.
async fn volume_applier(device: Arc<Device>, bus: Bus, shutdown: CancellationToken) {
    let mut rx = bus.subscribe();
    let mut last_applied: Option<f32> = None;
    let mut retry = false;
    loop {
        if retry {
            // A failed apply re-checks shortly instead of waiting for the
            // next event (which might never come).
            retry = false;
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        } else {
            let relevant = tokio::select! {
                _ = shutdown.cancelled() => return,
                ev = rx.recv() => match ev {
                    Ok(ApiEvent::DeviceChanged { device: d }) if d.id == device.id => true,
                    Ok(_) => false,
                    Err(RecvError::Lagged(_)) => true,
                    Err(RecvError::Closed) => return,
                }
            };
            if !relevant {
                continue;
            }
        }
        if device.state() != DeviceState::Connected {
            last_applied = None;
            continue;
        }
        if last_applied.is_none() {
            // Session just connected; it applied the registry volume itself
            // at LOAD time (it reads the value late, not at spawn).
            last_applied = Some(device.volume());
            continue;
        }
        let target = device.volume();
        if let Some(l) = last_applied {
            if (l - target).abs() <= 0.005 {
                continue;
            }
        }
        // Debounce a dragging slider, then apply whatever is current.
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_millis(150)) => {}
        }
        while rx.try_recv().is_ok() {}
        let v = device.volume();
        let Some(addr) = device.addr() else { continue };
        match apply_volume_detached(addr, v).await {
            Ok(()) => {
                tracing::debug!(device = %device.id, volume = v, "volume applied");
                last_applied = Some(v);
            }
            Err(e) => {
                tracing::warn!(device = %device.id, "volume apply failed: {e}; will retry");
                retry = true;
            }
        }
    }
}

/// Apply on a detached thread with a deadline — a dead device must neither
/// block the applier nor leave blocking work for runtime shutdown to await.
async fn apply_volume_detached(addr: SocketAddr, v: f32) -> Result<(), String> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = tx.send(apply_volume(addr, v).map_err(|e| e.to_string()));
    });
    match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err("volume thread died".into()),
        Err(_) => Err("timed out".into()),
    }
}

fn apply_volume(addr: SocketAddr, v: f32) -> Result<(), rust_cast::errors::Error> {
    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    device.receiver.set_volume(v)?;
    Ok(())
}

/// The URL a specific Cast device fetches its stream from.
fn stream_url(
    advertise_host: Option<&str>,
    device_addr: SocketAddr,
    http_port: u16,
    device_id: &str,
    nonce: u64,
) -> String {
    let host = match advertise_host {
        Some(h) => h.to_string(),
        None => match local_ip_for(device_addr) {
            Some(ip) => ip.to_string(),
            None => {
                tracing::warn!("could not autodetect LAN address; set daemon.advertise_host");
                "127.0.0.1".into()
            }
        },
    };
    format!("http://{host}:{http_port}/stream/{device_id}?nonce={nonce}")
}

/// Which local address routes to this peer (no packets are sent).
pub fn local_ip_for(peer: SocketAddr) -> Option<IpAddr> {
    let sock = UdpSocket::bind(("0.0.0.0", 0)).ok()?;
    sock.connect(peer).ok()?;
    Some(sock.local_addr().ok()?.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_url_prefers_advertise_host() {
        let addr: SocketAddr = "192.168.1.50:8009".parse().unwrap();
        assert_eq!(
            stream_url(Some("myhost.lan"), addr, 8977, "kitchen-speaker", 3),
            "http://myhost.lan:8977/stream/kitchen-speaker?nonce=3"
        );
        let auto = stream_url(None, "127.0.0.1:8009".parse().unwrap(), 8977, "x", 1);
        assert_eq!(auto, "http://127.0.0.1:8977/stream/x?nonce=1");
    }

    #[test]
    fn local_ip_for_loopback_is_loopback() {
        let ip = local_ip_for("127.0.0.1:9".parse().unwrap()).unwrap();
        assert!(ip.is_loopback());
    }
}
