//! Google Cast controller: mDNS discovery, one supervisor + volume applier
//! per configured device, session threads (see `session.rs` for the
//! threading constraints that shape all of this).

pub mod session;

use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use castfan_types::{ApiEvent, DeviceState, NowPlaying, PlaybackState};
use mdns_sd::{ServiceDaemon, ServiceEvent};
use parking_lot::Mutex;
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
    /// Live track info for metadata-enabled devices.
    pub now_playing: Arc<Mutex<NowPlaying>>,
    /// Ring buffer, for latency measurement (head position).
    pub ring: Arc<crate::ring::RingBuffer>,
}

pub async fn run(
    registry: Arc<Registry>,
    bus: Bus,
    opts: CastOptions,
    shutdown: CancellationToken,
) {
    let opts = Arc::new(opts);
    // Subscribe before the initial sweep so devices discovered in between
    // are not missed.
    let mut rx = bus.subscribe();
    let mut handles = vec![tokio::spawn(discovery_task(
        registry.clone(),
        shutdown.clone(),
    ))];
    let mut supervised = std::collections::HashSet::new();

    let mut spawn_for = |device: Arc<Device>, handles: &mut Vec<tokio::task::JoinHandle<()>>| {
        if device.kind != castfan_types::DeviceKind::Cast || !supervised.insert(device.id.clone()) {
            return;
        }
        handles.push(tokio::spawn(supervise(
            registry.clone(),
            device.clone(),
            bus.clone(),
            opts.clone(),
            shutdown.clone(),
        )));
        handles.push(tokio::spawn(volume_controller(
            registry.clone(),
            device.clone(),
            bus.clone(),
            shutdown.clone(),
        )));
        handles.push(tokio::spawn(latency_poller(
            registry.clone(),
            device,
            opts.ring.clone(),
            shutdown.clone(),
        )));
    };

    for device in registry.all() {
        spawn_for(device, &mut handles);
    }
    // Devices keep appearing at runtime (mDNS/SSDP discovery adds them to
    // the registry, which publishes DeviceChanged): supervise them live.
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) => {
                    if let Some(device) = registry.get(&d.id) {
                        spawn_for(device, &mut handles);
                    }
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => {
                    for device in registry.all() {
                        spawn_for(device, &mut handles);
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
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
                        // Unknown friendly name → add it to the registry as
                        // a disabled entry the user can enable from any UI.
                        registry.add_discovered(name, castfan_types::DeviceKind::Cast);
                        for device in registry.all() {
                            if device.kind == castfan_types::DeviceKind::Cast && device.name == name {
                                if let Some(ip) = info.get_addresses_v4().into_iter().next() {
                                    let addr = SocketAddr::new(IpAddr::V4(ip), info.get_port());
                                    if device.addr() != Some(addr) {
                                        tracing::info!(device = %device.id, %addr, "cast device resolved");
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

/// Coalesce rapid track-skips; at most one metadata re-LOAD per this.
const METADATA_RELOAD_MIN_INTERVAL: Duration = Duration::from_secs(10);

/// While a session runs: forward "stop" intents (device disabled, daemon
/// shutdown) into its command channel, and — for metadata-enabled devices —
/// schedule a stream re-LOAD on track changes, timed `base+trim` later so
/// the fresh display lands when the new track's audio reaches the device.
/// The session sees commands after its next inbound message (≤ ~5 s, the
/// device's PING cadence).
async fn watch_session(
    device: Arc<Device>,
    bus: Bus,
    shutdown: CancellationToken,
    cmd_tx: std::sync::mpsc::Sender<Cmd>,
    base_delay_ms: u64,
    // What the session's initial LOAD will carry — reload only on tracks
    // that differ from this (covers connecting before any music played).
    initial_track: (Option<String>, Option<String>),
) {
    let mut rx = bus.subscribe();
    let mut last_track = initial_track;
    let mut reload_at: Option<tokio::time::Instant> = None;
    let mut last_reload = tokio::time::Instant::now() - METADATA_RELOAD_MIN_INTERVAL;
    loop {
        let deadline =
            reload_at.unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(1));
        tokio::select! {
            _ = shutdown.cancelled() => {
                let _ = cmd_tx.send(Cmd::Quit);
                return;
            }
            _ = tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_secs(1))) => {
                if !device.enabled() {
                    let _ = cmd_tx.send(Cmd::Quit);
                    return;
                }
                if let Some(at) = reload_at {
                    let now = tokio::time::Instant::now();
                    if now >= at {
                        if now < last_reload + METADATA_RELOAD_MIN_INTERVAL {
                            reload_at = Some(last_reload + METADATA_RELOAD_MIN_INTERVAL);
                        } else {
                            reload_at = None;
                            last_reload = now;
                            let _ = cmd_tx.send(Cmd::ReloadMetadata);
                        }
                    }
                }
            }
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) if d.id == device.id && !d.enabled => {
                    let _ = cmd_tx.send(Cmd::Quit);
                    return;
                }
                Ok(ApiEvent::NowPlayingChanged { now_playing }) if device.metadata => {
                    let track = (now_playing.title.clone(), now_playing.artist.clone());
                    if track.0.is_some() && track != last_track {
                        last_track = track;
                        let total_ms =
                            (base_delay_ms as i64 + device.delay_ms()).max(0) as u64;
                        tracing::info!(
                            device = %device.id,
                            in_ms = total_ms,
                            "track changed; scheduling metadata re-LOAD"
                        );
                        reload_at =
                            Some(tokio::time::Instant::now() + Duration::from_millis(total_ms));
                    }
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
        let stream_url_base = stream_url_base(
            opts.advertise_host.as_deref(),
            addr,
            opts.http_port,
            &device.id,
        );
        let (cmd_tx, cmd_rx) = std::sync::mpsc::channel();
        let initial_track = {
            let np = opts.now_playing.lock();
            (np.title.clone(), np.artist.clone())
        };
        let watcher = tokio::spawn(watch_session(
            device.clone(),
            bus.clone(),
            shutdown.clone(),
            cmd_tx,
            registry.base_delay_ms,
            initial_track,
        ));
        let params = SessionParams {
            device: device.clone(),
            addr,
            stream_url_base,
            stream_title: opts.stream_title.clone(),
            now_playing: opts.now_playing.clone(),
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
    let thread = std::thread::Builder::new()
        .name(format!("cast-{}", device.id))
        .spawn({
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

/// How close "reached" is: HDMI-ARC receivers quantize coarsely.
const VOL_TOLERANCE: f32 = 0.02;
/// Actual moving away from target by more than this (beyond its best point)
/// means another master (TV remote, receiver knob) is fighting us — yield.
const VOL_REGRESS_EPS: f32 = 0.03;
/// Re-request cadence while ramping (each request is a transient connection).
const VOL_REQUEST_INTERVAL: Duration = Duration::from_secs(1);
/// Trailing debounce after a slider change before the first request.
const VOL_DEBOUNCE: Duration = Duration::from_millis(150);
/// Give up on a ramp that never converges (broken device).
const VOL_RAMP_TIMEOUT: Duration = Duration::from_secs(60);
/// "Reached" needs the actual to HOLD within tolerance this long — HDMI-ARC
/// TVs echo a requested volume instantly and then revert to the receiver's
/// real level; declaring victory on the echo would end the ramp early.
const VOL_STABLE_FOR: Duration = Duration::from_secs(2);
/// Consecutive regressing reports needed to conclude another master is
/// fighting us (a single stray report is just chain noise).
const VOL_REGRESS_STRIKES: u8 = 2;

/// One in-flight attempt to drive the device's actual volume to `target`.
/// Pure state machine — decisions are unit-tested without hardware.
struct Ramp {
    target: f32,
    /// Closest distance to target observed so far.
    best_dist: f32,
    /// Since when the actual has been continuously within tolerance.
    stable_since: Option<tokio::time::Instant>,
    regress_strikes: u8,
    started: tokio::time::Instant,
    next_request: tokio::time::Instant,
}

#[derive(Debug, PartialEq, Eq)]
enum RampStep {
    /// Held within tolerance long enough — disengage (external masters own
    /// it now).
    Reached,
    /// Actual keeps regressing — someone else is adjusting; yield to them.
    Cancelled,
    /// Ramp timed out without converging.
    GaveUp,
    /// Keep driving (request again when due).
    Continue,
    /// Stay engaged but don't send a request this cycle (confirming
    /// stability, or a suspicious regression report).
    Hold,
}

impl Ramp {
    fn new(target: f32, actual: f32) -> Self {
        let now = tokio::time::Instant::now();
        Ramp {
            target,
            best_dist: (actual - target).abs(),
            stable_since: None,
            regress_strikes: 0,
            started: now,
            // Trailing debounce so a dragging slider doesn't spray requests.
            next_request: now + VOL_DEBOUNCE,
        }
    }

    fn observe(&mut self, actual: f32) -> RampStep {
        let now = tokio::time::Instant::now();
        let dist = (actual - self.target).abs();

        if dist <= VOL_TOLERANCE {
            self.regress_strikes = 0;
            let since = *self.stable_since.get_or_insert(now);
            return if now.duration_since(since) >= VOL_STABLE_FOR {
                RampStep::Reached
            } else {
                RampStep::Hold // at target; confirm it sticks before letting go
            };
        }
        self.stable_since = None;

        if dist > self.best_dist + VOL_REGRESS_EPS {
            self.regress_strikes += 1;
            return if self.regress_strikes >= VOL_REGRESS_STRIKES {
                RampStep::Cancelled
            } else {
                RampStep::Hold // one stray report isn't a fight yet
            };
        }
        self.regress_strikes = 0;
        self.best_dist = self.best_dist.min(dist);
        if self.started.elapsed() > VOL_RAMP_TIMEOUT {
            return RampStep::GaveUp;
        }
        RampStep::Continue
    }
}

/// Multi-master volume controller, one per Cast device.
///
/// The user's slider (and the config at startup/reconnect) sets a DESIRED
/// volume; the device reports its ACTUAL volume. Slow chains (HDMI-ARC TV →
/// AV receiver) creep toward a request over seconds and need repeated
/// nudging, so while a ramp is active we re-request the target every
/// [`VOL_REQUEST_INTERVAL`] until the actual lands within
/// [`VOL_TOLERANCE`] — then we disengage completely, so volume changed from
/// the TV remote or receiver knob is *accepted* (it just updates our
/// sliders) instead of fought. A new slider value mid-ramp re-targets
/// immediately, and if the actual runs away from our target (someone else
/// is adjusting) we cancel and yield.
async fn volume_controller(
    registry: Arc<Registry>,
    device: Arc<Device>,
    bus: Bus,
    shutdown: CancellationToken,
) {
    let mut rx = bus.subscribe();
    let mut ramp: Option<Ramp> = None;
    let mut last_desired = device.desired_volume();
    let mut was_connected = device.state() == DeviceState::Connected;
    // Slider moved while the device was down: ramp as soon as it connects.
    let mut pending_ramp = false;
    // Pause must go quiet ASAP: the device buffer holds seconds of already-
    // delivered audio, so we mute instantly and let it drain silently
    // (timeline and sync stay intact); resume unmutes.
    let mut playback = PlaybackState::Idle;

    loop {
        // Wake on: a bus event, the next scheduled request, or shutdown.
        let deadline = ramp
            .as_ref()
            .map(|r| r.next_request)
            .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(5));
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep_until(deadline) => {}
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) if d.id == device.id => {}
                Ok(ApiEvent::NowPlayingChanged { now_playing }) => {
                    let state = now_playing.state;
                    if state != playback {
                        let mute = match (playback, state) {
                            (_, PlaybackState::Paused) => Some(true),
                            (PlaybackState::Paused, PlaybackState::Playing) => Some(false),
                            _ => None,
                        };
                        playback = state;
                        if let Some(m) = mute {
                            if device.state() == DeviceState::Connected {
                                if let Some(addr) = device.addr() {
                                    let id = device.id.clone();
                                    tokio::spawn(async move {
                                        match apply_mute_detached(addr, m).await {
                                            Ok(()) => tracing::info!(
                                                device = %id,
                                                "{}",
                                                if m { "paused: muted" } else { "resumed: unmuted" }
                                            ),
                                            Err(e) => tracing::warn!(device = %id, "mute request failed: {e}"),
                                        }
                                    });
                                }
                            }
                        }
                    }
                    continue;
                }
                Ok(_) => continue,
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            }
        }

        let connected = device.state() == DeviceState::Connected;
        let desired = device.desired_volume();

        // Detect slider/API intent changes even while disconnected — never
        // silently: the intent is remembered and applied on connect.
        if desired != last_desired {
            last_desired = desired;
            if connected {
                let from = device.volume();
                tracing::info!(device = %device.id, target = desired, from, "volume ramp started (slider)");
                ramp = Some(Ramp::new(desired, from));
            } else {
                tracing::info!(
                    device = %device.id, target = desired, state = ?device.state(),
                    "volume target changed while device not connected; will ramp on connect"
                );
                pending_ramp = true;
            }
        }
        if !connected {
            ramp = None;
            device.set_ramp_target(None);
            was_connected = false;
            continue;
        }
        // (Re)connect: assert volume if castfan is authoritative for this
        // device OR a slider intent arrived while it was down. Otherwise
        // the device is met where it is.
        if !was_connected {
            was_connected = true;
            if device.authoritative_volume || pending_ramp {
                let (target, from) = (device.desired_volume(), device.volume());
                tracing::info!(device = %device.id, target, from, "volume ramp started (connect)");
                ramp = Some(Ramp::new(target, from));
            }
            pending_ramp = false;
        }

        // Publish the active target so observe_volume can filter ARC-style
        // target echoes (see Registry::observe_volume).
        device.set_ramp_target(ramp.as_ref().map(|r| r.target));

        let Some(r) = ramp.as_mut() else {
            // Idle multi-master follow (non-authoritative only): an
            // external master settled the volume elsewhere — adopt it as
            // the new intent so nothing ever yanks it back.
            let actual = device.volume();
            if !device.authoritative_volume
                && (desired - actual).abs() > VOL_TOLERANCE
                && registry.adopt_volume(&device.id, desired, actual)
            {
                last_desired = actual;
            }
            continue;
        };
        let actual = device.volume();
        match r.observe(actual) {
            RampStep::Reached => {
                tracing::info!(device = %device.id, target = r.target, "volume target reached; disengaging");
                ramp = None;
                device.set_ramp_target(None);
            }
            RampStep::Cancelled => {
                tracing::info!(
                    device = %device.id, target = r.target, actual,
                    "volume moving away from target; yielding to external control"
                );
                // Adopt the other master's value as intent — but never
                // rewrite an authoritative config target.
                if !device.authoritative_volume
                    && registry.adopt_volume(&device.id, r.target, actual)
                {
                    last_desired = actual;
                }
                ramp = None;
                device.set_ramp_target(None);
            }
            RampStep::GaveUp => {
                tracing::warn!(device = %device.id, target = r.target, actual, "volume never converged; giving up");
                ramp = None;
                device.set_ramp_target(None);
            }
            step @ (RampStep::Continue | RampStep::Hold) => {
                let now = tokio::time::Instant::now();
                if now >= r.next_request {
                    r.next_request = now + VOL_REQUEST_INTERVAL;
                    if step == RampStep::Continue {
                        let Some(addr) = device.addr() else { continue };
                        tracing::info!(
                            device = %device.id, target = r.target, actual,
                            "volume ramp: requesting"
                        );
                        // NOTE: the response echoes the ACCEPTED value, not
                        // the audible truth (ARC chains lag) — log it, but
                        // only receiver status reports feed the loop.
                        match apply_volume_detached(addr, r.target).await {
                            Ok(level) => {
                                tracing::debug!(device = %device.id, ?level, "volume request acknowledged")
                            }
                            Err(e) => {
                                tracing::warn!(device = %device.id, "volume request failed: {e}")
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Measure the device's true audible lag: the receiver's reported media
/// position (`currentTime`, seconds into OUR wav timeline) maps to a ring
/// frame via the stream epoch; the head minus that frame is the lag. Runs
/// over transient connections every 15 s while connected — the persistent
/// session thread can't poll (it blocks in receive()).
async fn latency_poller(
    registry: Arc<Registry>,
    device: Arc<Device>,
    ring: Arc<crate::ring::RingBuffer>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_secs(15)) => {}
        }
        if device.state() != DeviceState::Connected {
            continue;
        }
        let (Some(addr), Some(epoch)) = (device.addr(), device.stream_epoch()) else {
            continue;
        };
        let current_time = {
            let (tx, rx) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || {
                let _ = tx.send(fetch_media_position(addr));
            });
            match tokio::time::timeout(Duration::from_secs(10), rx).await {
                Ok(Ok(Ok(Some(t)))) => t,
                Ok(Ok(Ok(None))) => continue,
                Ok(Ok(Err(e))) => {
                    tracing::debug!(device = %device.id, "latency probe failed: {e}");
                    continue;
                }
                _ => continue,
            }
        };
        let audible_frame = epoch + (current_time as f64 * crate::ring::SAMPLE_RATE as f64) as i64;
        let lag_ms =
            (ring.write_frame() as i64 - audible_frame) * 1000 / crate::ring::SAMPLE_RATE as i64;
        if (0..120_000).contains(&lag_ms) {
            registry.set_measured_latency(&device.id, lag_ms);
            tracing::debug!(device = %device.id, lag_ms, "measured audible latency");
        }
    }
}

/// Blocking: fetch the Default Media Receiver's current media time via a
/// transient connection. `None` when no media session is active.
fn fetch_media_position(addr: SocketAddr) -> Result<Option<f32>, rust_cast::errors::Error> {
    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    let status = device.receiver.get_status()?;
    let Some(app) = status.applications.iter().find(|a| a.app_id == "CC1AD845") else {
        return Ok(None);
    };
    device.connection.connect(app.transport_id.as_str())?;
    let media = device.media.get_status(app.transport_id.as_str(), None)?;
    Ok(media.entries.first().and_then(|e| e.current_time))
}

/// Apply on a detached thread with a deadline — a dead device must neither
/// block the controller nor leave blocking work for runtime shutdown to
/// await. Returns the volume level the device reports back, our freshest
/// feedback signal.
async fn apply_volume_detached(addr: SocketAddr, v: f32) -> Result<Option<f32>, String> {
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

fn apply_volume(addr: SocketAddr, v: f32) -> Result<Option<f32>, rust_cast::errors::Error> {
    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    let reported = device.receiver.set_volume(v)?;
    Ok(reported.level)
}

/// Instant mute/unmute over a transient connection (pause must not wait for
/// the ~5 s session-thread wakeup). Mute is orthogonal to the volume level,
/// so ramps are unaffected.
async fn apply_mute_detached(addr: SocketAddr, muted: bool) -> Result<(), String> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = tx.send(apply_mute(addr, muted).map_err(|e| e.to_string()));
    });
    match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err("mute thread died".into()),
        Err(_) => Err("timed out".into()),
    }
}

fn apply_mute(addr: SocketAddr, muted: bool) -> Result<(), rust_cast::errors::Error> {
    let device = CastDevice::connect_without_host_verification(addr.ip().to_string(), addr.port())?;
    device.connection.connect("receiver-0")?;
    device.receiver.set_volume(muted)?;
    Ok(())
}

/// The URL a specific Cast device fetches its stream from (nonce appended
/// per LOAD by the session).
fn stream_url_base(
    advertise_host: Option<&str>,
    device_addr: SocketAddr,
    http_port: u16,
    device_id: &str,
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
    format!("http://{host}:{http_port}/stream/{device_id}")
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
            stream_url_base(Some("myhost.lan"), addr, 8977, "kitchen-speaker"),
            "http://myhost.lan:8977/stream/kitchen-speaker"
        );
        let auto = stream_url_base(None, "127.0.0.1:8009".parse().unwrap(), 8977, "x");
        assert_eq!(auto, "http://127.0.0.1:8977/stream/x");
    }

    #[test]
    fn local_ip_for_loopback_is_loopback() {
        let ip = local_ip_for("127.0.0.1:9".parse().unwrap()).unwrap();
        assert!(ip.is_loopback());
    }

    #[tokio::test(start_paused = true)]
    async fn ramp_converges_then_needs_stability_to_disengage() {
        // Slow ARC chain creeping down toward 0.03 from 0.58.
        let mut r = Ramp::new(0.03, 0.58);
        for actual in [0.58, 0.4, 0.2, 0.1, 0.06] {
            assert_eq!(r.observe(actual), RampStep::Continue);
        }
        // Within tolerance — but must HOLD there before we let go.
        assert_eq!(r.observe(0.04), RampStep::Hold);
        tokio::time::advance(VOL_STABLE_FOR + Duration::from_millis(100)).await;
        assert_eq!(r.observe(0.04), RampStep::Reached);
    }

    #[tokio::test(start_paused = true)]
    async fn ramp_echo_then_revert_does_not_end_it() {
        // ARC TVs echo the requested value instantly, then revert to the
        // receiver's real level. The echo must not count as done.
        let mut r = Ramp::new(0.2, 0.58);
        assert_eq!(r.observe(0.2), RampStep::Hold); // echo (in tolerance)
        assert_eq!(r.observe(0.55), RampStep::Continue); // reverted → keep driving
    }

    #[tokio::test(start_paused = true)]
    async fn ramp_yields_after_confirmed_external_pushback() {
        // We drive down toward 0.1; someone grabs the TV remote and turns up.
        let mut r = Ramp::new(0.1, 0.5);
        assert_eq!(r.observe(0.4), RampStep::Continue);
        assert_eq!(r.observe(0.3), RampStep::Continue);
        // One regressing report is only suspicion…
        assert_eq!(r.observe(0.35), RampStep::Hold);
        // …two in a row is a fight: yield.
        assert_eq!(r.observe(0.4), RampStep::Cancelled);
    }

    #[tokio::test(start_paused = true)]
    async fn ramp_tolerates_isolated_noise() {
        let mut r = Ramp::new(0.1, 0.5);
        assert_eq!(r.observe(0.3), RampStep::Continue);
        assert_eq!(r.observe(0.35), RampStep::Hold); // stray report
        assert_eq!(r.observe(0.2), RampStep::Continue); // strikes reset
    }

    #[tokio::test(start_paused = true)]
    async fn ramp_gives_up_eventually() {
        let mut r = Ramp::new(0.1, 0.5);
        assert_eq!(r.observe(0.5), RampStep::Continue);
        tokio::time::advance(VOL_RAMP_TIMEOUT + Duration::from_secs(1)).await;
        assert_eq!(r.observe(0.5), RampStep::GaveUp);
    }
}
