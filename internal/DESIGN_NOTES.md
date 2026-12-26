# castfan — implementation design notes

Decisions made during initial implementation (July 2026), based on reading the
actual dependency sources (librespot 0.8.0, rust_cast 0.21.0, mdns-sd 0.20.1,
axum 0.8.9, relm4 0.11.0). Complements `PLAN_MASTER.md`.

## Locked-in decisions

1. **librespot features**: every librespot crate gets `default-features =
   false, features = ["native-tls"]` (exactly one TLS feature is mandatory);
   discovery adds `with-libmdns`. No audio-backend features — we implement our
   own `Sink`. librespot delivers `AudioPacket::Samples(Vec<f64>)` (interleaved
   stereo 44.1 kHz); convert with `Converter::f64_to_s16`.
2. **Spotify volume never touches PCM**: `Player::new` gets
   `Box::new(NoOpVolume)`; `Spirc::new` gets a `SoftMixer` so the Connect
   protocol still has a volume state to talk to. `ConnectConfig.disable_volume
   = true` hides the volume control in the Spotify UI (per-device volume is
   castfan's job, not Spotify's).
3. **rust_cast is fully blocking and `CastDevice` is `!Send`** (Rc/RefCell
   internally). One dedicated OS thread per device owns the connection and
   runs both the `receive()` loop and command execution (drain a `std::mpsc`
   with `try_recv()` after every `receive()`). Never call channel methods
   from two threads — command helpers read the socket internally and a
   concurrent `receive()` steals their responses.
4. **Volume latency workaround**: the session thread wakes only on inbound
   traffic (device PINGs every ~5 s ⇒ worst-case ~5 s command latency, no
   socket timeout API). Volume must feel live, so volume changes go over a
   *transient* connection (fresh `CastDevice::connect_without_host_verification`
   → `connection.connect("receiver-0")` → `receiver.set_volume` → drop),
   serialized per device with latest-value-wins coalescing. LOAD/stop stay on
   the persistent session thread.
5. **`connect_without_host_verification` always** — real Cast devices use
   self-signed certs; the verifying `connect()` cannot work.
6. **Live display metadata is per-device opt-in** (`metadata = true`): the
   Default Media Receiver only takes metadata via LOAD, so track changes
   re-LOAD the stream — ~1 s dropout and ~1 s sync wobble on that device
   per track (fine for TVs, wrong for speakers; a custom receiver app is
   the eventual proper fix). The re-LOAD is scheduled `base+trim` after the
   TrackChanged event so the new display lands when the new track becomes
   audible; rapid skips coalesce (10 s min interval); sessions track their
   current media_session_id so the receiver reporting the replaced media as
   Interrupted is not mistaken for a hijack.
   **Pause enacts ASAP via mute**: the device buffer holds `base+trim`
   seconds of already-delivered audio, so on Paused every connected cast
   device is muted over a transient connection (mute is orthogonal to
   volume level → no ramp interference) and the local callback gates to
   zeros; buffers drain silently, timelines stay intact, Playing unmutes.
   Consequence: the segment between audible position and decode position
   (≈ the delay) plays out muted and is skipped from the listener's view on
   resume — the inherent price of instant pause in a delayed pipeline.
7. **Hijack politeness**: unsolicited RECEIVER_STATUS without our
   `session_id`, or `ConnectionResponse::Close`, means another sender took
   over → state `Hijacked`, stand down (no reconnect) until re-enabled.
8. **Graceful shutdown**: infinite WAV/SSE bodies would deadlock axum's
   `with_graceful_shutdown`. All infinite streams are wrapped in
   `take_until(shutdown.cancelled_owned())`; a root `CancellationToken`
   fans out to the ring clock, spotify source, cast supervisors and HTTP.
9. **Delay semantics** (`stream/mod.rs`): on connect the reader blasts the
   full `base+device` backlog (primes the device buffer), then paces at 1×
   behind the write head. Delay *changes* are relative jumps of the read
   position (back = replay = later; forward = skip = earlier). Absolute
   re-anchor only on connect and `TooOld`.
10. **Runtime state**: API mutations persist volume/delay/enabled to
    `castfan.state.toml` next to the config (config file itself is never
    rewritten). Overrides win over config values at startup.
11. **Transitive-dep pin**: `vergen` is pinned to 9.0.6 in `Cargo.lock`
    (librespot-core's build script breaks with vergen 9.1 + vergen-gitcl
    1.0.8). Don't `cargo update` it blindly.
12. **rustls provider**: rust_cast uses rustls 0.23 with the aws-lc-rs
    provider. If the daemon's dep graph ever gains a second rustls provider
    (e.g. `ring`), call
    `rustls::crypto::aws_lc_rs::default_provider().install_default()` once at
    startup. Not needed while librespot uses native-tls.
13. **Local output devices** (`type = "local"`, `local.rs`): another ring
    consumer, clocked by the sound card via cpal 0.18 (ALSA host →
    pipewire-alsa "default" PCM, which resamples 44.1 kHz → sink rate).
    Same anchor/relative-jump cursor semantics as the WAV streams, plus a
    250 ms drift re-anchor (sound-card clocks drift seconds/day against the
    ring clock; also covers suspend). Volume is a software `v²` taper
    applied in the callback. cpal 0.18 gotchas: unified `Error`/`ErrorKind`
    (Xrun = recoverable, DeviceNotAvailable = rebuild), streams need an
    explicit `play()`, `Stream` is Send+Sync.
14. **Zeroconf backends**: both `with-avahi` and `with-libmdns` are
    compiled; librespot picks the first compiled backend with no runtime
    fallback, so `source/spotify.rs` falls back to libmdns explicitly when
    the default (avahi) fails to launch.
15. **Auto-discovery + DLNA** (July 11): the registry is dynamic —
    mDNS (Cast) and SSDP (DLNA MediaRenderer, 10 s cadence) add unknown
    devices as disabled, non-authoritative entries; cast::run/dlna::run
    watch the bus and spawn supervisors live; enabling persists via the
    state file so rediscovered devices auto-connect. Spotify Connect
    itself cannot fan out (one active device per account) — DLNA is how
    non-Cast receivers (Yamaha MusicCast etc.) join, pulling the same WAV
    stream. DLNA specifics (verified against RX-V6A hardware + field
    research): control URLs resolved against LOCATION host:port (never
    URLBase — Yamaha advertises a wrong port there), stream URLs use a
    plain `.wav` path with NO query string (Yamaha TrackURI bug — the api
    handler strips the suffix), DLNA responses use identity framing with
    Content-Length u32::MAX-1 + HEAD/Range-probe handling (chunked stays
    for Cast), GENA eventing is broken on Yamaha so sessions poll
    GetTransportInfo every 2 s (also mirroring GetVolume), volume range
    read from the RenderingControl SCPD, DLNA volume is synchronous (no
    ramp needed), pause-mute via SetMute. Yamaha auto-powers-on and
    switches input when we stream to it ("Network Standby: Auto" + "DMC
    Control: Enable" required, both defaults).
16. **Latency model** (July 11): audible latency per device =
    priming + inherent device buffering C_d (measured on this LAN: local
    ≈0, Cast ≈5 s, Yamaha DLNA ≈10 s — additive startup buffering).
    `latency_ms` (config; kind-based defaults for discovered devices)
    declares C_d and is subtracted from priming so the two never stack:
    with it set correctly, audible = base + trim for EVERY device, trims
    sit at 0, and base_delay is the single end-to-end knob whose floor is
    max(C_d) over enabled devices. Measurement closes the loop: stream
    readers record an epoch frame (anchor, adjusted across delay jumps and
    TooOld re-anchors), and device position reports (Cast `currentTime`
    via transient media GetStatus every 15 s; DLNA `RelTime` via
    GetPositionInfo every ~10 s, string-parsed because Yamaha emits
    unescaped `&` in TrackURI) map into ring frames:
    lag = head − (epoch + position×rate). Published as
    `measured_latency_ms` (≥250 ms hysteresis) and shown in the UIs as
    "Ns behind live". C_d floors are device firmware; escape routes:
    custom Cast receiver app (C ~5→1-2 s), AirPlay/RAOP via a
    sink-pinned local device for the Yamaha (~2 s vs 10 s DLNA).
17. **Multi-master volume** (`cast/mod.rs::volume_controller`): volume is
    split into DESIRED (user/config intent, persisted, `desired_volume` in
    the API) and ACTUAL (device-reported, the `volume` UIs display). Slow
    chains (HDMI-ARC TV → AV receiver, e.g. the Family Room Philips →
    RX-V6A) creep toward a request over seconds and *report intermediate
    values* — accepting those as intent was the original "config volume
    doesn't work" bug. The controller ramps: re-request the target every
    1 s until actual is within 0.02, then disengage entirely; a slider
    change mid-ramp re-targets immediately. "Reached" requires the actual
    to HOLD within tolerance for 2 s (ARC TVs echo a requested value
    instantly and then revert to the receiver's real level — the echo must
    not end the ramp), and our own request's acknowledged level is never
    fed into the loop (only receiver status reports are). Cancel requires
    2 consecutive regressing reports (>0.03 past best) — one is chain
    noise, two is a human on the remote. AUTHORITY is per-device: a
    `volume` key in the config makes castfan authoritative (assert at
    startup/reconnect, intent never rewritten); without it the device is
    met where it is, ramps happen only on slider input, and external
    values are adopted as intent (CAS so a racing slider wins). 60 s ramp
    timeout; ramp lifecycle logs at INFO. Local devices skip all this
    (volume applies instantly in the audio callback).

## Module contracts

Existing, tested modules (do not change their public API without updating
callers/tests): `ring.rs` (`RingBuffer`, `SourceQueue::send(Vec<i16>) -> bool`
blocking-on-backpressure, `source_channel`, `RingClock::run(CancellationToken)`),
`registry.rs` (`Registry`, `Device` getters + `bump_nonce()`, mutators publish
`ApiEvent::DeviceChanged` on the bus), `events.rs` (`Bus =
broadcast::Sender<ApiEvent>`), `stream/` (wav framing + `wav_stream`),
`api.rs` (`AppState`, `router`), `config.rs` (`Config`, `RuntimeState`),
`castfan-types` (all API payloads).

### `source/soloist.rs`

Added 2026-12-25 because Spotify refuses librespot audio keys on many
accounts. Soloist (child process) → per-process null sink
`castfan_capture_<pid>` → `parec` on its monitor → `SourceQueue`. Track
info comes from Soloist's loopback WebSocket: `playback_state` is a full
snapshot on every change; `buffering` deliberately leaves the state alone
so devices don't mute/unmute between tracks. 200 ms of silence is queued
first because a real-time source has no backlog to absorb jitter. Sinks
left by a killed daemon are swept on the next start (owner pid gone).

### `source/spotify.rs`

```rust
pub async fn run(
    cfg: crate::config::SpotifyConfig,
    cache_dir: std::path::PathBuf,
    queue: crate::ring::SourceQueue,
    bus: crate::events::Bus,
    now_playing: std::sync::Arc<parking_lot::Mutex<castfan_types::NowPlaying>>,
    shutdown: tokio_util::sync::CancellationToken,
) -> anyhow::Result<()>
```

Runs until shutdown. Owns discovery (zeroconf), session/Spirc lifecycle
(cached credentials first, then discovery stream; retry with backoff on
errors — the daemon must survive Spotify hiccups). The `Sink` converts
`f64→i16` and pushes into `queue` (blocking send from the player thread is
the intended pacing). Player events update `now_playing` and publish
`ApiEvent::NowPlayingChanged` (only on actual change). `PlayerEvent` state
mapping: Playing→Playing, Paused→Paused, Stopped/SessionDisconnected→Idle;
`TrackChanged` carries title/artists/album/cover URL via
`audio_item.unique_fields`.

### `cast/mod.rs` + `cast/session.rs`

```rust
pub struct CastOptions {
    pub advertise_host: Option<String>, // config override for stream URLs
    pub http_port: u16,                 // actual bound port
    pub stream_title: String,           // e.g. "Whole Home" for displays
}

pub async fn run(
    registry: std::sync::Arc<crate::registry::Registry>,
    bus: crate::events::Bus,
    opts: CastOptions,
    shutdown: tokio_util::sync::CancellationToken,
)
```

Internals:
- **Discovery task**: `mdns-sd` browse `_googlecast._tcp.local.`; match the
  `fn` TXT property against configured device names; `registry.set_addr`.
- **Per-device supervisor** (tokio task): waits for enabled+address, spawns
  the session thread, restarts with 1→2→4…30 s backoff on failure. Hijack →
  `DeviceState::Hijacked` and stand down until `enabled` is toggled on again
  (watch the bus). Disabled → tell the thread to quit (stop app), state
  `Disabled`.
- **Session thread** (std thread, owns `CastDevice`): connect → launch
  Default Media Receiver → `connection.connect(transport_id)` → LOAD
  `http://{host}:{port}/stream/{id}?nonce={n}` (bump nonce each LOAD) as
  `StreamType::Live`, `audio/wav`, generic MusicTrack metadata
  (`stream_title`). Then receive loop: answer PINGs, watch for hijack/idle,
  apply initial volume, drain command mpsc after each receive.
- **Volume applier**: per-device tokio task; watches bus `DeviceChanged`
  volume diffs (epsilon 0.005 vs last applied), coalesces, applies via
  transient connection in `spawn_blocking`. Also observes device-side volume
  from RECEIVER_STATUS on the session thread → `registry.observe_volume`.
- Stream host: `advertise_host` if set, else per-device autodetect: bind a
  UDP socket, `connect` to the device addr, read `local_addr().ip()`.
