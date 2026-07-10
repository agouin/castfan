# castfan — Spotify Connect → Multi-Cast Fan-Out (Rust)

A Linux daemon that appears as a Spotify Connect device, captures the PCM stream, and fans it out to multiple Google Cast devices on the LAN with **per-device volume and time delay** — plus a native **GTK4 desktop GUI** for control.

---

## 1. Goals & Non-Goals

**Goals (v1)**
- Show up in the Spotify device picker as a single selectable device (Premium required — librespot constraint).
- Stream simultaneously to N Cast devices (Chromecast, Cast-enabled speakers/TVs).
- Per-device: volume control (native Cast API) and adjustable delay (0–30 s range, 10 ms granularity), changeable live.
- Survive pauses, track gaps, device drops, and librespot hiccups without killing Cast sessions.
- Config file for persisted device list/defaults + REST API + minimal web UI.
- **Native GTK4 (libadwaita) desktop GUI** — device list with volume/delay sliders, now-playing, daemon status. Ships as a separate binary that talks to the daemon over the REST API.
- Daemon stays a headless, systemd-friendly binary; GUI is optional.

**Non-Goals (v1)**
- Sample-accurate sync (Cast device buffers make this impossible per-device; manual delay knobs are the design).
- AirPlay / local ALSA / PipeWire outputs (leave seams for later).
- Transcoding ladder / adaptive bitrate. LAN only, one codec.
- Multi-source mixing. One Spotify session in, N streams out.

---

## 2. Architecture

```
                   ┌──────────────────────────── castfan daemon ────────────────────────────┐
Spotify app        │                                                                        │
   │ Spotify       │  librespot (embedded lib)                                              │
   ▼ Connect       │   └─ custom Sink impl ──▶ RingBuffer (timestamped PCM, ~60 s)          │
[appears as        │        + PlayerEvents ──▶ EventBus (play/pause/track metadata)         │
 "Whole Home"]     │                                                                        │
                   │  StreamServer (axum)                                                   │
                   │   ├─ GET /stream/{device_id}  → WAV/FLAC from ring @ (now − delay_d)   │
                   │   ├─ REST: /api/devices, /api/devices/{id}/volume|delay|enabled        │
                   │   └─ GET /  → static web UI (sliders)                                  │
                   │                                                                        │
                   │  CastController                                                        │
                   │   ├─ mDNS discovery (_googlecast._tcp)                                 │
                   │   ├─ per-device session task: LOAD(url), SET_VOLUME, metadata, ping    │
                   │   └─ reconnect w/ backoff on drop                                      │
                   └────────────────────────────────────────────────────────────────────────┘
                                   ▲                        ▲
                                   │ REST (+ SSE /api/events)
                        ┌──────────┴──────────┐   ┌─────────┴─────────┐
                        │  castfan-gtk (GTK4/ │   │  Web UI (any      │
                        │  libadwaita desktop │   │  browser on LAN)  │
                        │  app, own binary)   │   └───────────────────┘
                        └─────────────────────┘
```

**Daemon/GUI split:** the GTK app is a *client* of the daemon's REST API, not a host of the audio pipeline. This keeps the daemon headless under systemd, lets the GUI crash/close/restart freely without touching playback, and means the web UI, GTK app, and `curl` are all the same API surface. The GUI can also spawn/adopt a local daemon for a "just run the app" experience (see §5.9).

**Key insight recap:** Cast is pull-based. We never push audio at devices; we serve one HTTP audio endpoint per device and command the device to fetch it. Per-device delay = each endpoint reads the shared ring buffer at its own offset. Per-device volume = native Cast receiver volume (no DSP).

---

## 3. Crate & Dependency Choices

| Concern | Crate | Notes |
|---|---|---|
| Spotify Connect | `librespot` (use `librespot-core`, `librespot-playback`, `librespot-connect`, `librespot-discovery` sub-crates) | Embed as a library — no subprocess, no pipe. Implement the `Sink` trait to receive PCM directly. Pin a released version; the API moves between releases. Check current auth story at build time: OAuth/zeroconf discovery is the modern path (username/password auth was killed by Spotify). |
| Async runtime | `tokio` | librespot already requires it. |
| HTTP server | `axum` | Streams + REST + static UI in one server. |
| Cast protocol | `rust_cast` | Covers connect, heartbeat, media LOAD, volume. Maintenance is spotty — **budget for vendoring/forking or hand-rolling the protobuf channel** (it's CASTV2: protobuf over TLS on port 8009; `prost` + `tokio-rustls` if DIY). Decide in Phase 0 spike. |
| mDNS discovery | `mdns-sd` | Discover `_googlecast._tcp.local`. (librespot-discovery handles the *Spotify* side separately.) |
| Config | `serde` + `toml` | |
| FLAC encode (optional) | `flacenc` or shell out to `flac` | Only if WAV bandwidth is an issue; start WAV. |
| Logging | `tracing` + `tracing-subscriber` | |
| Errors | `thiserror` / `anyhow` | |
| GUI toolkit | `gtk4` + `libadwaita` (gtk4-rs / libadwaita-rs bindings) | Native GNOME-style app. Consider `relm4` on top for Elm-style state management — recommended, it maps cleanly onto "state comes from the API, messages mutate it". Build deps: system `gtk4`/`libadwaita` dev packages. |
| GUI HTTP client | `reqwest` | Talks to the daemon REST API; SSE via `reqwest` streaming or `eventsource-client`. |
| GUI async bridge | `tokio` runtime in a background thread + `glib::MainContext::spawn_local` / channels | GTK has its own main loop; never block it — marshal API results onto the GLib loop. |

**Rust version:** stable, edition 2021+.

---

## 4. Module Layout

Cargo **workspace** with three crates — daemon, GUI, and a shared types crate so API request/response structs are defined once:

```
castfan/
├── Cargo.toml                 # [workspace] members = ["castfan-daemon", "castfan-gtk", "castfan-types"]
├── config.example.toml
├── castfan-types/             # shared serde types: DeviceInfo, NowPlaying, API payloads, SSE events
│   └── src/lib.rs
├── castfan-daemon/
│   └── src/
│       ├── main.rs            # CLI args, config load, spawn subsystems, shutdown
│       ├── config.rs          # serde types, load/save (persist runtime delay/volume changes)
│       ├── ring.rs            # timestamped PCM ring buffer
│       ├── source/
│       │   ├── mod.rs         # AudioSource trait (future: airplay, pipewire)
│       │   └── spotify.rs     # librespot session, Sink impl, event mapping
│       ├── stream/
│       │   ├── mod.rs         # per-device reader: offset math, silence fill, WAV framing
│       │   └── wav.rs         # infinite-WAV header + chunked body
│       ├── cast/
│       │   ├── mod.rs         # discovery, device registry
│       │   └── session.rs     # per-device task: connect, LOAD, volume, heartbeat, backoff
│       ├── api.rs             # axum REST routes + SSE /api/events
│       ├── ui/                # static index.html + tiny JS (embedded via include_dir!)
│       └── events.rs          # broadcast bus: PlayerEvent, DeviceEvent
└── castfan-gtk/
    └── src/
        ├── main.rs            # adw::Application setup, daemon discovery/spawn
        ├── client.rs          # reqwest wrapper over REST + SSE (returns castfan-types)
        ├── app.rs             # relm4 root component: state, message loop
        ├── widgets/
        │   ├── device_row.rs  # AdwActionRow: name, connect state, volume + delay sliders, enable switch
        │   ├── now_playing.rs # cover art, title/artist, source state
        │   └── header.rs      # daemon status indicator, base-delay control
        └── resources/         # icon, .desktop file, gresource bundle
```

---

## 5. Core Design Details

### 5.1 Ring buffer (`ring.rs`)
- Fixed capacity: `60 s × 44100 Hz × 2 ch × 2 bytes ≈ 21 MB`. Preallocated `Vec<i16>` (or bytes).
- **Write clock is wall-independent and never stops.** A dedicated task advances the write head at exactly 44100 frames/s using a `tokio::time::Interval` (e.g., 10 ms ticks = 441 frames). Each tick: drain available PCM from the librespot sink channel; if short, **fill with silence**. This single decision solves pause handling, track gaps, and underruns — Cast sessions never starve and never time out.
- Track `write_frame: u64` (monotonic frame counter since start). Readers compute their position as `write_frame − delay_frames − base_delay_frames`.
- Reader API: `read_at(frame: u64, buf: &mut [i16]) -> ReadResult` where result signals `Ok`, `TooOld` (fell out of buffer → snap forward), or `NotYetWritten` (reader ahead → wait/silence).
- Sync primitive: `parking_lot::RwLock` around the buffer or a seqlock-style scheme; at 1.4 Mbps × N readers contention is negligible — don't over-engineer.

### 5.2 Base delay
- All devices share a configurable `base_delay` (default **3000 ms**) so per-device trim can go *negative* relative to the group (device delay range effectively ±3 s). Document this in the UI ("earlier ⟵ 0 ⟶ later").

### 5.3 Delay changes at runtime
- Changing delay = jump the reader's frame offset. v1: hard jump (audible click/skip, acceptable). v1.1 nicety: 50 ms linear crossfade between old and new read positions.

### 5.4 Infinite WAV stream (`stream/wav.rs`)
- Serve `audio/wav`, chunked transfer, RIFF header with size fields set to `0xFFFFFFFF` (standard trick for unbounded WAV; Cast Default Media Receiver accepts it).
- Pace output to real time (readers are clocked by the ring's write head — read only what exists).
- One URL per device: `/stream/{device_id}?nonce=...` — bump the nonce on re-LOAD to defeat receiver caching.

### 5.5 Cast session task (`cast/session.rs`)
Per enabled device, one tokio task owning the TLS connection:
1. Connect to `<ip>:8009`, open channels (connection, heartbeat, receiver).
2. Launch Default Media Receiver (`CC1AD845`), LOAD `http://<daemon_ip>:<port>/stream/{id}` as LIVE stream type.
3. Respond to PINGs; on missed PONGs or socket error → tear down, backoff (1 s, 2 s, 4 s… cap 30 s), rediscover IP if needed, re-LOAD.
4. Handle `SET_VOLUME` commands from the API (receiver volume, 0.0–1.0).
5. Push metadata updates (title/artist/album art URL from librespot events) via media channel so TVs/displays show track info.
6. If the receiver goes IDLE unexpectedly (someone cast something else) → mark device "hijacked", stop reconnecting until re-enabled (politeness rule).

### 5.6 Spotify source (`source/spotify.rs`)
- `librespot-discovery` zeroconf so the device appears in Spotify's picker without stored credentials; cache reusable credentials after first connect.
- Implement `Sink`: `write()` pushes PCM into an `mpsc` channel consumed by the ring's clock task (bounded channel ≈ 1 s; librespot blocks on backpressure — fine, it paces itself).
- Map `PlayerEvent`s (Playing, Paused, TrackChanged w/ metadata) onto the event bus. **Policy on pause: keep casting silence** (sessions stay warm, resume is instant). Make "stop casts after N min of silence" a config option later.
- Fixed output format 44.1 kHz S16LE stereo; disable librespot normalisation initially.

### 5.7 REST API (`api.rs`)
```
GET  /api/devices                     → [{id, name, ip, enabled, connected, volume, delay_ms, state}]
POST /api/devices/{id}/volume  {v: 0.0–1.0}
POST /api/devices/{id}/delay   {ms: -3000..27000}   # relative to base delay
POST /api/devices/{id}/enabled {on: bool}
GET  /api/now-playing                 → {title, artist, album, art_url, state}
GET  /api/events                      → SSE stream: DeviceChanged, NowPlayingChanged, DaemonState
GET  /api/health
```
Web UI: one static page, fetch + sliders, 1 s polling (skip websockets in v1). The GTK app subscribes to `/api/events` (SSE) instead of polling so track changes and device drops appear instantly; SSE is trivial to serve from axum off the existing event bus and the web UI can adopt it later. All payload structs live in `castfan-types` so daemon and GUI can't drift.

### 5.8 Config (`config.example.toml`)
```toml
[daemon]
bind = "0.0.0.0:8977"
base_delay_ms = 3000
buffer_seconds = 60

[spotify]
device_name = "Whole Home"
bitrate = 320

[[devices]]
name = "Kitchen speaker"     # matched against mDNS friendly name
enabled = true
volume = 0.6
delay_ms = 0
```
Runtime slider changes write back to a state file (keep user config pristine).

### 5.9 GTK4 GUI (`castfan-gtk`)

**Stack:** `gtk4` + `libadwaita` bindings, with `relm4` for component/state architecture. Relm4's message-passing model fits perfectly: SSE events and slider input both become messages; the view is a pure function of state.

**Threading model (the one GTK gotcha that matters):** GTK widgets are not thread-safe and must only be touched from the GLib main thread. Run a tokio runtime on a background thread for all `reqwest`/SSE work; forward results to the UI via an async channel drained with `glib::MainContext::spawn_local` (relm4 wraps this pattern as `Worker`/commands). Never `.block_on()` in a signal handler.

**Main window layout (single window, libadwaita styling):**
- **Header bar:** daemon connection indicator (green dot / "reconnecting…"), base-delay spinbutton, hamburger menu (daemon address, about).
- **Now-playing card:** cover art (fetched from `art_url`, cached), title/artist/album, source state (Playing / Paused / Idle). No transport buttons in v1 — playback is controlled from Spotify itself.
- **Device list:** `AdwPreferencesGroup` of rows, one per device:
  - `AdwActionRow`: friendly name + connection state subtitle ("Connected" / "Reconnecting" / "Hijacked").
  - Enable `GtkSwitch`.
  - Volume `GtkScale` (0–100 %).
  - Delay `GtkSpinButton` ± `GtkScale` (−3000…+27000 ms, 10 ms steps), labeled "earlier ⟵ 0 ⟶ later".
- **Toast overlay** (`AdwToastOverlay`) for transient errors ("Kitchen speaker dropped — reconnecting").

**Input debouncing:** sliders emit continuously while dragging. Debounce API POSTs to ~15/s max (or send on `value-changed` with a 66 ms throttle) — the daemon applies volume/delay idempotently so lossy intermediate updates are fine. Apply the *last* value on drag release unconditionally.

**Echo suppression:** when an SSE `DeviceChanged` arrives that matches a value the GUI just set, don't fight the slider (track a short-lived "pending local edit" per control to avoid feedback jitter).

**Daemon discovery/spawn:** on launch, try the configured daemon address (default `127.0.0.1:8977`). If unreachable, offer two buttons: "Start local daemon" (spawn `castfan-daemon` as a child or via `systemctl --user start castfan`) or "Connect to remote…" (address entry). Remember the choice.

**Packaging niceties (later):** `.desktop` file + icon via gresource; optional Flatpak manifest (note: a flatpaked GUI is easy, but the *daemon* wants network + systemd, so package daemon as a plain binary/deb and flatpak only the GUI if at all).

---

## 6. Phases & Tasks

### Phase 0 — Spikes (de-risk before real code) ~1 day
- [ ] **Spike A:** minimal binary embedding librespot: zeroconf discovery, custom Sink dumping PCM to a file. Confirms current librespot API + auth flow. *Exit: play a song from phone, get a valid PCM file.*
- [ ] **Spike B:** `rust_cast` hello-world: discover a device via `mdns-sd`, LOAD a public MP3 URL, set volume. *Exit: audio plays; decide keep/fork/DIY on rust_cast.*
- [ ] **Spike C:** axum endpoint serving an infinite WAV of a 440 Hz sine; cast it. *Exit: tone plays continuously ≥10 min, survives brief network blips.*
- [ ] **Spike D (GUI):** hello-world `libadwaita` app with relm4: window, one slider, background tokio task POSTing slider values to a dummy endpoint via the GLib-channel pattern. *Exit: confirms toolchain (system gtk4/libadwaita dev packages installed), threading model, and relm4 ergonomics before committing to it.*

### Phase 1 — Skeleton + single device end-to-end ~2–3 days
- [ ] Project scaffold, config loading, tracing, graceful shutdown (ctrl-c → stop casts, close session).
- [ ] `ring.rs` with clocked writer + silence fill; unit tests (wraparound, TooOld/NotYet, silence injection).
- [ ] Spotify source feeding ring.
- [ ] One hardcoded device: stream endpoint + cast session task.
- *Exit: pick "Whole Home" in Spotify, music on one Chromecast, pause/resume works, track gaps silent not fatal.*

### Phase 2 — Fan-out + delay ~2–3 days
- [ ] Device registry from config + mDNS matching; N session tasks.
- [ ] Per-device reader offsets + base delay; delay hot-change (hard jump).
- [ ] Per-device volume passthrough.
- *Exit: 2–3 devices playing; adjusting one device's delay by ±500 ms via curl audibly shifts it.*

### Phase 3 — API + web UI ~2 days
- [ ] Extract shared payload types into `castfan-types`.
- [ ] REST routes + SSE `/api/events`, state persistence, static web UI with sliders + enable toggles + now-playing.
- *Exit: full control from phone browser while walking between rooms.*

### Phase 4 — GTK4 GUI ~3–4 days
- [ ] Scaffold `castfan-gtk` (relm4 app skeleton, tokio worker thread, `client.rs` over `castfan-types`).
- [ ] Device list rows: enable switch, volume slider, delay control, wired to REST with debouncing.
- [ ] SSE subscription → live state updates (connection status, now-playing card with cover art).
- [ ] Echo suppression on controls; toast errors; daemon-unreachable screen with reconnect/spawn options.
- [ ] `.desktop` file + icon; `cargo build --workspace` produces both binaries.
- *Exit: full session — launch app, see devices, drag sliders while music plays, kill the daemon and watch the GUI degrade gracefully and reconnect.*

### Phase 5 — Robustness ~2–3 days
- [ ] Reconnect/backoff paths: yank device power, kill Wi-Fi, verify recovery.
- [ ] Hijack detection (IDLE receiver → stand down).
- [ ] Metadata on device displays.
- [ ] Long-run soak: 8 h playback, watch for drift between ring clock and librespot delivery rate (if librespot's effective rate ≠ exactly 44100 Hz vs. our interval clock, buffer occupancy will creep — log occupancy; if it drifts, slave the write clock to *delivered frames* when playing and only free-run during silence).
- [ ] systemd unit + README.

### Phase 6 — Later / nice-to-haves
- Crossfade on delay change; FLAC endpoint option; group presets (GUI: preset buttons in header); calibration click-track endpoint (`/api/calibrate` plays ticks through the ring — pair with a GUI "Calibrate" mode); `AudioSource` trait impls for PipeWire in / AirPlay out; stop-casts-on-long-pause option; GUI system-tray/background mode + MPRIS mirroring; Flatpak for the GUI.

---

## 7. Risks & Mitigations

| Risk | Likelihood | Mitigation |
|---|---|---|
| `rust_cast` bitrot / missing features | Medium-high | Phase 0 Spike B decides early; CASTV2 protocol is small enough to hand-roll with `prost` + `tokio-rustls` (protobuf definitions are public). |
| librespot API churn / Spotify auth changes | Medium | Pin exact version; zeroconf auth path; librespot is actively maintained and adapts when Spotify changes things — but it's unofficial, so accept occasional breakage. |
| Cast receiver rejects infinite WAV | Low | Spike C tests it; fallback = FLAC or MP3 (shell out to `lame`/`ffmpeg` per stream). |
| Clock drift ring vs. librespot | Medium | Phase 4 soak + occupancy-slaved clock described above. |
| Wi-Fi jitter > device buffer | Low on LAN | Base delay gives 3 s of slack; WAV bandwidth (1.4 Mbps/device) is trivial for wired/decent Wi-Fi. |
| GTK threading misuse (UI touched off main thread → crashes) | Medium for GTK newcomers | Spike D nails the pattern first; relm4 workers/commands make the safe path the easy path. |
| gtk4-rs/libadwaita version vs. distro GTK | Low-medium | Pin binding versions matching your distro's GTK4; document required `-dev` packages in README. |

## 8. Testing Strategy
- **Unit:** ring buffer math (wrap, offsets, silence), WAV header, config round-trip.
- **Integration (no hardware):** fake sink feeding a sine into the ring; hit stream endpoint; assert PCM continuity and correct offset shifting when delay changes.
- **Hardware smoke script:** `scripts/smoke.sh` — discover, cast tone, set volume, change delay, verify via API.
- **Soak:** 8 h run, assert zero session restarts and bounded buffer occupancy in logs.
- **GUI:** `client.rs` unit-tested against a mock server (wiremock); manual checklist for widget behavior (debounce, echo suppression, daemon-down/reconnect flow). Skip GTK widget automation in v1 — not worth the harness cost.

## 9. Definition of Done (v1)
Pick "Whole Home" on any phone on the LAN → music plays on all enabled Cast devices; each device's volume and delay adjustable live from **either the web UI or the GTK4 desktop app**, with changes from one surface reflected in the other within a second (via SSE); a device power-cycled mid-song rejoins within 30 s; pause/resume and track skips never drop sessions; daemon runs for a day under systemd without intervention, and the GUI can be opened/closed at any time without affecting playback.
