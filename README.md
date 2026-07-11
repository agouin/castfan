# castfan

Play Spotify on every Google Cast speaker in the house — with a **per-device
volume and delay knob** so multi-room playback can be trimmed into sync by ear.

castfan is a Linux daemon that shows up in the Spotify device picker (via
embedded [librespot]), captures the raw PCM into a ring buffer, and serves one
endless WAV-over-HTTP stream per output device. Each device is told to play
its own stream URL; per-device **delay** is just a different read offset into
the shared ring, per-device **volume** is the device's native volume. Outputs:
**Google Cast** devices, **DLNA/UPnP renderers** (AV receivers like Yamaha
MusicCast, smart TVs), and the daemon machine's own audio (`type = "local"`).
Devices on the LAN are **auto-discovered** (mDNS + SSDP, ~10 s cadence) and
appear in the UIs as disabled until you flip them on — no config required.
Control it from the built-in web UI, the GTK4 desktop app, or `curl`.

```
Spotify app ──Connect──▶ castfan daemon ──HTTP WAV──▶ Chromecast / Cast speakers / TVs
                          │  librespot → ring buffer (60 s, never stops)
                          │  axum: /stream/{device} @ (now − base − trim)
                          │  rust_cast: LOAD / volume / heartbeat / reconnect
                          └─ REST + SSE ◀── web UI · castfan-gtk · curl
```

[librespot]: https://github.com/librespot-org/librespot

## Requirements

- **Spotify Premium** (a librespot/Connect constraint).
- Linux, Rust (pinned via `rust-toolchain.toml`), and for the GTK app:
  - Fedora: `gtk4-devel libadwaita-devel openssl-devel`
  - Debian/Ubuntu: `libgtk-4-dev libadwaita-1-dev libssl-dev pkg-config`
- Cast devices and the daemon on the same LAN; devices must be able to reach
  the daemon's HTTP port (default `8977`).

## Quick start

```sh
cargo build --workspace --release

cp config.example.toml castfan.toml     # edit: device names from Google Home
./target/release/castfan-daemon --config castfan.toml
```

Then pick **“Whole Home”** (or your configured name) in Spotify on any phone
or desktop on the LAN, and open `http://<host>:8977/` for the web UI. The
desktop app (`./target/release/castfan-gtk`) talks to the same API
(`--url http://host:8977` or `CASTFAN_URL` for a remote daemon).

## Configuration

See [`config.example.toml`](config.example.toml) — every field is commented.

| Key | Default | Meaning |
|---|---|---|
| `daemon.bind` | `0.0.0.0:8977` | HTTP bind (API, web UI, audio streams) |
| `daemon.base_delay_ms` | `3000` | Shared delay so per-device trim can go negative |
| `daemon.buffer_seconds` | `60` | Ring buffer length (bounds max delay) |
| `daemon.advertise_host` | autodetect | Host Cast devices use to reach the daemon |
| `daemon.state_file` | next to config | Where runtime slider changes persist |
| `spotify.device_name` | `Whole Home` | Name in the Spotify picker |
| `spotify.bitrate` | `320` | 96 / 160 / 320 kbit/s |
| `spotify.cache_dir` | `~/.cache/castfan` | Spotify credential cache |
| `devices[].name` | — | Must match the Cast friendly name exactly |
| `devices[].type` | `cast` | `cast` or `local` (this machine's audio output) |
| `devices[].volume` | absent | Present → castfan owns the volume (asserts it at startup/reconnect); absent → the device is met where it is |
| `devices[].delay_ms` / `enabled` | `0` / `true` | Startup defaults (runtime changes persist separately) |
| `devices[].latency_ms` | `0` | The device's inherent buffering, subtracted from priming (see "How delay works") |
| `devices[].metadata` | `false` | Show live track info/art on this device's display (costs ~1 s re-buffer per track change — for TVs) |

## HTTP API

| Route | Method | Body / Returns |
|---|---|---|
| `/` | GET | Web UI |
| `/stream/{device_id}` | GET | Endless `audio/wav` (what Cast devices fetch) |
| `/api/devices` | GET | `[{id, name, ip, enabled, state, volume, delay_ms}]` |
| `/api/devices/{id}/volume` | POST | `{"v": 0.0–1.0}` |
| `/api/devices/{id}/delay` | POST | `{"ms": …}` (range from `/api/health`) |
| `/api/devices/{id}/enabled` | POST | `{"on": bool}` |
| `/api/now-playing` | GET | `{state, title, artist, album, art_url}` |
| `/api/events` | GET | SSE: full snapshot, then `device_changed` / `now_playing_changed` |
| `/api/health` | GET | version, uptime, delay bounds, ring position |

## How delay works (and what to expect)

Every stream trails the live write head by `base_delay_ms + delay_ms`. On
connect a device is *primed* with that backlog **minus its `latency_ms`**
(its own inherent buffering — Cast receivers hold ~5 s, DLNA receivers up to
~10 s, this machine ~0); moving the delay knob replays (later) or skips
(earlier) a slice of audio — you'll hear a small jump, then the device sits
at its new offset.

**Minimizing latency**: set `latency_ms` per device to its real inherent
buffering (the UIs show each device's measured "Ns behind live", computed
from the device's own playback-position reports — tune until measured ≈
`base_delay_ms + delay_ms`). Then all `delay_ms` trims sit at ~0 and
`base_delay_ms` is the one knob for end-to-end latency. Its floor is the
slowest *enabled* device's inherent latency: with a DLNA receiver on that's
~10 s; Cast-only ~5 s; local-only near zero. Disable the slow devices you're
not using and drop the base accordingly.

Two design notes worth knowing (details in `internal/DESIGN_NOTES.md`):

- **Pause keeps casting silence — but goes quiet instantly.** The ring clock
  never stops (sessions never starve/time out), and on pause every device is
  muted immediately so the seconds of audio already sitting in device
  buffers don't keep playing; resume unmutes, with music returning after the
  usual delay.
- **Hijack politeness.** If someone casts something else to a device, castfan
  marks it “taken over” and stands down until you re-enable it.

## Hardware spikes (Phase-0 validation binaries)

```sh
# A: Spotify → PCM file (verifies librespot auth + capture)
cargo run -p castfan-daemon --bin spike-spotify
aplay -f S16_LE -r 44100 -c 2 spike.pcm

# B: cast an MP3 URL to a device, watch the protocol
cargo run -p castfan-daemon --bin spike-cast -- --name "Kitchen speaker" --volume 0.3

# C: 440 Hz tone through the real ring/stream pipeline, cast it
cargo run -p castfan-daemon --bin spike-sine -- --cast "Kitchen speaker"
```

## Smoke test

`./scripts/smoke.sh` — builds and drives a real daemon (no hardware): REST,
state persistence, WAV stream framing and pacing, SSE, graceful shutdown.
`./scripts/smoke.sh --hardware "Kitchen speaker"` additionally casts a 20 s
test tone (requires a device on your LAN).

## systemd

See [`systemd/castfan.service`](systemd/castfan.service) — install steps in
the file's header comment.

## Troubleshooting

- **Build breaks in `librespot-core`'s build script** after a `cargo update`:
  the lockfile pins `vergen 9.0.6` deliberately (vergen 9.1 is incompatible
  with vergen-gitcl 1.0.8). Restore with
  `cargo update -p vergen@9.1.0 --precise 9.0.6`.
- **Device shows “Searching…” forever**: the config `name` must match the
  Cast friendly name byte-for-byte (check the Google Home app), and mDNS must
  work on your network (no cross-VLAN without a repeater).
- **Device connects but no audio**: the *device* fetches
  `http://<daemon>:8977/stream/...` — check firewalls on that port, or set
  `daemon.advertise_host` if the autodetected address is wrong.
- **Volume slider feels ~instant, but device-initiated changes lag a few
  seconds**: by design — the Cast protocol connection only wakes on inbound
  traffic (~5 s heartbeat); castfan applies API volume via short side
  connections instead.
- **Volume on HDMI-ARC / AV-receiver chains ramps slowly**: also by design —
  those devices step toward a requested volume over seconds, so castfan
  keeps re-requesting until the reported volume reaches the target
  (`desired_volume` in the API), then lets go: changes made on the TV
  remote or receiver afterwards are accepted and simply move the sliders.
- **“Taken over by another app”**: someone cast something else to that
  device; toggle it off/on (or POST `enabled`) to reclaim it.
