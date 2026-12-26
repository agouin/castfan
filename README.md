# castfan

<img src="castfan.svg" alt="castfan logo" width="150" align="left" hspace="24" vspace="6">

**One Spotify. Every speaker in the house. In sync.**

Multi-room audio keeps trying to sell you a walled garden: Google
groups only group Cast devices, Sonos wants Sonos everywhere, AirPlay
wants Apples — and none of them will touch the DLNA-speaking AV
receiver in the basement, or the PC you're sitting at right now.

<br clear="left">

`castfan` is a Linux daemon that shows up in the Spotify device picker
as **one device** (via Spotify's [Soloist] or embedded [librespot]). Pick it, press play, and
the audio fans out to every output you've enabled — **Google Cast**
speakers and TVs, **DLNA/UPnP renderers** (AV receivers, smart TVs),
and the daemon machine's **own audio output** — each with its own
volume knob and its own delay knob, so you can walk the house and trim
every room into sync *by ear*.

```
Spotify app ──Connect──▶ castfan daemon ──HTTP WAV──▶ Chromecast / Cast speakers / TVs
                          │  Spotify → ring buffer   (60 s, never stops)      / AV receivers
                          │  axum: /stream/{device} @ (now − base − trim)     / this computer
                          │  rust_cast: LOAD / volume / heartbeat / reconnect
                          └─ REST + SSE ◀── web UI · castfan-gtk · curl
```

Control it from the built-in web UI, the GTK4/libadwaita desktop app,
or `curl`.

[librespot]: https://github.com/librespot-org/librespot
[Soloist]: https://developer.spotify.com/documentation/soloist

[![CI](https://github.com/agouin/castfan/actions/workflows/ci.yml/badge.svg)](https://github.com/agouin/castfan/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/agouin/castfan)](https://github.com/agouin/castfan/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Why you want this

**Mixed fleets.** A Cast speaker in the kitchen, a Cast-enabled TV in
the living room, a Yamaha receiver that only speaks UPnP, and a desktop
with real speakers. To castfan they're all just devices: same sliders,
same sync, one Spotify session across all of them.

**Sync you can actually fix.** Every real-world device buffers a
different amount (Cast receivers ~5 s, DLNA receivers up to ~10 s, a
local sound card ~0). Group solutions either hide this or get it wrong.
castfan gives you a per-device delay slider with ±ms precision, live
"seconds behind live" measurement per device, and a shared base delay —
walk between rooms, nudge until the echo disappears, done. Settings
persist across restarts.

**Zero-config discovery.** Devices on the LAN are found automatically
(mDNS for Cast, SSDP for DLNA, every ~10 s) and appear in the UIs as
disabled until you flip them on. The config file is for defaults, not
for ceremony.

**No cloud, no vendor app, no subscription** (beyond Spotify Premium,
which the Connect protocol requires). Everything runs on your LAN.
Authentication works like any other Spotify Connect speaker — pick the
device in the app and the credentials hand off locally.

**It's polite.** If someone casts something else to a speaker, castfan
marks it "taken over" and stands down instead of fighting for it. Yank
the volume from the TV remote and castfan accepts the new value instead
of snapping it back.

## What you get

- **A pull-based fan-out with one clock.** librespot decodes Spotify
  into a shared PCM ring buffer whose write clock *never stops* —
  silence is written when nothing plays, so device sessions never
  starve, never time out, never need re-arming. Each device fetches its
  own endless WAV-over-HTTP stream; **per-device delay is just a
  different read offset into the shared ring**, which is why sync
  holds indefinitely once trimmed.
- **Per-device volume — with a feedback controller where it matters.**
  Simple devices get a direct volume set. HDMI-ARC / AV-receiver chains
  that ramp toward a requested volume over several seconds get a
  controller that keeps re-asserting until the *reported* volume
  reaches the target, then lets go — so external changes (TV remote,
  receiver knob) are respected afterwards, and the UI shows both
  desired and actual so sliders never strobe.
- **Instant pause.** Pause can't rip audio out of five seconds of
  device-side buffer — so castfan mutes every device the moment you hit
  pause (silence keeps streaming underneath) and unmutes on resume.
  Music stops *now*, not five seconds from now.
- **Live latency measurement.** Each device's real "seconds behind
  live" is computed from its own playback-position reports, so you can
  set `latency_ms` to the device's true inherent buffering and collapse
  all your trims to ~0 (see [How delay works](#how-delay-works-and-what-to-expect)).
- **Track metadata on displays.** Opt-in per device: TVs show live
  title/artist/album-art for the current track (costs ~1 s of re-buffer
  per track change, which is why it's off by default and pointless for
  speakers).
- **Hijack detection & takeover politeness.** Cast devices are shared;
  castfan notices when another app loads onto one, flags it in the UIs,
  and waits for you to reclaim it.
- **Three frontends, one API.** A built-in web UI (served by the
  daemon, phone-friendly), a native GTK4/libadwaita desktop app, and a
  REST + SSE API that makes `curl` a first-class remote control.
- **Sane persistence.** Slider changes land in a separate state file;
  your hand-written config is never rewritten.

## Requirements

- **Spotify Premium**, and for most accounts [Soloist] (see
  [Spotify backends](#spotify-backends)).
- Linux, Rust (pinned via `rust-toolchain.toml`), and for the GTK app:
  - Fedora: `gtk4-devel libadwaita-devel openssl-devel alsa-lib-devel`
  - Debian/Ubuntu: `libgtk-4-dev libadwaita-1-dev libssl-dev libasound2-dev pkg-config`

  The GTK app needs GTK ≥ 4.20 / libadwaita ≥ 1.8 (GNOME 49); the
  daemon just needs OpenSSL and ALSA.
- Output devices and the daemon on the same LAN; devices must be able
  to reach the daemon's HTTP port (default `8977`).

## Install

**From a release** — grab the tarball for your architecture from the
[releases page](https://github.com/agouin/castfan/releases), or:

```sh
gh release download -R agouin/castfan -p "castfan-daemon-*-$(uname -m)-*.tar.gz"
```

The `castfan-daemon-*` tarball is the headless daemon (needs `libssl`
and `libasound` from any current distro). The `castfan-gtk-*` tarball
is the desktop app and needs GTK 4.20+ at runtime. Checksums for every
asset are in `SHA256SUMS`.

**From source:**

```sh
cargo build --workspace --release
```

## Quick start

```sh
cp config.example.toml castfan.toml     # optional: set defaults, device names
./target/release/castfan-daemon --config castfan.toml
```

Then pick **"Whole Home"** (or your configured name) in Spotify on any
phone or desktop on the LAN, and open `http://<host>:8977/` for the web
UI — discovered devices are already listed; enable the ones you want.
The desktop app (`./target/release/castfan-gtk`) talks to the same API
(`--url http://host:8977` or `CASTFAN_URL` for a remote daemon).

## Spotify backends

Spotify is cutting accounts off from librespot: login works and castfan
shows up in the picker, but every track fails with `error audio key 0 1`
and nothing plays ([librespot #1649]). The fix is to let Spotify's own
headless client, [Soloist], do the playing. castfan starts it, gives it a
private silent output, and captures that into the ring buffer.

1. Download Soloist and put it on your `$PATH` (or in `~/.local/bin`).
   castfan can't bundle it: Spotify doesn't allow redistribution.
2. Create an API key at <https://developer.spotify.com/dashboard/soloist>
   (needs Premium) and save it with `soloist setup-api-key`.
3. Start castfan and pick it in the Spotify app once to log in.

With `spotify.backend = "auto"` (the default) castfan uses Soloist
whenever it is installed, and librespot otherwise. Things to know:

- It needs PipeWire or PulseAudio plus `pactl` and `parec`
  (`pulseaudio-utils`), so the daemon must run inside a user session.
- **Soloist builds expire after 90 days.** castfan logs when that is the
  problem; download a fresh build and restart.
- Only one Soloist can use a data directory at a time.
- Spotify's terms apply to your use of Soloist.

[librespot #1649]: https://github.com/librespot-org/librespot/issues/1649

## Configuration

See [`config.example.toml`](config.example.toml) — every field is
commented. Config blocks are optional (discovery finds devices without
them); they exist to enable devices at startup, set defaults, or make
castfan authoritative for a device's volume.

| Key | Default | Meaning |
|---|---|---|
| `daemon.bind` | `0.0.0.0:8977` | HTTP bind (API, web UI, audio streams) |
| `daemon.base_delay_ms` | `3000` | Shared delay so per-device trim can go negative |
| `daemon.buffer_seconds` | `60` | Ring buffer length (bounds max delay) |
| `daemon.advertise_host` | autodetect | Host Cast devices use to reach the daemon |
| `daemon.state_file` | next to config | Where runtime slider changes persist |
| `spotify.device_name` | `Whole Home` | Name in the Spotify picker |
| `spotify.backend` | `auto` | `auto`, `soloist` or `librespot` (see [Spotify backends](#spotify-backends)) |
| `spotify.soloist_path` | autodetect | Soloist binary |
| `spotify.soloist_data_dir` | Soloist's own | Soloist API key and login |
| `spotify.bitrate` | `320` | 96 / 160 / 320 kbit/s (librespot only) |
| `spotify.cache_dir` | `~/.cache/castfan` | Spotify credential cache |
| `devices[].name` | — | Must match the Cast/UPnP friendly name exactly |
| `devices[].type` | `cast` | `cast`, `dlna`, or `local` (this machine's audio) |
| `devices[].volume` | absent | Present → castfan owns the volume (asserts it at startup/reconnect); absent → the device is met where it is |
| `devices[].delay_ms` / `enabled` | `0` / `true` | Startup defaults (runtime changes persist separately) |
| `devices[].latency_ms` | `0` | The device's inherent buffering, subtracted from priming (see "How delay works") |
| `devices[].metadata` | `false` | Show live track info/art on this device's display (costs ~1 s re-buffer per track change — for TVs) |

## HTTP API

| Route | Method | Body / Returns |
|---|---|---|
| `/` | GET | Web UI |
| `/stream/{device_id}` | GET | Endless `audio/wav` (what devices fetch) |
| `/api/devices` | GET | `[{id, name, ip, enabled, state, volume, delay_ms}]` |
| `/api/devices/{id}/volume` | POST | `{"v": 0.0–1.0}` |
| `/api/devices/{id}/delay` | POST | `{"ms": …}` (range from `/api/health`) |
| `/api/devices/{id}/enabled` | POST | `{"on": bool}` |
| `/api/now-playing` | GET | `{state, title, artist, album, art_url}` |
| `/api/events` | GET | SSE: full snapshot, then `device_changed` / `now_playing_changed` |
| `/api/health` | GET | version, uptime, delay bounds, ring position |

## How delay works (and what to expect)

Every stream trails the live write head by `base_delay_ms + delay_ms`.
On connect a device is *primed* with that backlog **minus its
`latency_ms`** (its own inherent buffering — Cast receivers hold ~5 s,
DLNA receivers up to ~10 s, this machine ~0); moving the delay knob
replays (later) or skips (earlier) a slice of audio — you'll hear a
small jump, then the device sits at its new offset.

**Minimizing latency:** set `latency_ms` per device to its real
inherent buffering (the UIs show each device's measured "Ns behind
live" — tune until measured ≈ `base_delay_ms + delay_ms`). Then all
`delay_ms` trims sit at ~0 and `base_delay_ms` is the one knob for
end-to-end latency. Its floor is the slowest *enabled* device's
inherent latency: with a DLNA receiver on that's ~10 s; Cast-only ~5 s;
local-only near zero. Disable the slow devices you're not using and
drop the base accordingly.

## Hardware spikes (validation binaries)

```sh
# A: Spotify → PCM file (verifies librespot auth + capture)
cargo run -p castfan-daemon --bin spike-spotify
aplay -f S16_LE -r 44100 -c 2 spike.pcm

# B: cast an MP3 URL to a device, watch the protocol
cargo run -p castfan-daemon --bin spike-cast -- --name "Kitchen speaker" --volume 0.3

# C: 440 Hz tone through the real ring/stream pipeline, cast it
cargo run -p castfan-daemon --bin spike-sine -- --cast "Kitchen speaker"

# D: drive a DLNA/UPnP renderer (SSDP discovery, RenderingControl, AVTransport)
cargo run -p castfan-daemon --bin spike-dlna -- --name "Basement"
```

## Smoke test

`./scripts/smoke.sh` — builds and drives a real daemon (no hardware):
REST, state persistence, WAV stream framing and pacing, SSE, graceful
shutdown. CI runs this on every push.
`./scripts/smoke.sh --hardware "Kitchen speaker"` additionally casts a
20 s test tone (requires a device on your LAN).

## systemd

See [`systemd/castfan.service`](systemd/castfan.service) — install
steps in the file's header comment.

## Troubleshooting

- **Shows up in Spotify but nothing plays**, with `error audio key` in
  the log: Spotify has cut your account off from librespot. Set up
  Soloist (see [Spotify backends](#spotify-backends)).
- **Build breaks in `librespot-core`'s build script** after a
  `cargo update`: the lockfile pins `vergen 9.0.6` deliberately
  (vergen 9.1 is incompatible with vergen-gitcl 1.0.8). Restore with
  `cargo update -p vergen@9.1.0 --precise 9.0.6`.
- **Device shows "Searching…" forever**: the config `name` must match
  the Cast friendly name byte-for-byte (check the Google Home app), and
  mDNS must work on your network (no cross-VLAN without a repeater).
- **Device connects but no audio**: the *device* fetches
  `http://<daemon>:8977/stream/...` — check firewalls on that port, or
  set `daemon.advertise_host` if the autodetected address is wrong.
- **Volume slider feels ~instant, but device-initiated changes lag a
  few seconds**: by design — the Cast protocol connection only wakes on
  inbound traffic (~5 s heartbeat); castfan applies API volume via
  short side connections instead.
- **Volume on HDMI-ARC / AV-receiver chains ramps slowly**: also by
  design — those devices step toward a requested volume over seconds,
  so castfan keeps re-requesting until the reported volume reaches the
  target (`desired_volume` in the API), then lets go: changes made on
  the TV remote or receiver afterwards are accepted and simply move the
  sliders.
- **"Taken over by another app"**: someone cast something else to that
  device; toggle it off/on (or POST `enabled`) to reclaim it.

## For contributors and AI agents

The architecture and every locked design decision are written down:

- [`internal/PLAN_MASTER.md`](internal/PLAN_MASTER.md) — the master
  plan the project was built from
- [`internal/DESIGN_NOTES.md`](internal/DESIGN_NOTES.md) — locked
  implementation decisions (ring/clock model, why volume uses transient
  connections, DLNA per-vendor quirks, …). Read both before changing
  architecture.

## License

[MIT](LICENSE).
