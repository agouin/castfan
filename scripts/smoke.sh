#!/usr/bin/env bash
# castfan smoke test — exercises the daemon end-to-end WITHOUT hardware:
# config load, REST API, state persistence, WAV stream framing, SSE,
# graceful shutdown. Optionally (--hardware "Friendly Name") casts a test
# tone to a real device.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT=18977
HARDWARE="${2:-}"
[ "${1:-}" = "--hardware" ] && HARDWARE="${2:?--hardware needs a device name}"

TMP="$(mktemp -d /tmp/castfan-smoke.XXXXXX)"
DAEMON_PID=""
FAILS=0

pass() { echo "  PASS  $1"; }
fail() { echo "  FAIL  $1"; FAILS=$((FAILS + 1)); }
check() { # check <desc> <cmd...>
  local desc="$1"; shift
  if "$@" >/dev/null 2>&1; then pass "$desc"; else fail "$desc"; fi
}
cleanup() {
  [ -n "$DAEMON_PID" ] && kill "$DAEMON_PID" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

echo "== build =="
cargo build -p castfan-daemon --quiet

echo "== start daemon =="
cat > "$TMP/config.toml" <<EOF
[daemon]
bind = "127.0.0.1:$PORT"
base_delay_ms = 500
buffer_seconds = 10
[spotify]
device_name = "castfan smoke"
backend = "librespot"
[[devices]]
name = "Fake One"
volume = 0.5
[[devices]]
name = "Fake Two"
volume = 0.4
EOF
XDG_CACHE_HOME="$TMP/cache" ./target/debug/castfan-daemon --config "$TMP/config.toml" \
  > "$TMP/daemon.log" 2>&1 &
DAEMON_PID=$!

up=""
for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:$PORT/api/health" >/dev/null 2>&1; then up=1; break; fi
  sleep 0.5
done
if [ -n "$up" ]; then pass "daemon is up"; else
  fail "daemon did not come up in 15s"; sed -n '1,40p' "$TMP/daemon.log"; exit 1
fi

echo "== REST =="
# Subset check: LAN discovery may legitimately add more devices.
check "device list has both configured ids" python3 -c "
import json,urllib.request
ids = {d['id'] for d in json.load(urllib.request.urlopen('http://127.0.0.1:$PORT/api/devices'))}
assert {'fake-one','fake-two'} <= ids, ids
"

curl -sf -X POST -H 'content-type: application/json' -d '{"v":0.75}' \
  "http://127.0.0.1:$PORT/api/devices/fake-one/volume" >/dev/null
check "volume intent is echoed" python3 -c "
import json,urllib.request
devs = json.load(urllib.request.urlopen('http://127.0.0.1:$PORT/api/devices'))
v = next(d['desired_volume'] for d in devs if d['id']=='fake-one')
assert abs(v - 0.75) < 1e-6, v
"

CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' \
  -d '{"ms":-99999}' "http://127.0.0.1:$PORT/api/devices/fake-one/delay")"
[ "$CODE" = "400" ] && pass "out-of-range delay → 400" || fail "out-of-range delay → got $CODE"

CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' \
  -d '{"v":0.5}' "http://127.0.0.1:$PORT/api/devices/nope/volume")"
[ "$CODE" = "404" ] && pass "unknown device → 404" || fail "unknown device → got $CODE"

check "state file persisted the change" python3 -c "
import tomllib
st = tomllib.load(open('$TMP/castfan.state.toml','rb'))
assert abs(st['devices']['fake-one']['volume'] - 0.75) < 1e-6
"

echo "== stream =="
curl -s --max-time 2 -D "$TMP/headers" -o "$TMP/body" \
  "http://127.0.0.1:$PORT/stream/fake-one?nonce=1" || true  # times out by design
grep -qi '^content-type: audio/wav' "$TMP/headers" && pass "stream content-type audio/wav" \
  || fail "stream content-type"
grep -qi '^HTTP/1.1 200' "$TMP/headers" && pass "stream returns 200" || fail "stream status"
[ "$(head -c 4 "$TMP/body")" = "RIFF" ] && pass "stream body starts with RIFF" \
  || fail "stream body header"
BODY_SIZE=$(stat -c%s "$TMP/body")
[ "$BODY_SIZE" -gt 44 ] && pass "stream produced PCM ($BODY_SIZE bytes in 2s)" \
  || fail "stream produced no PCM"

echo "== SSE =="
curl -s --max-time 2 "http://127.0.0.1:$PORT/api/events" > "$TMP/sse" || true
check "SSE snapshot event parses" python3 -c "
import json
line = next(l for l in open('$TMP/sse') if l.startswith('data:'))
ev = json.loads(line[5:])
assert ev['type'] in ('device_changed','now_playing_changed'), ev
"

echo "== graceful shutdown =="
kill -TERM "$DAEMON_PID"
ok=""
for _ in $(seq 1 20); do
  if ! kill -0 "$DAEMON_PID" 2>/dev/null; then ok=1; break; fi
  sleep 0.5
done
if [ -n "$ok" ]; then pass "daemon exited within 10s of SIGTERM"; DAEMON_PID=""; else
  fail "daemon hung on SIGTERM"
fi

if [ -n "$HARDWARE" ]; then
  echo "== hardware: casting 440 Hz tone to \"$HARDWARE\" for 20s =="
  cargo run -q -p castfan-daemon --bin spike-sine -- --cast "$HARDWARE" &
  SINE_PID=$!
  sleep 20
  kill "$SINE_PID" 2>/dev/null || true
  echo "  (listen: did the tone play cleanly?)"
fi

echo
if [ "$FAILS" -eq 0 ]; then echo "SMOKE: all checks passed"; else
  echo "SMOKE: $FAILS check(s) FAILED"; exit 1
fi
