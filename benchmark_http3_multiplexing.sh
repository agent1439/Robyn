#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLIENTS="${CLIENTS:-10}"
MESSAGES="${MESSAGES:-12}"
ROUNDS="${ROUNDS:-5}"
PAYLOAD_BYTES="${PAYLOAD_BYTES:-256}"
IN_FLIGHT_PER_CLIENT="${IN_FLIGHT_PER_CLIENT:-8}"
WORKERS="${WORKERS:-4}"
PORT="${PORT:-18443}"

for executable in python3 openssl; do
    if ! command -v "$executable" >/dev/null 2>&1; then
        echo "Missing required executable: $executable" >&2
        exit 1
    fi
done

python3 - <<'PY'
for module in ("robyn", "aioquic"):
    try:
        __import__(module)
    except ImportError as error:
        raise SystemExit(f"Missing Python dependency: {module} ({error})")
PY

TMP_DIR="$(mktemp -d)"
CERTFILE="$TMP_DIR/server.crt"
KEYFILE="$TMP_DIR/server.key"
SERVER_LOG="$TMP_DIR/server.log"
SERVER_PID=""
SERVER_READY=false

cleanup() {
    if [[ "$SERVER_READY" != true && -f "$SERVER_LOG" ]]; then
        echo "Robyn startup log:" >&2
        tail -n 100 "$SERVER_LOG" >&2 || true
    fi
    if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
    -keyout "$KEYFILE" -out "$CERTFILE" -subj "/CN=127.0.0.1" \
    >/dev/null 2>&1

export ROBYN_STRESS_HOST=127.0.0.1
export ROBYN_STRESS_PORT="$PORT"
export ROBYN_STRESS_CLIENTS="$CLIENTS"
export ROBYN_STRESS_WORKERS="$WORKERS"
export ROBYN_STRESS_CERTFILE="$CERTFILE"
export ROBYN_STRESS_KEYFILE="$KEYFILE"

printf 'Robyn HTTP/3 chat stress: %s persistent clients, %s rounds, %s messages/client/round, %s-byte payloads, %s in-flight streams/client, %s workers\n' \
    "$CLIENTS" "$ROUNDS" "$MESSAGES" "$PAYLOAD_BYTES" "$IN_FLIGHT_PER_CLIENT" "$WORKERS"
python3 "$ROOT/benchmarks/http3_multiplexing_app.py" --workers "$WORKERS" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

python3 - "$PORT" <<'PY'
import sys
import time
import urllib.request

port = int(sys.argv[1])
url = f"http://127.0.0.1:{port}/ready"
deadline = time.monotonic() + 30
last_error = None
while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=1) as response:
            if response.status == 200:
                print("Robyn TCP listener is ready; UDP/QUIC stress follows")
                raise SystemExit(0)
    except Exception as error:
        last_error = error
    time.sleep(0.2)
print(f"Robyn did not become ready: {last_error}", file=sys.stderr)
raise SystemExit(1)
PY
SERVER_READY=true

if ! python3 "$ROOT/benchmarks/http3_multiplexing_client.py" \
    --host 127.0.0.1 \
    --port "$PORT" \
    --clients "$CLIENTS" \
    --messages "$MESSAGES" \
    --rounds "$ROUNDS" \
    --payload-bytes "$PAYLOAD_BYTES" \
    --in-flight-per-client "$IN_FLIGHT_PER_CLIENT"; then
    echo "Robyn server log:" >&2
    tail -n 100 "$SERVER_LOG" >&2 || true
    exit 1
fi
