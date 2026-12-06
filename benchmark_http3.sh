#!/usr/bin/env bash
set -euo pipefail

# Compare the same Robyn routes over TCP/HTTP/1.1 and native QUIC/HTTP/3.
# Prefer running the load generator on a separate machine so its CPU use does
# not contaminate the server-side measurements.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REQUESTS="${REQUESTS:-5000}"
CONCURRENCY="${CONCURRENCY:-64}"
WORKERS="${WORKERS:-2}"
HTTP3_WORKERS="${HTTP3_WORKERS:-2}"
CPU_ITERATIONS="${CPU_ITERATIONS:-20000}"
PORT="${PORT:-18443}"
OHA_WORKERS="${OHA_WORKERS:-2}"

for executable in python3 openssl oha; do
    if ! command -v "$executable" >/dev/null 2>&1; then
        echo "Missing required executable: $executable" >&2
        exit 1
    fi
done

if ! oha --help 2>&1 | grep -Eq 'HTTP version.*3|0\.9, 1\.0, 1\.1, 2, 3'; then
    cat >&2 <<'EOF'
This oha binary does not advertise HTTP/3 support.
Install a build with the http3 feature, for example:
  cargo install oha --features http3
EOF
    exit 2
fi

TMP_DIR="$(mktemp -d)"
CERTFILE="$TMP_DIR/server.crt"
KEYFILE="$TMP_DIR/server.key"
SERVER_LOG="$TMP_DIR/server.log"
SERVER_PID=""
SERVER_READY=false

cleanup() {
    if [[ "$SERVER_READY" != true && -f "$SERVER_LOG" ]]; then
        echo "Robyn startup log:" >&2
        tail -n 80 "$SERVER_LOG" >&2 || true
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

export ROBYN_BENCH_HOST=127.0.0.1
export ROBYN_BENCH_PORT="$PORT"
export ROBYN_BENCH_CERTFILE="$CERTFILE"
export ROBYN_BENCH_KEYFILE="$KEYFILE"
export ROBYN_BENCH_CPU_ITERATIONS="$CPU_ITERATIONS"
export ROBYN_BENCH_HTTP3_WORKERS="$HTTP3_WORKERS"

echo "Python: $(python3 --version)"
python3 - <<'PY'
import sysconfig
print("Py_GIL_DISABLED:", sysconfig.get_config_var("Py_GIL_DISABLED"))
PY
echo "Robyn TCP workers: $WORKERS | HTTP/3 workers: $HTTP3_WORKERS"
echo "Requests per run: $REQUESTS | concurrency: $CONCURRENCY"
echo "CPU iterations per /cpu request: $CPU_ITERATIONS"
echo "Port: $PORT (TCP and UDP)"
echo

# Config reads --workers at import time. Robyn remains a single process.
python3 "$ROOT/benchmarks/http3_benchmark_app.py" --workers "$WORKERS" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

python3 - "$PORT" <<'PY'
import sys
import time
import urllib.error
import urllib.request

port = int(sys.argv[1])
url = f"http://127.0.0.1:{port}/ready"
deadline = time.monotonic() + 30
last_error = None

while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=1) as response:
            if response.status == 200:
                print("Robyn TCP listener is ready")
                raise SystemExit(0)
    except Exception as error:
        last_error = error
    time.sleep(0.25)

print(f"Robyn did not become ready: {last_error}", file=sys.stderr)
raise SystemExit(1)
PY
SERVER_READY=true

run_pair() {
    local route="$1"
    echo "================================================================"
    echo "Route: /$route"
    echo "--- TCP / HTTP/1.1 ---"
    oha --no-tui --worker-threads "$OHA_WORKERS" \
        -n "$REQUESTS" -c "$CONCURRENCY" --http-version 1.1 \
        "http://127.0.0.1:$PORT/$route"
    echo "--- UDP / HTTP/3 ---"
    oha --no-tui --worker-threads "$OHA_WORKERS" \
        -n "$REQUESTS" -c "$CONCURRENCY" --http-version 3 --insecure \
        "https://127.0.0.1:$PORT/$route"
    echo
}

run_pair sync
run_pair const
run_pair cpu
run_pair async

echo "Benchmark complete. Repeat with the same machine, Python build, worker counts,"
echo "oha version, request count and concurrency before comparing results."
