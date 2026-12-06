"""Small, deterministic application for comparing Robyn TCP and HTTP/3.

Run through benchmark_http3.sh, which supplies a temporary TLS
certificate and starts one Robyn process with both listeners enabled.
"""

import asyncio
import os

from robyn import Robyn

HOST = os.getenv("ROBYN_BENCH_HOST", "127.0.0.1")
PORT = int(os.getenv("ROBYN_BENCH_PORT", "8443"))
CERTFILE = os.environ["ROBYN_BENCH_CERTFILE"]
KEYFILE = os.environ["ROBYN_BENCH_KEYFILE"]
CPU_ITERATIONS = max(1, int(os.getenv("ROBYN_BENCH_CPU_ITERATIONS", "20000")))
HTTP3_WORKERS = max(1, int(os.getenv("ROBYN_BENCH_HTTP3_WORKERS", "2")))

app = Robyn(__file__)


@app.get("/ready", const=True)
def ready_response():
    return "ready"


@app.get("/sync")
def sync_response():
    return {"ok": True, "kind": "sync"}


@app.get("/const", const=True)
def const_response():
    return {"ok": True, "kind": "const"}


@app.get("/cpu")
def cpu_response():
    # A stable CPU-bound workload. The checksum prevents this from becoming
    # an empty loop and makes the amount of work configurable per machine.
    value = 0x9E3779B9
    for index in range(CPU_ITERATIONS):
        value = ((value ^ index) * 2654435761) & 0xFFFFFFFF
    return {"ok": True, "iterations": CPU_ITERATIONS, "checksum": value}


@app.get("/async")
async def async_response():
    # Represents a small I/O wait. This tests concurrent request handling,
    # not CPU parallelism in the Python interpreter.
    await asyncio.sleep(0.001)
    return {"ok": True, "kind": "async"}


if __name__ == "__main__":
    app.start(
        host=HOST,
        port=PORT,
        _check_port=False,
        http3=True,
        http3_port=PORT,
        http3_workers=HTTP3_WORKERS,
        certfile=CERTFILE,
        keyfile=KEYFILE,
    )
