"""Dedicated single-process test app for free-threaded handler concurrency."""

import os
import sys
import threading

from robyn import Robyn

app = Robyn(__file__)
barrier = threading.Barrier(4)
lock = threading.Lock()
active_handlers = 0
peak_active_handlers = 0


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/parallel")
def parallel_cpu_handler():
    global active_handlers, peak_active_handlers

    with lock:
        active_handlers += 1
        peak_active_handlers = max(peak_active_handlers, active_handlers)

    try:
        # Keep all four handlers inside Python at the same time. A barrier
        # makes overlap observable without relying on noisy wall-clock timing.
        barrier.wait(timeout=10)

        checksum = 0
        for value in range(100_000):
            checksum = ((checksum * 33) ^ value) & 0xFFFFFFFF

        with lock:
            peak = peak_active_handlers
        return {
            "gil_enabled": sys._is_gil_enabled(),
            "peak_active_handlers": peak,
            "checksum": checksum,
        }
    finally:
        with lock:
            active_handlers -= 1


if __name__ == "__main__":
    app.start(
        host="127.0.0.1",
        port=int(os.environ["ROBYN_FREE_THREAD_TEST_PORT"]),
        _check_port=False,
    )
