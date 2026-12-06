import os
import socket
import subprocess
import sys
import sysconfig
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import requests


pytestmark = pytest.mark.skipif(
    sysconfig.get_config_var("Py_GIL_DISABLED") != 1,
    reason="requires CPython free-threaded build",
)


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def test_sync_python_handlers_overlap_on_native_worker_threads():
    import robyn  # noqa: F401

    assert not sys._is_gil_enabled()
    port = _free_tcp_port()
    app_path = Path(__file__).with_name("free_threading_routes.py")
    env = os.environ.copy()
    env["ROBYN_FREE_THREAD_TEST_PORT"] = str(port)

    process = subprocess.Popen(
        [sys.executable, str(app_path), "--workers", "4"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        start_new_session=(os.name != "nt"),
    )

    try:
        deadline = time.monotonic() + 30
        last_error = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                stderr = process.stderr.read().decode("utf-8", errors="replace")
                raise AssertionError(f"Robyn test server exited early:\\n{stderr}")
            try:
                response = requests.get(f"http://127.0.0.1:{port}/health", timeout=1)
                if response.status_code == 200:
                    break
            except requests.RequestException as error:
                last_error = error
            time.sleep(0.1)
        else:
            raise AssertionError(f"Robyn test server did not start: {last_error}")

        def call_handler():
            response = requests.get(f"http://127.0.0.1:{port}/parallel", timeout=15)
            response.raise_for_status()
            return response.json()

        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(lambda _: call_handler(), range(4)))

        assert all(result["gil_enabled"] is False for result in results)
        assert all(result["peak_active_handlers"] == 4 for result in results)
        assert all(result["checksum"] > 0 for result in results)
    finally:
        if process.poll() is None:
            if os.name == "nt":
                process.terminate()
            else:
                os.killpg(process.pid, 15)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        if process.stderr is not None:
            process.stderr.close()
