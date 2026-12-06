"""End-to-end smoke tests for Robyn's native HTTP/3 listener.

The test uses aioquic as an independent QUIC/HTTP/3 client, starts a real
Robyn process with a temporary TLS certificate, and exercises multiplexed
requests and streaming on more than one QUIC connection.
"""

import asyncio
import json
import os
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import pytest


pytestmark = pytest.mark.skipif(
    sys.platform != "linux",
    reason="native HTTP/3 integration smoke test currently runs on Linux CI",
)


def _free_tcp_udp_port() -> int:
    for _ in range(50):
        tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            tcp.bind(("127.0.0.1", 0))
            port = tcp.getsockname()[1]
            udp.bind(("127.0.0.1", port))
            return port
        except OSError:
            pass
        finally:
            tcp.close()
            udp.close()
    raise RuntimeError("could not find a free TCP/UDP port pair")


def _make_certificate(certfile: Path, keyfile: Path) -> None:
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl is required for the local HTTP/3 TLS test")

    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            str(keyfile),
            "-out",
            str(certfile),
            "-subj",
            "/CN=localhost",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _make_http3_protocol():
    from aioquic.asyncio.protocol import QuicConnectionProtocol
    from aioquic.h3.connection import H3Connection
    from aioquic.h3.events import DataReceived, HeadersReceived

    class Http3TestProtocol(QuicConnectionProtocol):
        """One response queue per HTTP/3 request stream."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.http = H3Connection(self._quic)
            self.responses = {}

        def quic_event_received(self, event):
            for http_event in self.http.handle_event(event):
                self.http_event_received(http_event)

        def http_event_received(self, event):
            if isinstance(event, (HeadersReceived, DataReceived)):
                queue = self.responses.get(event.stream_id)
                if queue is not None:
                    queue.put_nowait(event)

        async def request(
            self,
            port: int,
            path: str,
            method: str = "GET",
            body: bytes = b"",
            content_type: bytes = b"text/plain",
        ):
            stream_id = self._quic.get_next_available_stream_id()
            queue = asyncio.Queue()
            self.responses[stream_id] = queue
            headers = [
                (b":method", method.encode()),
                (b":scheme", b"https"),
                (b":authority", f"localhost:{port}".encode()),
                (b":path", path.encode()),
            ]
            if body:
                headers.extend(
                    [
                        (b"content-length", str(len(body)).encode()),
                        (b"content-type", content_type),
                    ]
                )
            self.http.send_headers(
                stream_id=stream_id,
                headers=headers,
                end_stream=not body,
            )
            if body:
                self.http.send_data(stream_id=stream_id, data=body, end_stream=True)
            self.transmit()

            status = None
            body = bytearray()
            try:
                while True:
                    event = await asyncio.wait_for(queue.get(), timeout=10)
                    if isinstance(event, HeadersReceived):
                        for name, value in event.headers:
                            if name == b":status":
                                status = int(value)
                        if event.stream_ended:
                            return status, bytes(body)
                    elif isinstance(event, DataReceived):
                        body.extend(event.data)
                        if event.stream_ended:
                            return status, bytes(body)
            finally:
                self.responses.pop(stream_id, None)

    return Http3TestProtocol


async def _exercise_http3(port: int):
    from aioquic.asyncio import connect
    from aioquic.h3.connection import H3_ALPN
    from aioquic.quic.configuration import QuicConfiguration

    protocol = _make_http3_protocol()

    async def exercise_connection():
        configuration = QuicConfiguration(is_client=True, alpn_protocols=H3_ALPN)
        configuration.verify_mode = ssl.CERT_NONE

        async with connect(
            "127.0.0.1",
            port,
            configuration=configuration,
            create_protocol=protocol,
        ) as client:
            return await asyncio.gather(
                client.request(port, "/sync"),
                client.request(port, "/async"),
                client.request(
                    port,
                    "/echo?value=quic",
                    method="POST",
                    body=b"request-body-over-http3",
                ),
                client.request(
                    port,
                    "/multipart",
                    method="POST",
                    body=(
                        b"--RobynBoundary\r\n"
                        b'Content-Disposition: form-data; name="username"\r\n'
                        b"\r\n"
                        b"robyn\r\n"
                        b"--RobynBoundary\r\n"
                        b'Content-Disposition: form-data; name="upload"; filename="hello.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"hello file\r\n"
                        b"--RobynBoundary--\r\n"
                    ),
                    content_type=b"multipart/form-data; boundary=RobynBoundary",
                ),
                client.request(port, "/stream"),
            )

    # Two independent QUIC connections exercise the worker distribution as
    # well as HTTP/3 stream multiplexing within each connection.
    first, second = await asyncio.gather(exercise_connection(), exercise_connection())

    for responses in (first, second):
        sync_status, sync_body = responses[0]
        async_status, async_body = responses[1]
        echo_status, echo_body = responses[2]
        multipart_status, multipart_response = responses[3]
        stream_status, stream_body = responses[4]

        assert sync_status == 200
        assert json.loads(sync_body) == {"protocol": "HTTP/3", "kind": "sync"}
        assert async_status == 200
        assert json.loads(async_body) == {"protocol": "HTTP/3", "kind": "async"}
        assert echo_status == 200
        assert json.loads(echo_body) == {
            "body": "request-body-over-http3",
            "query": "quic",
        }
        assert multipart_status == 200
        assert json.loads(multipart_response) == {
            "username": "robyn",
            "file": "hello file",
        }
        assert stream_status == 200
        assert stream_body == b"robyn-http3-stream"


def test_native_http3_handles_multiplexed_requests_and_streaming():
    pytest.importorskip("aioquic")

    repo_root = Path(__file__).resolve().parents[1]
    app_file = Path(__file__).with_name("http3_smoke_app.py")
    port = _free_tcp_udp_port()

    with tempfile.TemporaryDirectory(prefix="robyn-http3-test-") as directory:
        certfile = Path(directory) / "server.crt"
        keyfile = Path(directory) / "server.key"
        _make_certificate(certfile, keyfile)

        env = os.environ.copy()
        env["ROBYN_HTTP3_TEST_PORT"] = str(port)
        env["ROBYN_HTTP3_TEST_CERT"] = str(certfile)
        env["ROBYN_HTTP3_TEST_KEY"] = str(keyfile)
        log_file = tempfile.TemporaryFile(mode="w+t")

        process = subprocess.Popen(
            [sys.executable, str(app_file)],
            cwd=str(repo_root),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=(os.name != "nt"),
        )

        try:
            deadline = time.monotonic() + 30
            last_error = None
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    log_file.seek(0)
                    raise AssertionError(f"HTTP/3 test server exited early:\n{log_file.read()}")
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/sync", timeout=1) as response:
                        if response.status == 200:
                            break
                except Exception as error:
                    last_error = error
                time.sleep(0.1)
            else:
                log_file.seek(0)
                raise AssertionError(
                    f"HTTP/3 test server did not start: {last_error}\n{log_file.read()}"
                )

            asyncio.run(_exercise_http3(port))
        finally:
            if process.poll() is None:
                if os.name == "nt":
                    process.terminate()
                else:
                    os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            log_file.close()
