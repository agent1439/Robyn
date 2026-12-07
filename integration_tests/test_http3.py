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
    from aioquic.h3.events import (
        DatagramReceived,
        DataReceived,
        HeadersReceived,
        WebTransportStreamDataReceived,
    )

    class Http3TestProtocol(QuicConnectionProtocol):
        """One response queue per HTTP/3 request stream."""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.http = H3Connection(self._quic, enable_webtransport=True)
            self.responses = {}
            self.webtransport_streams = {}
            self.webtransport_datagrams = {}

        def quic_event_received(self, event):
            for http_event in self.http.handle_event(event):
                self.http_event_received(http_event)

        def http_event_received(self, event):
            if isinstance(event, (HeadersReceived, DataReceived)):
                queue = self.responses.get(event.stream_id)
                if queue is not None:
                    queue.put_nowait(event)
            elif isinstance(event, WebTransportStreamDataReceived):
                queue = self.webtransport_streams.get(event.session_id)
                if queue is not None:
                    queue.put_nowait(event)
            elif isinstance(event, DatagramReceived):
                queue = self.webtransport_datagrams.get(event.stream_id)
                if queue is not None:
                    queue.put_nowait(event)

        async def open_webtransport(self, port: int, path: str) -> int:
            session_id = self._quic.get_next_available_stream_id()
            queue = asyncio.Queue()
            self.responses[session_id] = queue
            self.http.send_headers(
                stream_id=session_id,
                headers=[
                    (b":method", b"CONNECT"),
                    (b":protocol", b"webtransport"),
                    (b":scheme", b"https"),
                    (b":authority", f"localhost:{port}".encode()),
                    (b":path", path.encode()),
                ],
                end_stream=False,
            )
            self.transmit()

            status = None
            negotiated_draft = None
            try:
                while status is None:
                    event = await asyncio.wait_for(queue.get(), timeout=10)
                    if isinstance(event, HeadersReceived):
                        for name, value in event.headers:
                            if name == b":status":
                                status = int(value)
                            elif name == b"sec-webtransport-http3-draft":
                                negotiated_draft = value
                if status != 200:
                    raise AssertionError(f"WebTransport CONNECT returned HTTP {status}")
                if negotiated_draft != b"draft02":
                    raise AssertionError(
                        f"WebTransport draft negotiation failed: {negotiated_draft!r}"
                    )
            finally:
                self.responses.pop(session_id, None)

            self.webtransport_streams[session_id] = asyncio.Queue()
            self.webtransport_datagrams[session_id] = asyncio.Queue()
            return session_id

        async def exercise_webtransport(self, port: int, path: str):
            session_id = await self.open_webtransport(port, path)

            # Ordinary HTTP/3 requests must remain multiplexable on the same
            # QUIC connection after WebTransport CONNECT has been accepted.
            status, body = await self.request(port, "/sync")
            if status != 200 or json.loads(body) != {
                "protocol": "HTTP/3",
                "kind": "sync",
            }:
                raise AssertionError(
                    (
                        "ordinary HTTP/3 request failed during WebTransport: "
                        f"{status}, {body!r}"
                    )
                )

            # Open a client-initiated bidirectional WebTransport stream and
            # verify the Python handler can read, write and finish it.
            stream_id = self.http.create_webtransport_stream(session_id)
            self._quic.send_stream_data(
                stream_id, b"hello over webtransport", end_stream=True
            )
            self.transmit()

            stream_queue = self.webtransport_streams[session_id]
            stream_data = bytearray()
            while True:
                event = await asyncio.wait_for(stream_queue.get(), timeout=10)
                if isinstance(event, WebTransportStreamDataReceived):
                    stream_data.extend(event.data)
                    if event.stream_ended:
                        break
            if bytes(stream_data) != b"HELLO OVER WEBTRANSPORT":
                raise AssertionError(
                    f"unexpected WebTransport stream response: {bytes(stream_data)!r}"
                )

            # Exercise both client-initiated and server-initiated unidirectional
            # streams, in addition to the bidirectional stream above.
            incoming_uni_id = self.http.create_webtransport_stream(
                session_id, is_unidirectional=True
            )
            self._quic.send_stream_data(
                incoming_uni_id, b"hello over unidirectional", end_stream=True
            )
            self.transmit()

            uni_data = bytearray()
            while True:
                event = await asyncio.wait_for(stream_queue.get(), timeout=10)
                if isinstance(event, WebTransportStreamDataReceived):
                    # QUIC stream IDs ending in 0b11 are server-initiated uni streams.
                    if event.stream_id % 4 != 3:
                        continue
                    uni_data.extend(event.data)
                    if event.stream_ended:
                        break
            if bytes(uni_data) != b"HELLO OVER UNIDIRECTIONAL":
                raise AssertionError(
                    f"unexpected WebTransport uni response: {bytes(uni_data)!r}"
                )

            # The session-scoped datagram is unreliable at the QUIC layer.
            self.http.send_datagram(session_id, b"ping")
            self.transmit()
            datagram = await asyncio.wait_for(
                self.webtransport_datagrams[session_id].get(), timeout=10
            )
            if (
                not isinstance(datagram, DatagramReceived)
                or datagram.data != b"echo:ping"
            ):
                raise AssertionError(
                    f"unexpected WebTransport datagram response: {datagram!r}"
                )

            self.webtransport_streams.pop(session_id, None)
            self.webtransport_datagrams.pop(session_id, None)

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

    async def exercise_connection(group: str | None):
        configuration = QuicConfiguration(is_client=True, alpn_protocols=H3_ALPN)
        configuration.max_datagram_frame_size = 65536
        configuration.verify_mode = ssl.CERT_NONE

        async with connect(
            "127.0.0.1",
            port,
            configuration=configuration,
            create_protocol=protocol,
        ) as client:
            requests = [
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
                    "/echo?value=oversized",
                    method="POST",
                    body=b"x" * 2049,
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
                        b'Content-Disposition: form-data; name="upload"; '
                        b'filename="hello.txt"\r\n'
                        b"Content-Type: text/plain\r\n"
                        b"\r\n"
                        b"hello file\r\n"
                        b"--RobynBoundary--\r\n"
                    ),
                    content_type=b"multipart/form-data; boundary=RobynBoundary",
                ),
                client.request(port, "/stream"),
                client.request(port, "/const"),
            ]
            if group is not None:
                # Two independent HTTP/3 request streams on this one QUIC
                # connection enter the same synchronous Python barrier.
                requests.extend(
                    [
                        client.request(port, f"/parallel-sync?group={group}"),
                        client.request(port, f"/parallel-sync?group={group}"),
                    ]
                )
            requests.append(client.exercise_webtransport(port, "/transport"))
            results = await asyncio.gather(*requests)
            return results[:7], results[7:-1], results[-1]

    # Ten independent QUIC connections exercise connection distribution and
    # keep ten WebTransport sessions active while each connection multiplexes
    # regular request streams. One connection also checks true sync-handler
    # parallelism using two streams that must pass the same Python barrier.
    client_count = max(2, int(os.environ.get("ROBYN_HTTP3_CLIENTS", "10")))
    connections = await asyncio.gather(
        exercise_connection("connection-a"),
        *(exercise_connection(None) for _ in range(client_count - 1)),
    )

    for index, responses in enumerate(connections):
        expected_group = "connection-a" if index == 0 else None
        base_responses, parallel_responses, webtransport_result = responses
        sync_status, sync_body = base_responses[0]
        async_status, async_body = base_responses[1]
        echo_status, echo_body = base_responses[2]
        oversized_status, oversized_body = base_responses[3]
        multipart_status, multipart_response = base_responses[4]
        stream_status, stream_body = base_responses[5]
        const_status, const_body = base_responses[6]

        assert sync_status == 200
        assert json.loads(sync_body) == {"protocol": "HTTP/3", "kind": "sync"}
        assert async_status == 200
        assert json.loads(async_body) == {"protocol": "HTTP/3", "kind": "async"}
        assert echo_status == 200, f"HTTP/3 /echo returned {echo_status}, body={echo_body!r}"
        assert json.loads(echo_body) == {
            "body": "request-body-over-http3",
            "query": "quic",
        }
        assert multipart_status == 200
        assert json.loads(multipart_response) == {
            "username": "robyn",
            "file": "hello file",
        }
        assert oversized_status == 413
        assert oversized_body == b""
        assert stream_status == 200
        assert stream_body == b"robyn-http3-stream"
        assert const_status == 200
        assert const_body == b"robyn-http3-constant"

        if expected_group is None:
            assert parallel_responses == []
        else:
            assert len(parallel_responses) == 2
            assert all(status == 200 for status, _ in parallel_responses)
            parallel_infos = [json.loads(body) for _, body in parallel_responses]
            assert all(info["group"] == expected_group for info in parallel_infos)
            assert all(info["thread_id"] > 0 for info in parallel_infos)
            assert len({info["thread_id"] for info in parallel_infos}) == 2
            if os.environ.get("ROBYN_HTTP3_EXPECT_FREE_THREADED") == "1":
                # The aioquic client may run on standard CPython while this
                # process launches the free-threaded Robyn server.
                assert all(
                    info["gil_disabled_build"] is True for info in parallel_infos
                )
                assert all(info["gil_enabled"] is False for info in parallel_infos)

        assert webtransport_result is None


def test_native_http3_handles_multiplexed_requests_and_streaming():
    client_python = os.environ.get("ROBYN_HTTP3_CLIENT_PYTHON", sys.executable)
    try:
        subprocess.run(
            [client_python, "-c", "import aioquic"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        pytest.skip(
            "aioquic is not installed in the selected HTTP/3 client interpreter"
        )

    repo_root = Path(__file__).resolve().parents[1]
    app_file = Path(__file__).with_name("http3_smoke_app.py")
    port = _free_tcp_udp_port()

    with tempfile.TemporaryDirectory(prefix="robyn-http3-test-") as directory:
        certfile = Path(directory) / "server.crt"
        keyfile = Path(directory) / "server.key"
        _make_certificate(certfile, keyfile)

        env = os.environ.copy()
        env["ROBYN_HTTP3_TEST_PORT"] = str(port)
        # Keep inherited CI/test-shell defaults from overriding the explicit
        # loopback bind below. Robyn intentionally gives ROBYN_HOST precedence.
        env["ROBYN_HOST"] = "127.0.0.1"
        env["ROBYN_PORT"] = str(port)
        env["ROBYN_MAX_PAYLOAD_SIZE"] = "2048"
        env["ROBYN_HTTP3_TEST_CERT"] = str(certfile)
        env["ROBYN_HTTP3_TEST_KEY"] = str(keyfile)
        log_file = tempfile.TemporaryFile(mode="w+t")

        server_python = os.environ.get("ROBYN_HTTP3_SERVER_PYTHON", sys.executable)
        process = subprocess.Popen(
            [server_python, str(app_file)],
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
                    raise AssertionError(
                        f"HTTP/3 test server exited early:\n{log_file.read()}"
                    )
                try:
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}/ready", timeout=1
                    ) as response:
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

            client = subprocess.run(
                [client_python, str(Path(__file__).resolve()), "--client", str(port)],
                cwd=str(repo_root),
                env=env,
                capture_output=True,
                text=True,
                timeout=90,
            )
            if client.returncode != 0:
                log_file.flush()
                log_file.seek(0)
                server_log = log_file.read()
                raise AssertionError(
                    "HTTP/3 client failed:\\n"
                    f"stdout:\\n{client.stdout}\\nstderr:\\n{client.stderr}"
                    f"\\nRobyn server log:\\n{server_log}"
                )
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


if __name__ == "__main__" and len(sys.argv) == 3 and sys.argv[1] == "--client":
    asyncio.run(_exercise_http3(int(sys.argv[2])))
