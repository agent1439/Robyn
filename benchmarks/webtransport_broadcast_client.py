"""aioquic driver for persistent HTTP/3 WebTransport fan-out stress tests."""

from __future__ import annotations

import argparse
import asyncio
import json
import ssl
import time
from typing import Any

from aioquic.asyncio import connect
from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import DataReceived, HeadersReceived, WebTransportStreamDataReceived
from aioquic.quic.configuration import QuicConfiguration


class WebTransportLoadProtocol(QuicConnectionProtocol):
    """HTTP/3 client with an independent receive queue for every WT stream."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic, enable_webtransport=True)
        self.responses: dict[int, asyncio.Queue[Any]] = {}
        self.webtransport_streams: dict[int, asyncio.Queue[Any]] = {}

    def quic_event_received(self, event: Any) -> None:
        for http_event in self.http.handle_event(event):
            if isinstance(http_event, (HeadersReceived, DataReceived)):
                queue = self.responses.get(http_event.stream_id)
                if queue is not None:
                    queue.put_nowait(http_event)
            elif isinstance(http_event, WebTransportStreamDataReceived):
                queue = self.webtransport_streams.get(http_event.stream_id)
                if queue is not None:
                    queue.put_nowait(http_event)

    async def request(self, host: str, port: int, path: str, timeout: float) -> tuple[int, bytes]:
        stream_id = self._quic.get_next_available_stream_id()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        self.responses[stream_id] = queue
        self.http.send_headers(
            stream_id=stream_id,
            headers=[
                (b":method", b"GET"),
                (b":scheme", b"https"),
                (b":authority", f"{host}:{port}".encode("ascii")),
                (b":path", path.encode("ascii")),
            ],
            end_stream=True,
        )
        self.transmit()
        status: int | None = None
        body = bytearray()
        try:
            while True:
                event = await asyncio.wait_for(queue.get(), timeout=timeout)
                if isinstance(event, HeadersReceived):
                    for name, value in event.headers:
                        if name == b":status":
                            status = int(value)
                    if event.stream_ended:
                        return status or 0, bytes(body)
                elif isinstance(event, DataReceived):
                    body.extend(event.data)
                    if event.stream_ended:
                        return status or 0, bytes(body)
        finally:
            self.responses.pop(stream_id, None)

    async def open_webtransport(self, host: str, port: int, path: str, timeout: float) -> int:
        session_id = self._quic.get_next_available_stream_id()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        self.responses[session_id] = queue
        self.http.send_headers(
            stream_id=session_id,
            headers=[
                (b":method", b"CONNECT"),
                (b":protocol", b"webtransport"),
                (b":scheme", b"https"),
                (b":authority", f"{host}:{port}".encode("ascii")),
                (b":path", path.encode("ascii")),
            ],
            end_stream=False,
        )
        self.transmit()
        status: int | None = None
        draft: bytes | None = None
        try:
            while status is None:
                event = await asyncio.wait_for(queue.get(), timeout=timeout)
                if isinstance(event, HeadersReceived):
                    for name, value in event.headers:
                        if name == b":status":
                            status = int(value)
                        elif name == b"sec-webtransport-http3-draft":
                            draft = value
            if status != 200:
                raise RuntimeError(f"WebTransport CONNECT returned HTTP {status}")
            if draft is None:
                raise RuntimeError("server did not negotiate a WebTransport HTTP/3 draft")
        finally:
            self.responses.pop(session_id, None)
        return session_id

    async def open_channel(
        self, session_id: int, client_id: int, channel: int, timeout: float
    ) -> int:
        stream_id = self.http.create_webtransport_stream(session_id)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        self.webtransport_streams[stream_id] = queue
        hello = {"type": "join", "client_id": str(client_id), "channel": channel}
        self._quic.send_stream_data(
            stream_id,
            (json.dumps(hello, separators=(",", ":")) + "\n").encode("utf-8"),
            end_stream=False,
        )
        self.transmit()
        buffer = bytearray()
        try:
            frame = await self.read_frame(stream_id, queue, buffer, timeout)
            if frame.get("type") != "ready":
                raise RuntimeError(
                    f"client {client_id} channel {channel}: unexpected join response {frame}"
                )
        except Exception:
            self.webtransport_streams.pop(stream_id, None)
            raise
        return stream_id

    async def read_frame(
        self, stream_id: int, queue: asyncio.Queue[Any], buffer: bytearray, timeout: float
    ) -> dict[str, Any]:
        while True:
            newline = buffer.find(b"\n")
            if newline >= 0:
                line = bytes(buffer[:newline])
                del buffer[: newline + 1]
                if not line:
                    continue
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise RuntimeError(f"stream {stream_id}: expected a JSON object")
                return value
            event = await asyncio.wait_for(queue.get(), timeout=timeout)
            if not isinstance(event, WebTransportStreamDataReceived):
                continue
            if event.data:
                buffer.extend(event.data)
            if event.stream_ended and b"\n" not in buffer:
                raise RuntimeError(f"WebTransport stream {stream_id} closed unexpectedly")

    async def receive_round(
        self,
        stream_id: int,
        round_index: int,
        expected_count: int,
        timeout: float,
        buffer: bytearray,
        pending: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        queue = self.webtransport_streams[stream_id]
        messages = []
        remaining = []
        for message in pending:
            if int(message.get("round", -1)) == round_index:
                messages.append(message)
            elif int(message.get("round", -1)) > round_index:
                remaining.append(message)
            else:
                raise RuntimeError(
                    f"stream {stream_id}: stale message from round {message.get('round')}"
                )
        pending[:] = remaining

        while len(messages) < expected_count:
            message = await self.read_frame(stream_id, queue, buffer, timeout)
            message_round = int(message.get("round", -1))
            if message_round == round_index:
                messages.append(message)
            elif message_round > round_index:
                # A faster peer may already have progressed to the next round.
                # Preserve these frames instead of consuming them prematurely.
                pending.append(message)
            else:
                raise RuntimeError(
                    f"stream {stream_id}: stale message from round {message_round}"
                )
        return messages


def percentile(values: list[float], percentile_value: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * percentile_value)))
    return ordered[index]


def validate_round(
    client_id: int,
    round_index: int,
    streams: int,
    clients: int,
    messages_per_client: int,
    payload_bytes: int,
    received_by_channel: list[list[dict[str, Any]]],
) -> int:
    verified = 0
    for channel, messages in enumerate(received_by_channel):
        expected_ids = {
            f"{round_index}:{sender}:{message_index}"
            for sender in range(clients)
            if sender != client_id
            for message_index in range(messages_per_client)
            if message_index % streams == channel
        }
        received_ids = [str(message.get("message_id")) for message in messages]
        if len(received_ids) != len(expected_ids):
            raise RuntimeError(
                f"client {client_id} round {round_index} channel {channel}: "
                f"received {len(received_ids)}, expected {len(expected_ids)}"
            )
        if len(received_ids) != len(set(received_ids)):
            raise RuntimeError(
                f"client {client_id} round {round_index} channel {channel}: duplicates"
            )
        if set(received_ids) != expected_ids:
            missing = sorted(expected_ids - set(received_ids))[:5]
            unexpected = sorted(set(received_ids) - expected_ids)[:5]
            raise RuntimeError(
                f"client {client_id} round {round_index} channel {channel}: "
                f"missing={missing}, unexpected={unexpected}"
            )

        expected_payload = "x" * payload_bytes
        by_sender: dict[str, list[int]] = {}
        for message in messages:
            if message.get("round") != round_index or message.get("channel") != channel:
                raise RuntimeError(f"client {client_id} received a message on the wrong round/channel")
            if message.get("payload") != expected_payload:
                raise RuntimeError(f"client {client_id} received corrupted payload")
            sender = str(message.get("sender"))
            message_index = int(str(message["message_id"]).rsplit(":", 1)[1])
            by_sender.setdefault(sender, []).append(message_index)
            if int(message.get("sequence", 0)) <= 0:
                raise RuntimeError("server sequence number must be positive")

        for sender, indexes in by_sender.items():
            if indexes != sorted(indexes):
                raise RuntimeError(
                    f"client {client_id} channel {channel}: sender {sender} out of order"
                )
        verified += len(messages)
    return verified


async def run_client(
    client_id: int,
    args: argparse.Namespace,
    all_clients_ready: asyncio.Event,
    ready_count: list[int],
    workload_started_at: list[float | None],
) -> dict[str, Any]:
    configuration = QuicConfiguration(is_client=True, alpn_protocols=H3_ALPN)
    configuration.max_datagram_frame_size = 65536
    configuration.verify_mode = ssl.CERT_NONE

    async with connect(
        args.host,
        args.port,
        configuration=configuration,
        create_protocol=WebTransportLoadProtocol,
    ) as client:
        session_id = await client.open_webtransport(args.host, args.port, "/mesh", args.timeout)
        stream_ids = await asyncio.gather(
            *(
                client.open_channel(session_id, client_id, channel, args.timeout)
                for channel in range(args.streams)
            )
        )

        # A small ordinary HTTP/3 request synchronizes the start while the
        # long-lived WebTransport session and its streams remain active.
        while True:
            status, body = await client.request(
                args.host, args.port, "/mesh/ready", args.timeout
            )
            if status != 200:
                raise RuntimeError(f"/mesh/ready returned HTTP {status}: {body!r}")
            if json.loads(body).get("ready") is True:
                break
            await asyncio.sleep(args.poll_interval)

        ready_count[0] += 1
        if ready_count[0] == args.clients:
            workload_started_at[0] = time.perf_counter()
            all_clients_ready.set()
        await asyncio.wait_for(all_clients_ready.wait(), timeout=args.timeout)

        delivery_latencies: list[float] = []
        verified_messages = 0
        published_messages = 0
        # Keep parser buffers and future-round frames across rounds. A fast peer
        # can publish round N+1 while this client is still draining round N.
        stream_buffers = {stream_id: bytearray() for stream_id in stream_ids}
        pending_by_stream = {stream_id: [] for stream_id in stream_ids}

        for round_index in range(args.rounds):
            round_started = time.perf_counter()
            sent_per_channel = [0] * args.streams
            for message_index in range(args.messages):
                channel = message_index % args.streams
                frame = {
                    "type": "publish",
                    "client_id": str(client_id),
                    "round": round_index,
                    "message_id": f"{round_index}:{client_id}:{message_index}",
                    "channel": channel,
                    "payload": "x" * args.payload_bytes,
                }
                encoded = (json.dumps(frame, separators=(",", ":")) + "\n").encode("utf-8")
                client._quic.send_stream_data(stream_ids[channel], encoded, end_stream=False)
                sent_per_channel[channel] += 1
                published_messages += 1
            client.transmit()

            received_by_channel = await asyncio.gather(
                *(
                    client.receive_round(
                        stream_id,
                        round_index,
                        (args.clients - 1) * sent_per_channel[channel],
                        args.timeout,
                        stream_buffers[stream_id],
                        pending_by_stream[stream_id],
                    )
                    for channel, stream_id in enumerate(stream_ids)
                )
            )
            verified_messages += validate_round(
                client_id,
                round_index,
                args.streams,
                args.clients,
                args.messages,
                args.payload_bytes,
                received_by_channel,
            )
            delivery_latencies.append(time.perf_counter() - round_started)

        server_stats = None
        if client_id == 0:
            status, body = await client.request(args.host, args.port, "/mesh/stats", args.timeout)
            if status != 200:
                raise RuntimeError(f"/mesh/stats returned HTTP {status}: {body!r}")
            server_stats = json.loads(body)
            expected_published = args.clients * args.rounds * args.messages
            expected_deliveries = expected_published * (args.clients - 1)
            expected_bytes = expected_published * args.payload_bytes
            for key, expected in (
                ("published", expected_published),
                ("deliveries", expected_deliveries),
                ("payload_bytes", expected_bytes),
            ):
                if server_stats.get(key) != expected:
                    raise RuntimeError(
                        f"server {key}={server_stats.get(key)}, expected {expected}"
                    )

        return {
            "client_id": client_id,
            "quic_connections": 1,
            "webtransport_streams": len(stream_ids),
            "published": published_messages,
            "received_and_verified": verified_messages,
            "delivery_latencies_s": delivery_latencies,
            "server_stats": server_stats,
        }


async def run(args: argparse.Namespace) -> dict[str, Any]:
    all_clients_ready = asyncio.Event()
    ready_count = [0]
    workload_started_at: list[float | None] = [None]
    clients = await asyncio.gather(
        *(
            run_client(client_id, args, all_clients_ready, ready_count, workload_started_at)
            for client_id in range(args.clients)
        )
    )
    if workload_started_at[0] is None:
        raise RuntimeError("clients did not reach the synchronized start barrier")

    elapsed = time.perf_counter() - workload_started_at[0]
    latencies = [
        latency
        for client in clients
        for latency in client["delivery_latencies_s"]
    ]
    total_published = args.clients * args.rounds * args.messages
    total_deliveries = total_published * (args.clients - 1)
    server_stats = next(
        (client["server_stats"] for client in clients if client["server_stats"] is not None),
        None,
    )
    if server_stats is None:
        raise RuntimeError("client 0 did not return server statistics")

    return {
        "protocol": "WebTransport over HTTP/3 over QUIC",
        "clients": args.clients,
        "quic_connections": args.clients,
        "webtransport_sessions": args.clients,
        "bidirectional_streams": args.clients * args.streams,
        "streams_per_client": args.streams,
        "rounds": args.rounds,
        "messages_per_client_per_round": args.messages,
        "payload_bytes_per_message": args.payload_bytes,
        "published_messages": total_published,
        "verified_fanout_deliveries": total_deliveries,
        "elapsed_seconds": elapsed,
        "messages_published_per_second": total_published / elapsed if elapsed else 0.0,
        "fanout_deliveries_per_second": total_deliveries / elapsed if elapsed else 0.0,
        "round_delivery_latency_ms": {
            "p50": percentile(latencies, 0.50) * 1000,
            "p95": percentile(latencies, 0.95) * 1000,
            "max": max(latencies, default=0.0) * 1000,
        },
        "server_stats": server_stats,
        "clients_verified": len(clients),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18444)
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--streams", type=int, default=2)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--messages", type=int, default=12)
    parser.add_argument("--payload-bytes", type=int, default=256)
    parser.add_argument("--poll-interval", type=float, default=0.02)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()
    if (
        args.clients < 2 or args.streams < 1 or args.rounds < 1
        or args.messages < 1 or args.payload_bytes < 0
        or args.poll_interval <= 0 or args.timeout <= 0
    ):
        parser.error(
            "clients >= 2; streams, rounds, messages, poll-interval and timeout "
            "must be positive; payload-bytes must be >= 0"
        )
    return args


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run(parse_args())), indent=2, sort_keys=True))
