"""aioquic load client for Robyn's ten-client HTTP/3 fan-out workload."""

from __future__ import annotations

import argparse
import asyncio
import json
import ssl
import time
from typing import Any
from urllib.parse import urlencode

from aioquic.asyncio import connect
from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.h3.connection import H3_ALPN, H3Connection
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration


class Http3LoadProtocol(QuicConnectionProtocol):
    """Minimal HTTP/3 client with a response queue per request stream."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.responses: dict[int, asyncio.Queue[Any]] = {}

    def quic_event_received(self, event: Any) -> None:
        for http_event in self.http.handle_event(event):
            if isinstance(http_event, (HeadersReceived, DataReceived)):
                queue = self.responses.get(http_event.stream_id)
                if queue is not None:
                    queue.put_nowait(http_event)

    async def request(
        self,
        host: str,
        port: int,
        path: str,
        method: str = "GET",
        body: bytes = b"",
        timeout: float = 20.0,
    ) -> tuple[int, bytes]:
        stream_id = self._quic.get_next_available_stream_id()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        self.responses[stream_id] = queue
        headers = [
            (b":method", method.encode("ascii")),
            (b":scheme", b"https"),
            (b":authority", f"{host}:{port}".encode("ascii")),
            (b":path", path.encode("ascii")),
        ]
        if body:
            headers.extend(
                [
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"content-type", b"application/json"),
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

        status: int | None = None
        response_body = bytearray()
        try:
            while True:
                event = await asyncio.wait_for(queue.get(), timeout=timeout)
                if isinstance(event, HeadersReceived):
                    for name, value in event.headers:
                        if name == b":status":
                            status = int(value)
                    if event.stream_ended:
                        return status or 0, bytes(response_body)
                elif isinstance(event, DataReceived):
                    response_body.extend(event.data)
                    if event.stream_ended:
                        return status or 0, bytes(response_body)
        finally:
            self.responses.pop(stream_id, None)


def percentile(values: list[float], percentile_value: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * percentile_value)))
    return ordered[index]


def decode_json(body: bytes, context: str) -> dict[str, Any]:
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RuntimeError(f"{context}: response was not valid JSON: {body[:200]!r}") from error
    if not isinstance(value, dict):
        raise RuntimeError(f"{context}: expected a JSON object, got {type(value).__name__}")
    return value


async def run_client(
    client_id: int,
    *,
    host: str,
    port: int,
    clients: int,
    messages_per_client: int,
    payload_bytes: int,
    timeout: float,
) -> dict[str, Any]:
    configuration = QuicConfiguration(is_client=True, alpn_protocols=H3_ALPN)
    configuration.max_datagram_frame_size = 65536
    configuration.verify_mode = ssl.CERT_NONE

    async with connect(
        host,
        port,
        configuration=configuration,
        create_protocol=Http3LoadProtocol,
    ) as client:

        async def publish(message_index: int) -> tuple[float, dict[str, Any]]:
            message_id = f"{client_id}:{message_index}"
            payload = (
                f"client={client_id};message={message_index};"
                + ("x" * payload_bytes)
            )
            request_body = json.dumps(
                {
                    "client_id": str(client_id),
                    "message_id": message_id,
                    "payload": payload,
                },
                separators=(",", ":"),
            ).encode("utf-8")
            started = time.perf_counter()
            status, body = await client.request(
                host,
                port,
                "/mesh/publish",
                method="POST",
                body=request_body,
                timeout=timeout,
            )
            elapsed = time.perf_counter() - started
            if status != 200:
                raise RuntimeError(
                    f"client {client_id} publish {message_id} returned HTTP {status}: {body!r}"
                )
            result = decode_json(body, f"client {client_id} publish {message_id}")
            if result.get("accepted") is not True or result.get("recipients") != clients - 1:
                raise RuntimeError(f"client {client_id} publish acknowledgement mismatch: {result}")
            return elapsed, result

        # All message POSTs from this client share one QUIC connection but
        # use independent HTTP/3 request streams.
        publish_results = await asyncio.gather(
            *(publish(index) for index in range(messages_per_client))
        )

        started = time.perf_counter()
        status, body = await client.request(
            host,
            port,
            f"/mesh/inbox?{urlencode({'client_id': str(client_id)})}",
            timeout=timeout,
        )
        inbox_latency = time.perf_counter() - started
        if status != 200:
            raise RuntimeError(f"client {client_id} inbox returned HTTP {status}: {body!r}")
        result = decode_json(body, f"client {client_id} inbox")
        messages = result.get("messages")
        if not isinstance(messages, list):
            raise RuntimeError(f"client {client_id} inbox did not return a message list")

        expected_payloads = {
            f"{sender}:{message_index}": (
                f"client={sender};message={message_index};" + ("x" * payload_bytes)
            )
            for sender in range(clients)
            if sender != client_id
            for message_index in range(messages_per_client)
        }
        received_ids = [str(message.get("message_id")) for message in messages]
        if len(received_ids) != len(expected_payloads):
            raise RuntimeError(
                f"client {client_id} received {len(received_ids)} messages; expected {len(expected_payloads)}"
            )
        if set(received_ids) != set(expected_payloads):
            missing = sorted(set(expected_payloads) - set(received_ids))[:5]
            unexpected = sorted(set(received_ids) - set(expected_payloads))[:5]
            raise RuntimeError(
                f"client {client_id} inbox mismatch; missing={missing}, unexpected={unexpected}"
            )
        if len(received_ids) != len(set(received_ids)):
            raise RuntimeError(f"client {client_id} received duplicate messages")
        for message in messages:
            message_id = str(message.get("message_id"))
            if message.get("payload") != expected_payloads[message_id]:
                raise RuntimeError(f"client {client_id} received corrupted payload for {message_id}")

        return {
            "client_id": client_id,
            "published": len(publish_results),
            "received": len(messages),
            "publish_latencies_s": [elapsed for elapsed, _ in publish_results],
            "inbox_latency_s": inbox_latency,
        }


async def run(args: argparse.Namespace) -> dict[str, Any]:
    started = time.perf_counter()
    clients = await asyncio.gather(
        *(
            run_client(
                client_id,
                host=args.host,
                port=args.port,
                clients=args.clients,
                messages_per_client=args.messages,
                payload_bytes=args.payload_bytes,
                timeout=args.timeout,
            )
            for client_id in range(args.clients)
        )
    )
    elapsed = time.perf_counter() - started

    latencies = [
        latency
        for client in clients
        for latency in client["publish_latencies_s"]
    ]
    total_published = args.clients * args.messages
    total_deliveries = total_published * (args.clients - 1)
    total_requests = total_published + args.clients
    return {
        "protocol": "HTTP/3 over QUIC",
        "clients": args.clients,
        "quic_connections": args.clients,
        "messages_per_client": args.messages,
        "payload_bytes": args.payload_bytes,
        "http3_publish_streams": total_published,
        "http3_inbox_streams": args.clients,
        "total_http3_requests": total_requests,
        "broadcast_deliveries_verified": total_deliveries,
        "elapsed_seconds": elapsed,
        "requests_per_second": total_requests / elapsed if elapsed else 0.0,
        "messages_published_per_second": total_published / elapsed if elapsed else 0.0,
        "deliveries_per_second": total_deliveries / elapsed if elapsed else 0.0,
        "publish_latency_ms": {
            "p50": percentile(latencies, 0.50) * 1000,
            "p95": percentile(latencies, 0.95) * 1000,
            "max": max(latencies, default=0.0) * 1000,
        },
        "clients_verified": len(clients),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18443)
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--messages", type=int, default=12, help="messages per client")
    parser.add_argument("--payload-bytes", type=int, default=256)
    parser.add_argument("--timeout", type=float, default=20.0)
    args = parser.parse_args()
    if args.clients < 2 or args.messages < 1 or args.payload_bytes < 0:
        parser.error("clients must be >= 2, messages must be >= 1, payload-bytes must be >= 0")
    return args


if __name__ == "__main__":
    result = asyncio.run(run(parse_args()))
    print(json.dumps(result, indent=2, sort_keys=True))
