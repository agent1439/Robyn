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
    rounds: int,
    in_flight_per_client: int,
    timeout: float,
    connected_event: asyncio.Event,
    connected_count: list[int],
    workload_started_at: list[float | None],
    publish_barriers: list[asyncio.Event],
    publish_counts: list[int],
    drain_barriers: list[asyncio.Event],
    drain_counts: list[int],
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
        # Start the timed section only after every client has established its
        # own long-lived QUIC connection. This excludes connection setup from
        # the request/dispatch throughput measurement.
        connected_count[0] += 1
        if connected_count[0] == clients:
            workload_started_at[0] = time.perf_counter()
            connected_event.set()
        await asyncio.wait_for(connected_event.wait(), timeout=timeout)

        publish_limiter = asyncio.Semaphore(in_flight_per_client)
        publish_latencies: list[float] = []
        inbox_latencies: list[float] = []

        for round_index in range(rounds):
            async def publish(message_index: int) -> float:
                message_id = f"{round_index}:{client_id}:{message_index}"
                request_body = json.dumps(
                    {
                        "client_id": str(client_id),
                        "round": round_index,
                        "message_id": message_id,
                        "payload": "x" * payload_bytes,
                    },
                    separators=(",", ":"),
                ).encode("utf-8")

                async with publish_limiter:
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
                        f"client {client_id} round {round_index} publish "
                        f"{message_id} returned HTTP {status}: {body!r}"
                    )
                result = decode_json(body, f"client {client_id} publish {message_id}")
                if result.get("accepted") is not True or result.get("recipients") != clients - 1:
                    raise RuntimeError(
                        f"client {client_id} round {round_index} publish "
                        f"acknowledgement mismatch: {result}"
                    )
                return elapsed

            # These requests share one QUIC connection. Each POST uses a
            # distinct HTTP/3 request stream; the semaphore bounds per-client
            # in-flight work without serializing the whole connection.
            round_publish_latencies = await asyncio.gather(
                *(publish(index) for index in range(messages_per_client))
            )
            publish_latencies.extend(round_publish_latencies)

            # Barrier 1: every participant must finish publishing before any
            # participant drains its inbox. Without it, fast clients can read
            # before slower clients have published, making the test flaky.
            publish_counts[round_index] += 1
            if publish_counts[round_index] == clients:
                publish_barriers[round_index].set()
            await asyncio.wait_for(publish_barriers[round_index].wait(), timeout=timeout)

            started = time.perf_counter()
            status, body = await client.request(
                host,
                port,
                f"/mesh/inbox?{urlencode({'client_id': str(client_id)})}",
                timeout=timeout,
            )
            inbox_latencies.append(time.perf_counter() - started)
            if status != 200:
                raise RuntimeError(
                    f"client {client_id} round {round_index} inbox "
                    f"returned HTTP {status}: {body!r}"
                )

            result = decode_json(body, f"client {client_id} round {round_index} inbox")
            messages = result.get("messages")
            if not isinstance(messages, list):
                raise RuntimeError(
                    f"client {client_id} round {round_index} inbox did not return a message list"
                )

            expected_payloads = {
                f"{round_index}:{sender}:{message_index}": "x" * payload_bytes
                for sender in range(clients)
                if sender != client_id
                for message_index in range(messages_per_client)
            }
            received_ids = [str(message.get("message_id")) for message in messages]
            if len(received_ids) != len(expected_payloads):
                raise RuntimeError(
                    f"client {client_id} round {round_index} received "
                    f"{len(received_ids)} messages; expected {len(expected_payloads)}"
                )
            if len(received_ids) != len(set(received_ids)):
                raise RuntimeError(
                    f"client {client_id} round {round_index} received duplicate messages"
                )
            if set(received_ids) != set(expected_payloads):
                missing = sorted(set(expected_payloads) - set(received_ids))[:5]
                unexpected = sorted(set(received_ids) - set(expected_payloads))[:5]
                raise RuntimeError(
                    f"client {client_id} round {round_index} inbox mismatch; "
                    f"missing={missing}, unexpected={unexpected}"
                )

            sequences = [int(message.get("sequence", -1)) for message in messages]
            if any(sequence < 1 for sequence in sequences) or sequences != sorted(sequences):
                raise RuntimeError(
                    f"client {client_id} round {round_index} received out-of-order "
                    f"broadcast sequence numbers: {sequences[:10]}"
                )

            for message in messages:
                message_id = str(message.get("message_id"))
                if message.get("round") != round_index:
                    raise RuntimeError(
                        f"client {client_id} round {round_index} received a message "
                        f"from round {message.get('round')}"
                    )
                if message.get("payload") != expected_payloads[message_id]:
                    raise RuntimeError(
                        f"client {client_id} received corrupted payload for {message_id}"
                    )

            # Barrier 2 prevents a fast client from publishing round N+1 while
            # another client is still draining round N. The inbox therefore
            # represents one complete, unambiguous exchange in every round.
            drain_counts[round_index] += 1
            if drain_counts[round_index] == clients:
                drain_barriers[round_index].set()
            await asyncio.wait_for(drain_barriers[round_index].wait(), timeout=timeout)

        server_stats = None
        if client_id == 0:
            status, body = await client.request(host, port, "/mesh/stats", timeout=timeout)
            if status != 200:
                raise RuntimeError(f"server stats returned HTTP {status}: {body!r}")
            server_stats = decode_json(body, "server stats")

            expected_published = clients * rounds * messages_per_client
            expected_deliveries = expected_published * (clients - 1)
            expected_payload_bytes = expected_published * payload_bytes
            if server_stats.get("published") != expected_published:
                raise RuntimeError(
                    f"server counted {server_stats.get('published')} publishes; "
                    f"expected {expected_published}"
                )
            if server_stats.get("deliveries") != expected_deliveries:
                raise RuntimeError(
                    f"server counted {server_stats.get('deliveries')} deliveries; "
                    f"expected {expected_deliveries}"
                )
            if server_stats.get("payload_bytes") != expected_payload_bytes:
                raise RuntimeError(
                    f"server counted {server_stats.get('payload_bytes')} payload bytes; "
                    f"expected {expected_payload_bytes}"
                )
            if server_stats.get("pending_total") != 0:
                raise RuntimeError(
                    f"server retained {server_stats.get('pending_total')} pending messages"
                )

        return {
            "client_id": client_id,
            "published": rounds * messages_per_client,
            "received": rounds * (clients - 1) * messages_per_client,
            "publish_latencies_s": publish_latencies,
            "inbox_latencies_s": inbox_latencies,
            "server_stats": server_stats,
        }


async def run(args: argparse.Namespace) -> dict[str, Any]:
    connected_event = asyncio.Event()
    connected_count = [0]
    workload_started_at: list[float | None] = [None]
    publish_barriers = [asyncio.Event() for _ in range(args.rounds)]
    publish_counts = [0 for _ in range(args.rounds)]
    drain_barriers = [asyncio.Event() for _ in range(args.rounds)]
    drain_counts = [0 for _ in range(args.rounds)]

    clients = await asyncio.gather(
        *(
            run_client(
                client_id,
                host=args.host,
                port=args.port,
                clients=args.clients,
                messages_per_client=args.messages,
                payload_bytes=args.payload_bytes,
                rounds=args.rounds,
                in_flight_per_client=args.in_flight_per_client,
                timeout=args.timeout,
                connected_event=connected_event,
                connected_count=connected_count,
                workload_started_at=workload_started_at,
                publish_barriers=publish_barriers,
                publish_counts=publish_counts,
                drain_barriers=drain_barriers,
                drain_counts=drain_counts,
            )
            for client_id in range(args.clients)
        )
    )
    if workload_started_at[0] is None:
        raise RuntimeError("no client reached the connected barrier")
    elapsed = time.perf_counter() - workload_started_at[0]

    publish_latencies = [
        latency
        for client in clients
        for latency in client["publish_latencies_s"]
    ]
    inbox_latencies = [
        latency
        for client in clients
        for latency in client["inbox_latencies_s"]
    ]
    total_published = args.clients * args.rounds * args.messages
    total_deliveries = total_published * (args.clients - 1)
    total_requests = total_published + (args.clients * args.rounds) + 1
    server_stats = next(
        (client["server_stats"] for client in clients if client["server_stats"] is not None),
        None,
    )
    if server_stats is None:
        raise RuntimeError("client 0 did not return final server statistics")

    return {
        "protocol": "HTTP/3 over QUIC",
        "clients": args.clients,
        "quic_connections": args.clients,
        "messages_per_client_per_round": args.messages,
        "rounds": args.rounds,
        "payload_bytes": args.payload_bytes,
        "max_in_flight_publish_streams_per_client": args.in_flight_per_client,
        "http3_publish_streams": total_published,
        "http3_inbox_streams": args.clients * args.rounds,
        "http3_stats_streams": 1,
        "total_http3_requests": total_requests,
        "broadcast_deliveries_verified": total_deliveries,
        "elapsed_seconds": elapsed,
        "requests_per_second": total_requests / elapsed if elapsed else 0.0,
        "messages_published_per_second": total_published / elapsed if elapsed else 0.0,
        "deliveries_per_second": total_deliveries / elapsed if elapsed else 0.0,
        "publish_latency_ms": {
            "p50": percentile(publish_latencies, 0.50) * 1000,
            "p95": percentile(publish_latencies, 0.95) * 1000,
            "max": max(publish_latencies, default=0.0) * 1000,
        },
        "inbox_latency_ms": {
            "p50": percentile(inbox_latencies, 0.50) * 1000,
            "p95": percentile(inbox_latencies, 0.95) * 1000,
            "max": max(inbox_latencies, default=0.0) * 1000,
        },
        "server_stats": server_stats,
        "clients_verified": len(clients),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18443)
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--messages", type=int, default=12, help="messages per client per round")
    parser.add_argument("--rounds", type=int, default=5, help="synchronized chat rounds")
    parser.add_argument(
        "--payload-bytes",
        type=int,
        default=256,
        help="exact application payload size per message",
    )
    parser.add_argument(
        "--in-flight-per-client",
        type=int,
        default=8,
        help="maximum simultaneous HTTP/3 publish streams per client",
    )
    parser.add_argument("--timeout", type=float, default=20.0)
    args = parser.parse_args()
    if (
        args.clients < 2
        or args.messages < 1
        or args.rounds < 1
        or args.payload_bytes < 0
        or args.in_flight_per_client < 1
        or args.timeout <= 0
    ):
        parser.error(
            "clients must be >= 2; messages, rounds, in-flight-per-client and "
            "timeout must be positive; payload-bytes must be >= 0"
        )
    return args


if __name__ == "__main__":
    result = asyncio.run(run(parse_args()))
    print(json.dumps(result, indent=2, sort_keys=True))
