"""Persistent multi-client WebTransport fan-out workload for Robyn."""

from __future__ import annotations

import asyncio
import json
import os
import threading
from typing import Any

from robyn import Robyn, WebTransportSession, WebTransportStream

HOST = os.getenv("ROBYN_STRESS_HOST", "127.0.0.1")
PORT = int(os.getenv("ROBYN_STRESS_PORT", "18444"))
CLIENTS = max(2, int(os.getenv("ROBYN_STRESS_CLIENTS", "10")))
STREAMS_PER_CLIENT = max(1, int(os.getenv("ROBYN_STRESS_STREAMS", "2")))
WORKERS = max(1, int(os.getenv("ROBYN_STRESS_WORKERS", "4")))
MAX_FRAME_BYTES = 1024 * 1024


class BroadcastHub:
    """Thread-safe stream registry and fan-out counters."""

    def __init__(self, clients: int, streams_per_client: int) -> None:
        self.clients = clients
        self.streams_per_client = streams_per_client
        self._lock = threading.Lock()
        self._writers: dict[str, dict[int, WebTransportStream]] = {}
        self._sequence = 0
        self._published = 0
        self._deliveries = 0
        self._payload_bytes = 0
        self._active_streams = 0
        self._peak_active_streams = 0
        self._writes_in_flight = 0
        self._peak_writes_in_flight = 0

    def register(self, client_id: str, channel: int, writer: WebTransportStream) -> None:
        if not client_id.isdigit() or not 0 <= int(client_id) < self.clients:
            raise ValueError(f"unknown client_id: {client_id}")
        if not 0 <= channel < self.streams_per_client:
            raise ValueError(f"invalid channel: {channel}")
        with self._lock:
            channels = self._writers.setdefault(client_id, {})
            if channel in channels:
                raise ValueError(f"duplicate stream registration for client {client_id}, channel {channel}")
            channels[channel] = writer
            self._active_streams += 1
            self._peak_active_streams = max(self._peak_active_streams, self._active_streams)

    def unregister(self, client_id: str, channel: int, writer: WebTransportStream) -> None:
        with self._lock:
            channels = self._writers.get(client_id)
            if channels is None or channels.get(channel) is not writer:
                return
            del channels[channel]
            if not channels:
                del self._writers[client_id]
            self._active_streams = max(0, self._active_streams - 1)

    def ready(self) -> bool:
        with self._lock:
            return all(
                len(self._writers.get(str(client_id), {})) == self.streams_per_client
                for client_id in range(self.clients)
            )

    async def publish(self, sender: str, channel: int, message: dict[str, Any]) -> None:
        payload = str(message["payload"])
        with self._lock:
            self._sequence += 1
            sequence = self._sequence
            recipients = [
                channels[channel]
                for client_id, channels in self._writers.items()
                if client_id != sender and channel in channels
            ]
            self._published += 1
            self._payload_bytes += len(payload.encode("utf-8"))
            self._writes_in_flight += len(recipients)
            self._peak_writes_in_flight = max(self._peak_writes_in_flight, self._writes_in_flight)

        event = {
            "sequence": sequence,
            "sender": sender,
            "round": int(message["round"]),
            "message_id": str(message["message_id"]),
            "channel": channel,
            "payload": payload,
        }
        frame = (json.dumps(event, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            # One independent stream per channel keeps per-channel ordering
            # local. The stream wrapper serializes concurrent writes safely.
            await asyncio.gather(*(writer.write(frame) for writer in recipients))
        except Exception:
            raise
        else:
            with self._lock:
                self._deliveries += len(recipients)
        finally:
            with self._lock:
                self._writes_in_flight = max(0, self._writes_in_flight - len(recipients))

    def stats(self) -> dict[str, Any]:
        with self._lock:
            connected_clients = sum(
                1
                for client_id in range(self.clients)
                if len(self._writers.get(str(client_id), {})) == self.streams_per_client
            )
            return {
                "target_clients": self.clients,
                "connected_clients": connected_clients,
                "active_streams": self._active_streams,
                "target_streams": self.clients * self.streams_per_client,
                "peak_active_streams": self._peak_active_streams,
                "published": self._published,
                "deliveries": self._deliveries,
                "payload_bytes": self._payload_bytes,
                "writes_in_flight": self._writes_in_flight,
                "peak_writes_in_flight": self._peak_writes_in_flight,
            }


hub = BroadcastHub(CLIENTS, STREAMS_PER_CLIENT)
app = Robyn(__file__)


@app.get("/ready", const=True)
def ready():
    return {"ready": True, "clients": CLIENTS}


@app.get("/mesh/ready")
def mesh_ready():
    stats = hub.stats()
    stats["ready"] = hub.ready()
    return stats


@app.get("/mesh/stats")
def mesh_stats():
    return hub.stats()


async def _serve_stream(stream: WebTransportStream) -> None:
    client_id: str | None = None
    channel: int | None = None
    registered = False
    buffer = bytearray()

    try:
        # The first newline-delimited frame registers this channel. All later
        # frames are pushed to the same channel on every other client.
        while True:
            chunk = await stream.read()
            if not chunk:
                return
            buffer.extend(chunk)
            if len(buffer) > MAX_FRAME_BYTES and b"\n" not in buffer:
                raise ValueError("incoming WebTransport frame exceeds the configured limit")

            while b"\n" in buffer:
                line, _, remainder = buffer.partition(b"\n")
                buffer = bytearray(remainder)
                if not line:
                    continue
                if len(line) > MAX_FRAME_BYTES:
                    raise ValueError("incoming WebTransport frame exceeds the configured limit")
                message = json.loads(line)

                if not registered:
                    if message.get("type") != "join":
                        raise ValueError("first WebTransport frame must be a join")
                    client_id = str(message["client_id"])
                    channel = int(message["channel"])
                    hub.register(client_id, channel, stream)
                    registered = True
                    await stream.write(b'{"type":"ready"}\n')
                    continue

                if message.get("type") != "publish":
                    raise ValueError("unknown WebTransport message type")
                if str(message.get("client_id")) != client_id:
                    raise ValueError("client_id changed within a WebTransport stream")
                if int(message.get("channel", -1)) != channel:
                    raise ValueError("channel changed within a WebTransport stream")
                await hub.publish(client_id, channel, message)
    finally:
        if registered and client_id is not None and channel is not None:
            hub.unregister(client_id, channel, stream)


@app.web_transport("/mesh")
async def mesh(session: WebTransportSession):
    # One session per client, with several concurrently active bidirectional
    # streams. The session handler lives until the streams close.
    streams = [await session.accept_bi() for _ in range(STREAMS_PER_CLIENT)]
    await asyncio.gather(*(_serve_stream(stream) for stream in streams))


if __name__ == "__main__":
    app.start(
        host=HOST,
        port=PORT,
        _check_port=False,
        http3=True,
        http3_port=PORT,
        http3_workers=WORKERS,
        certfile=os.environ["ROBYN_STRESS_CERTFILE"],
        keyfile=os.environ["ROBYN_STRESS_KEYFILE"],
    )
