"""Ten-client HTTP/3 message-broadcast application for Robyn stress tests.

Each client keeps one QUIC connection open and multiplexes multiple POST
requests over it. Every accepted message is copied into every other client's
in-memory inbox, so the load exercises request-stream scheduling and
shared application-state contention.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any

from robyn import Robyn

HOST = os.getenv("ROBYN_STRESS_HOST", "127.0.0.1")
PORT = int(os.getenv("ROBYN_STRESS_PORT", "18443"))
CLIENTS = max(2, int(os.getenv("ROBYN_STRESS_CLIENTS", "10")))
WORKERS = max(1, int(os.getenv("ROBYN_STRESS_WORKERS", "4")))


class BroadcastHub:
    """Thread-safe fan-out store for the duration of a stress run."""

    def __init__(self, client_count: int) -> None:
        self._client_ids = tuple(str(index) for index in range(client_count))
        self._inboxes: dict[str, list[dict[str, Any]]] = {
            client_id: [] for client_id in self._client_ids
        }
        self._lock = threading.Lock()
        self._sequence = 0
        self._published = 0
        self._deliveries = 0
        self._payload_bytes = 0
        self._high_water_by_client = {client_id: 0 for client_id in self._client_ids}
        self._peak_pending_total = 0

    def publish(self, message: dict[str, Any]) -> dict[str, Any]:
        sender = str(message["client_id"])
        if sender not in self._inboxes:
            raise ValueError(f"unknown client_id: {sender}")

        message_id = str(message["message_id"])
        round_number = int(message["round"])
        payload = str(message["payload"])
        with self._lock:
            self._sequence += 1
            sequence = self._sequence
            event = {
                "sequence": sequence,
                "round": round_number,
                "sender": sender,
                "message_id": message_id,
                "payload": payload,
            }
            recipients = 0
            for client_id, inbox in self._inboxes.items():
                if client_id != sender:
                    inbox.append(event)
                    self._high_water_by_client[client_id] = max(
                        self._high_water_by_client[client_id], len(inbox)
                    )
                    recipients += 1
            self._published += 1
            self._deliveries += recipients
            self._payload_bytes += len(payload.encode("utf-8"))
            pending_total = sum(len(inbox) for inbox in self._inboxes.values())
            self._peak_pending_total = max(self._peak_pending_total, pending_total)

        return {"accepted": True, "sequence": sequence, "recipients": recipients}

    def drain(self, client_id: str) -> list[dict[str, Any]]:
        with self._lock:
            if client_id not in self._inboxes:
                raise ValueError(f"unknown client_id: {client_id}")
            messages = self._inboxes[client_id]
            self._inboxes[client_id] = []
            return messages

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "clients": len(self._client_ids),
                "published": self._published,
                "deliveries": self._deliveries,
                "payload_bytes": self._payload_bytes,
                "pending_total": sum(len(inbox) for inbox in self._inboxes.values()),
                "peak_pending_total": self._peak_pending_total,
                "pending_by_client": {
                    client_id: len(inbox)
                    for client_id, inbox in self._inboxes.items()
                },
                "high_water_by_client": dict(self._high_water_by_client),
            }


hub = BroadcastHub(CLIENTS)
app = Robyn(__file__)


@app.get("/ready", const=True)
def ready():
    return {"ready": True, "clients": CLIENTS}


@app.post("/mesh/publish")
def publish(request):
    raw_body = request.body
    if isinstance(raw_body, bytes):
        raw_body = raw_body.decode("utf-8")
    message = json.loads(raw_body)
    return hub.publish(message)


@app.get("/mesh/inbox")
def inbox(request):
    client_id = request.query_params.get("client_id", None)
    if client_id is None:
        return {"error": "client_id is required", "messages": []}
    return {"client_id": str(client_id), "messages": hub.drain(str(client_id))}


@app.get("/mesh/stats")
def stats():
    return hub.stats()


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
