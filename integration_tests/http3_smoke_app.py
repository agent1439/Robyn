"""Minimal Robyn application used by the native HTTP/3 integration test."""

import os
import sys
import sysconfig
import threading

from robyn import Robyn, StreamingResponse, WebTransportSession

app = Robyn(__file__)
parallel_handler_barriers = {
    "connection-a": threading.Barrier(2, timeout=10),
}


@app.get("/ready", const=True)
def ready_route():
    return "ready"


@app.get("/sync")
def sync_route():
    return {"protocol": "HTTP/3", "kind": "sync"}


@app.get("/const", const=True)
def const_route():
    return "robyn-http3-constant"


@app.get("/async")
async def async_route():
    return {"protocol": "HTTP/3", "kind": "async"}


@app.get("/parallel-sync")
def parallel_sync_route(request):
    # The aioquic client opens two request streams on one QUIC connection.
    # Both synchronous Python handlers must reach this barrier simultaneously.
    group = request.query_params.get("group", None)
    barrier = parallel_handler_barriers.get(group)
    if barrier is None:
        return {"error": "unknown concurrency group"}
    barrier.wait()
    return {
        "group": group,
        "thread_id": threading.get_ident(),
        "gil_disabled_build": sysconfig.get_config_var("Py_GIL_DISABLED") == 1,
        "gil_enabled": (
            sys._is_gil_enabled() if hasattr(sys, "_is_gil_enabled") else None
        ),
    }


@app.post("/echo")
def echo_route(request):
    return {
        "body": request.body,
        "query": request.query_params.get("value", None),
    }


@app.post("/multipart")
def multipart_route(request):
    upload = request.files.get("hello.txt")
    return {
        "username": request.form_data.get("username"),
        "file": upload.decode("utf-8") if upload is not None else None,
    }


@app.web_transport("/transport")
async def webtransport_route(webtransport: WebTransportSession):
    """Echo one WebTransport bidirectional stream and one QUIC datagram."""
    stream = await webtransport.accept_bi()
    message = await stream.read()
    await stream.write(message.upper())
    await stream.finish()

    incoming_uni = await webtransport.accept_uni()
    uni_message = bytearray()
    while True:
        chunk = await incoming_uni.read()
        if not chunk:
            break
        uni_message.extend(chunk)
    outgoing_uni = await webtransport.open_uni()
    await outgoing_uni.write(bytes(uni_message).upper())
    await outgoing_uni.finish()

    datagram = await webtransport.recv_datagram()
    await webtransport.send_datagram(b"echo:" + datagram)


@app.get("/stream")
def streaming_route():
    def chunks():
        yield b"robyn-"
        yield b"http3-stream"

    return StreamingResponse(chunks(), media_type="text/plain")


if __name__ == "__main__":
    app.start(
        host="127.0.0.1",
        port=int(os.environ["ROBYN_HTTP3_TEST_PORT"]),
        _check_port=False,
        http3=True,
        http3_port=int(os.environ["ROBYN_HTTP3_TEST_PORT"]),
        http3_workers=2,
        certfile=os.environ["ROBYN_HTTP3_TEST_CERT"],
        keyfile=os.environ["ROBYN_HTTP3_TEST_KEY"],
    )
