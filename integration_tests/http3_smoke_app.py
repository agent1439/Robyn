"""Minimal Robyn application used by the native HTTP/3 integration test."""

import os

from robyn import Robyn, StreamingResponse, WebTransportSession

app = Robyn(__file__)


@app.get("/sync")
def sync_route():
    return {"protocol": "HTTP/3", "kind": "sync"}


@app.get("/async")
async def async_route():
    return {"protocol": "HTTP/3", "kind": "async"}


@app.post("/echo")
def echo_route(request):
    return {
        "body": request.body,
        "query": request.query_params.get("value"),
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
