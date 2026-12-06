import pytest

from robyn import ALLOW_CORS, Robyn, WebTransportSession
from robyn.events import Events
from robyn.robyn import Headers, HttpMethod


@pytest.mark.benchmark
def test_add_request_header():
    app = Robyn(__file__)
    app.set_request_header("server", "robyn")
    assert app.request_headers.get_headers() == Headers({"server": "robyn"}).get_headers()


@pytest.mark.benchmark
def test_add_response_header():
    app = Robyn(__file__)
    app.add_response_header("content-type", "application/json")
    assert app.response_headers.get_headers() == Headers({"content-type": "application/json"}).get_headers()


@pytest.mark.benchmark
def test_lifecycle_handlers():
    def mock_startup_handler():
        pass

    async def mock_shutdown_handler():
        pass

    app = Robyn(__file__)

    app.startup_handler(mock_startup_handler)
    assert Events.STARTUP in app.event_handlers
    startup = app.event_handlers[Events.STARTUP]
    assert startup.handler == mock_startup_handler
    assert startup.is_async is False
    assert startup.number_of_params == 0

    app.shutdown_handler(mock_shutdown_handler)
    assert Events.SHUTDOWN in app.event_handlers
    shutdown = app.event_handlers[Events.SHUTDOWN]
    assert shutdown.handler == mock_shutdown_handler
    assert shutdown.is_async is True
    assert shutdown.number_of_params == 0


@pytest.mark.benchmark
def test_allow_cors():
    app = Robyn(__file__)
    ALLOW_CORS(app, ["*"])

    headers = Headers({})
    headers.set("Access-Control-Allow-Origin", "*")
    headers.set(
        "Access-Control-Allow-Methods",
        "GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS",
    )
    headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization")
    headers.set("Access-Control-Allow-Credentials", "true")
    assert app.response_headers.get_headers() == headers.get_headers()


def test_http3_requires_both_tls_files():
    app = Robyn(__file__)
    with pytest.raises(ValueError, match="requires both certfile and keyfile"):
        app.start(http3=True, _check_port=False)


def test_http3_tls_options_require_http3_flag():
    app = Robyn(__file__)
    with pytest.raises(ValueError, match="require http3=True"):
        app.start(certfile="cert.pem", keyfile="key.pem", _check_port=False)


def test_http3_port_must_be_valid():
    app = Robyn(__file__)
    with pytest.raises(ValueError, match="between 1 and 65535"):
        app.start(http3=True, certfile="cert.pem", keyfile="key.pem", http3_port=65536, _check_port=False)


def test_web_transport_decorator_registers_connect_route():
    app = Robyn(__file__)

    @app.web_transport("/transport")
    async def transport(webtransport: WebTransportSession):
        await webtransport.recv_datagram()

    route = app.router.get_routes()[-1]
    assert route.route_type == HttpMethod.CONNECT
    assert route.route == "/transport"
    assert route.function.is_async is True
