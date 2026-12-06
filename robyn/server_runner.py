"""Single-process server bootstrap.

Robyn uses native server threads for request concurrency. This module deliberately
contains no process creation or inter-process socket distribution.
"""

import asyncio
import sys
import sysconfig
import webbrowser

from robyn.events import Events
from robyn.logger import logger
from robyn.robyn import FunctionInfo, Headers, Server, SocketHeld
from robyn.router import GlobalMiddleware, Route, RouteMiddleware
from robyn.types import Directory


def initialize_event_loop():
    """Create the asyncio loop used by Python handlers."""
    # Do not import third-party event-loop extensions in a free-threaded
    # interpreter unless they explicitly advertise free-threading support.
    # CPython exposes Py_GIL_DISABLED for this build configuration.
    is_free_threaded = sysconfig.get_config_var("Py_GIL_DISABLED") == 1

    if is_free_threaded or sys.platform.startswith(("win32", "linux-cross")):
        loop = asyncio.new_event_loop()
    else:
        # uvloop is an optional speed-up for conventional GIL-enabled CPython.
        try:
            import uvloop
        except ImportError:
            loop = asyncio.new_event_loop()
        else:
            uvloop.install()
            loop = uvloop.new_event_loop()

    asyncio.set_event_loop(loop)
    return loop


def run_server(
    url: str,
    port: int,
    directories: list[Directory],
    request_headers: Headers,
    routes: list[Route],
    global_middlewares: list[GlobalMiddleware],
    route_middlewares: list[RouteMiddleware],
    web_sockets: dict[str, dict],
    event_handlers: dict[Events, FunctionInfo],
    workers: int,
    response_headers: Headers,
    excluded_response_headers_paths: list[str] | None,
    open_browser: bool,
    client_timeout: int = 30,
    keep_alive_timeout: int = 20,
    http3_port: int | None = None,
    http3_workers: int | None = None,
    certfile: str | None = None,
    keyfile: str | None = None,
) -> None:
    """Start one Robyn server instance in the current process.

    The workers setting controls native HTTP server workers. There is intentionally
    no processes argument and no process-pool fallback.
    """
    # Retained for start() API compatibility. The Rust HTTP server currently
    # owns connection timeout configuration.
    _ = client_timeout, keep_alive_timeout

    socket = SocketHeld(url, port)
    loop = initialize_event_loop()
    server = Server()

    for directory in directories:
        server.add_directory(*directory.as_list())

    server.apply_request_headers(request_headers)
    server.apply_response_headers(response_headers)
    server.set_response_headers_exclude_paths(excluded_response_headers_paths)

    for route in routes:
        server.add_route(route.route_type, route.route, route.function, route.is_const)

    for middleware_type, middleware_function in global_middlewares:
        server.add_global_middleware(middleware_type, middleware_function)

    for middleware_type, endpoint, function, route_type in route_middlewares:
        server.add_middleware_route(middleware_type, endpoint, function, route_type)

    if Events.STARTUP in event_handlers:
        server.add_startup_handler(event_handlers[Events.STARTUP])

    if Events.SHUTDOWN in event_handlers:
        server.add_shutdown_handler(event_handlers[Events.SHUTDOWN])

    for endpoint, web_socket in web_sockets.items():
        server.add_web_socket_route(
            endpoint,
            web_socket["connect"],
            web_socket["close"],
            web_socket["message"],
        )

    if (certfile is None) != (keyfile is None):
        raise ValueError("Both certfile and keyfile must be supplied for HTTP/3")

    if certfile is not None and keyfile is not None:
        server.start_http3(url, http3_port or port, certfile, keyfile, http3_workers or 1)

    if open_browser:
        logger.info("Opening browser...")
        webbrowser.open_new_tab(f"http://{url}:{port}/")

    logger.info("Press Ctrl + C to stop")

    try:
        # Server.start() owns the asyncio loop lifecycle and returns when
        # that loop is stopped. Do not start the same loop a second time.
        server.start(socket, workers)
    except KeyboardInterrupt:
        logger.info("Terminating server!!", bold=True)
    finally:
        if not loop.is_closed():
            loop.close()
