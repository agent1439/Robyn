<p align="center"><img alt="Robyn Logo" src="https://user-images.githubusercontent.com/29942790/140995889-5d91dcff-3aa7-4cfb-8a90-2cddf1337dca.png" width="250" /><p>

# Robyn

[![Twitter](https://badgen.net/badge/icon/twitter?icon=twitter&label)](https://twitter.com/Robyn_oss)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Robyn-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/company/robyn-framework/)
[![Downloads](https://static.pepy.tech/personalized-badge/Robyn?period=total&units=international_system&left_color=grey&right_color=blue&left_text=Downloads)](https://pepy.tech/project/Robyn)
[![GitHub tag](https://img.shields.io/github/tag/sparckles/Robyn?include_prereleases=&sort=semver&color=black)](https://github.com/sparckles/Robyn/releases/)
[![License](https://img.shields.io/badge/License-BSD_2.0-black)](https://github.com/sparckles/Robyn/blob/main/LICENSE)
![Python](https://img.shields.io/badge/Support-Version%20%E2%89%A5%203.10-brightgreen)
[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/sparckles/Robyn)

[![view - Documentation](https://img.shields.io/badge/view-Documentation-blue?style=for-the-badge)](https://robyn.tech/documentation)
[![Discord](https://img.shields.io/discord/999782964143603713?label=discord&logo=discord&logoColor=white&style=for-the-badge&color=blue)](https://discord.gg/rkERZ5eNU8)
[![Gurubase](https://img.shields.io/badge/Gurubase-Ask%20Robyn%20Guru-006BFF?style=for-the-badge)](https://gurubase.io/g/robyn)

Robyn is a High-Performance, Community-Driven, and Innovator Friendly Web Framework with a Rust runtime. You can learn more by checking our [community resources](https://robyn.tech/documentation/en/community-resources#talks) and following us on [LinkedIn](https://www.linkedin.com/company/robyn-framework/)!

<img width="652" alt="image" src="https://github.com/sparckles/Robyn/assets/29942790/4a2bba61-24e7-4ee2-8884-19b40204bfcd">


Source: [TechEmpower Round 22](https://www.techempower.com/benchmarks/#section=data-r22&test=plaintext)

## 📦 Installation

You can simply use Pip for installation.

```bash
pip install robyn
```

Or, with [conda-forge](https://conda-forge.org/)

```bash
conda install -c conda-forge robyn
```

To install with all optional features (Pydantic validation, Jinja2 templating):

```bash
pip install "robyn[all]"
```

## 🤔 Usage

### 🚀 Define your API

To define your API, you can add the following code in an `app.py` file.

```python
from robyn import Robyn

app = Robyn(__file__)

@app.get("/")
async def h(request):
    return "Hello, world!"

app.start(port=8080)
```


### Enable HTTP/3 over QUIC

Robyn can start an HTTP/3 listener alongside its existing TCP listener. HTTP/3 uses QUIC over UDP and requires a TLS certificate chain and private key in PEM format. The UDP listener defaults to the same numeric port as the TCP listener; TCP and UDP can use the same port number.

```python
from robyn import Robyn

app = Robyn(__file__)

@app.get("/")
async def index():
    return {"protocol": "HTTP/3"}

app.start(
    host="0.0.0.0",
    port=443,
    http3=True,
    certfile="/etc/letsencrypt/live/example.com/fullchain.pem",
    keyfile="/etc/letsencrypt/live/example.com/privkey.pem",
)
```

Allow inbound UDP traffic on the HTTP/3 port in your firewall. Set `http3_port` to use a different UDP port. The HTTP/3 listener shares the dynamic route and middleware dispatcher with the TCP listener. QUIC connections are distributed across a bounded pool of per-worker local executors, while a shared Tokio runtime handles I/O and blocking Python calls. The HTTP/3 worker count defaults to the TCP `workers` setting; pass `http3_workers` to tune it independently. Directory/static mounts and WebSocket upgrade routes remain TCP-only.

WebTransport is exposed through a CONNECT route. It uses HTTP/3 extended CONNECT, QUIC bidirectional/unidirectional streams, and unreliable QUIC datagrams:

```python
from robyn import Robyn, WebTransportSession

app = Robyn(__file__)

@app.web_transport("/transport")
async def transport(session: WebTransportSession):
    stream = await session.accept_bi()
    while True:
        chunk = await stream.read()
        if not chunk:
            break
        await stream.write(chunk)
    await stream.finish()

    # Datagrams are independent of stream ordering and may be dropped.
    datagram = await session.recv_datagram()
    await session.send_datagram(datagram)

    # Graceful shutdown: notify the peer, or close with an app error.
    # await session.drain()
    # await session.close(code=0, reason="done")
```

A WebTransport handler can also use `request.webtransport`. A session remains alive for the lifetime of its handler; return from the handler closes the session. The HTTP/3 stack uses the `trev-h3` 0.3.2 fork and advertises WebTransport drafts 02, 07, 13, 15 and 17. The fork's compatibility notes map draft 02 to Chrome/Firefox and drafts 07/13 to Safari 26/27; drafts 15/17 are advertised for peers that implement those newer versions.

WebTransport remains experimental in this integration. The underlying implementation does not provide WebTransport flow control, so it permits one session per QUIC connection. Quinn also does not implement the `RESET_STREAM_AT` transport extension; test stream cancellation/reset behavior with the exact browsers and clients you intend to deploy before production use.

### Single-process and free-threaded execution

Robyn runs the application in one OS process. `workers` controls native TCP server threads, while `http3_workers` controls the separate QUIC runtime's threads. On a free-threaded CPython build such as `3.15.2t`, synchronous `def` route handlers can execute Python code in parallel on these native workers. `async def` handlers run on Robyn's shared asyncio loop; they provide I/O concurrency, but CPU-heavy Python code inside one coroutine still occupies that event loop while it runs. Avoid oversubscribing worker counts on CPU-constrained machines, and measure throughput and CPU use on the target workload.

### Benchmark TCP against HTTP/3

The repository includes a small application with identical `/sync`, `/cpu`, and `/async` routes plus a script that benchmarks those routes over TCP/HTTP/1.1 and UDP/HTTP/3 in the same Robyn process. Build the working tree into your active interpreter, install an `oha` build with its HTTP/3 feature, then run:

```bash
maturin develop --release
cargo install oha --features http3
bash benchmark_http3.sh
```

The script generates a temporary self-signed certificate and prints whether the interpreter has `Py_GIL_DISABLED` enabled. It runs both the server and load generator locally, so it is useful for a repeatable relative comparison but not a clean measure of server CPU efficiency. For server-isolated measurements, start the benchmark app on the target server with a certificate you control:

```bash
ROBYN_BENCH_HOST=0.0.0.0 \
ROBYN_BENCH_PORT=18443 \
ROBYN_BENCH_CERTFILE=/path/to/fullchain.pem \
ROBYN_BENCH_KEYFILE=/path/to/privkey.pem \
ROBYN_BENCH_HTTP3_WORKERS=4 \
python benchmarks/http3_benchmark_app.py --workers 4
```

From a separate load-generator machine, use the same request count and concurrency for both transports (replace `SERVER_IP`):

```bash
oha --no-tui -n 5000 -c 64 --http-version 1.1 http://SERVER_IP:18443/cpu
oha --no-tui -n 5000 -c 64 --http-version 3 --insecure https://SERVER_IP:18443/cpu
```

Repeat for `/sync` and `/async`. The client requires an `oha` build with its HTTP/3 feature enabled.

Tune the workload with environment variables:

| Variable | Default | Purpose |
|---|---:|---|
| `REQUESTS` | `5000` | Requests per benchmark run |
| `CONCURRENCY` | `64` | Concurrent client requests |
| `WORKERS` | `2` | TCP server worker threads |
| `HTTP3_WORKERS` | `2` | QUIC runtime worker threads |
| `CPU_ITERATIONS` | `20000` | CPU work per `/cpu` request |
| `PORT` | `18443` | Shared TCP and UDP port |
| `OHA_WORKERS` | `2` | Load-generator Tokio threads |

Keep the hardware, interpreter build, request count, concurrency, and worker settings identical between runs. Repeat both protocols in alternating order and compare CPU utilization, memory, throughput, and latency percentiles.

### Ten-client HTTP/3 multiplexing stress test

The repository includes a synchronized chat-style HTTP/3 workload. It keeps one QUIC connection open per client (10 by default), sends concurrent HTTP/3 POST requests on independent streams, waits for all clients to publish, then verifies that every client received every other client's message before the next round starts. Barriers make delivery checks deterministic across fast and slow clients.

Run after building Robyn and installing \`aioquic\`:

\`\`\`bash
maturin develop --release
python -m pip install "aioquic>=1.9,<2"
bash benchmark_http3_multiplexing.sh
\`\`\`

Defaults are 10 clients, 5 rounds, 12 messages per client per round, 256-byte payloads, and up to 8 simultaneous publish streams per client. This produces 600 HTTP/3 publish streams and verifies 5,400 recipient deliveries over 10 persistent QUIC connections. The report includes publish/inbox latency percentiles, throughput, queue high-water marks, and final pending-message counts. Override \`CLIENTS\`, \`ROUNDS\`, \`MESSAGES\`, \`PAYLOAD_BYTES\`, \`IN_FLIGHT_PER_CLIENT\`, and \`WORKERS\` to change the load.

This measures the full application path (Python JSON handling, shared-state fan-out, and HTTP/3 stream scheduling), not just raw QUIC throughput. The separate integration test exercises WebTransport bidirectional/unidirectional streams and QUIC datagrams.

### Persistent WebTransport broadcast stress test

For realtime applications, the repository also includes a full-duplex WebTransport workload. Ten clients (by default) keep one QUIC connection and one WebTransport session open each. Every client opens multiple bidirectional streams, publishes messages, and receives server-pushed broadcasts on the corresponding stream. Sessions remain open across multiple rounds. The client verifies every expected message, payload, sender, channel, and per-sender ordering. No polling is used for message delivery; a small HTTP/3 readiness request only synchronizes the start.

Run after building Robyn and installing \`aioquic\`:

\`\`\`bash
maturin develop --release
python -m pip install "aioquic>=1.9,<2"
bash benchmark_webtransport_broadcast.sh
\`\`\`

Defaults are 10 clients, 2 bidirectional streams per client, 5 rounds, 12 messages per client per round, and 256-byte payloads. This creates 10 persistent QUIC connections, 10 WebTransport sessions, and 20 bidirectional streams, while verifying 5,400 server-pushed fan-out deliveries. The report includes round-delivery latency, message throughput, active-stream counts, and server-side delivery counters.

Tune the workload with \`CLIENTS\`, \`STREAMS\`, \`ROUNDS\`, \`MESSAGES\`, \`PAYLOAD_BYTES\`, \`WORKERS\`, and \`PORT\`. For server CPU and memory measurements, run the load generator on a separate machine and bind the app to a reachable interface; the local script is primarily a functional and relative-throughput test.

### 🏃 Run your code

Simply run the app.py file you created. You will then have access to a server on the `localhost:8080`, that you can request from an other program. Robyn provides several options to customize your web server.

```
$ python3 app.py
```

To see the usage

```
usage: app.py [-h] [--processes PROCESSES] [--workers WORKERS] [--dev] [--log-level LOG_LEVEL]

Robyn, a fast async web framework with a rust runtime.

options:
  -h, --help            show this help message and exit
  --processes PROCESSES
                        Deprecated; only 1 is accepted. Robyn runs in one process.
  --workers WORKERS     Choose the number of workers. [Default: 1]
  --dev                 Development mode. It restarts the server based on file changes.
  --log-level LOG_LEVEL
                        Set the log level name
  --create              Create a new project template.
  --docs                Open the Robyn documentation.
  --open-browser        Open the browser on successful start.
  --version             Show the Robyn version.
  --compile-rust-path COMPILE_RUST_PATH
                        Compile rust files in the given path.
  --create-rust-file CREATE_RUST_FILE
                        Create a rust file with the given name.
  --disable-openapi     Disable the OpenAPI documentation.
  --fast                Enable the fast mode.
```

Log level can be `DEBUG`, `INFO`, `WARNING`, or `ERROR`.

When running the app using `--open-browser` a new browser window will open at the app location, e.g:

```
$ python3 app.py --open-browser
```

### 💻 Add more routes

You can add more routes to your API. Check out the routes in [this file](https://github.com/sparckles/Robyn/blob/main/integration_tests/base_routes.py) as examples.

### 🐍 Python Version Support

Robyn is compatible with the following Python versions:

> Python >= 3.10

It is recommended to use the latest version of Python for the best performances.

Please make sure you have the correct version of Python installed before starting to use
this project. You can check your Python version by running the following command in your
terminal:

```bash
python --version
```

## 💡 Features

- Under active development!
- A single-process multithreaded Rust runtime
- Native HTTP/3 over QUIC and experimental WebTransport (opt-in, TLS certificate required)
- Free-threaded CPython support (experimental target on the working branch)
- Extensible
- A simple API
- Sync and Async Function Support
- Dynamic URL Routing
- Multi Core Scaling
- WebSockets
- Middlewares (before and after request hooks)
- Built in form data handling
- Dependency Injection
- Hot Reloading
- Direct Rust Integration
- Automatic OpenAPI generation
- Jinja2 Templating
- Static File Serving
- File Responses and Downloads
- Authentication Support
- CORS Configuration
- Streaming / SSE Responses
- Startup and Shutdown Events
- Exception Handling
- SubRouters
- Project Scaffolding via CLI
- Experimental io-uring Support
- **🤖 AI Agent Support** - Built-in agent routing and execution
- **🔌 MCP (Model Context Protocol)** - Connect to AI applications as a server
- Community First and truly FOSS!

## 🗒️ How to contribute

### 🏁 Get started

Please read the [code of conduct](https://github.com/sparckles/Robyn/blob/main/CODE_OF_CONDUCT.md) and go through [CONTRIBUTING.md](https://github.com/sparckles/Robyn/blob/main/CONTRIBUTING.md) before contributing to Robyn.
Feel free to open an issue for any clarifications or suggestions.

If you're feeling curious. You can take a look at a more detailed architecture [here](https://robyn.tech/documentation/architecture).

If you still need help to get started, feel free to reach out on our [community discord](https://discord.gg/rkERZ5eNU8).

### ⚙️ To Develop Locally

#### Prerequisites

Before starting, ensure you have the following installed:
- Python >= 3.10 (including CPython 3.15)
- Free-threaded CPython 3.15.2t is an experimental target on the working branch
- Rust (latest stable)
- C compiler (gcc/clang)

#### Setup

- Clone the repository:

  ```
  git clone https://github.com/sparckles/Robyn.git
  ```

- Setup a virtual environment:
  ```
  python3 -m venv .venv
  source .venv/bin/activate
  ```

- Install required packages

  ```
  pip install pre-commit poetry maturin
  ```
- Install development dependencies
  ```
  poetry install --with dev --with test
  ```
- Install pre-commit git hooks
  ```
  pre-commit install
  ```
- Build & install Robyn Rust package
  ```
  maturin develop
  ```
- Build & install Robyn Rust package (**experimental**)
  ```
  maturin develop --cargo-extra-args="--features=io-uring"
  ```
- Run!
  ```
  poetry run test_server
  ```
- Run all tests
  ```
  pytest
  ```
- Run only the integration tests
  ```
  pytest integration_tests
  ```
- Run only the unit tests (you don't need to be running the test_server for these)
  ```
  pytest unit_tests
  ```
- Test (refer to `integration_tests/base_routes.py` for more endpoints)
  ```
  curl http://localhost:8080/sync/str
  ```

- **tip:** One liners for testing changes!
  ```
  maturin develop && poetry run test_server

  maturin develop && pytest 
  ```

- **tip:** For IO-uring support, you can use the following command:
  ```
  maturin develop --cargo-extra-args="--features=io-uring"
  ```

- **tip:** To use your local Robyn version in other projects, you can install it using pip:
  ```
  pip install -e path/to/robyn/target/wheels/robyn-<version>-<python_version>-<platform>.whl
  ```
e.g.
  ```
  pip install -e /repos/Robyn/target/wheels/robyn-0.63.0-cp312-cp312-macosx_10_15_universal2.whl
  ```

#### Troubleshooting
If you face any issues, here are some common fixes:
  - install `patchelf` with `pip install patchelf` if you face `patchelf` not found issue during `maturin develop` (esp. on Arch Linux)
  - If you get Rust compilation errors, ensure you have a C compiler installed:
    - Ubuntu/Debian: `sudo apt install build-essential`
    - Fedora: `sudo dnf install gcc`
    - macOS: Install Xcode Command Line Tools
    - Windows: Install Visual Studio Build Tools


## ✨ Special thanks

### ✨ Contributors/Supporters

Thanks to all the contributors of the project. Robyn will not be what it is without all your support :heart:.

<a href="https://github.com/sparckles/Robyn/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=sparckles/Robyn" />
</a>

Special thanks to the [PyO3](https://pyo3.rs/v0.13.2/) community and [Andrew from PyO3-asyncio](https://github.com/awestlake87/pyo3-asyncio) for their amazing libraries and their support for my queries. 💖

### ✨ Sponsors

These sponsors help us make the magic happen!

[![DigitalOcean Referral Badge](https://web-platforms.sfo2.cdn.digitaloceanspaces.com/WWW/Badge%201.svg)](https://www.digitalocean.com/?refcode=3f2b9fd4968d&utm_campaign=Referral_Invite&utm_medium=Referral_Program&utm_source=badge)
[![Appwrite Logo](https://avatars.githubusercontent.com/u/25003669?s=105&v=1)](https://github.com/appwrite)


## Star History

[![Star History Chart](https://api.star-history.com/svg?repos=sparckles/Robyn&type=Date)](https://star-history.com/#sparckles/Robyn&Date)
