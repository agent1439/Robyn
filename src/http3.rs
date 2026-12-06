//! Native HTTP/3 server over QUIC.
//!
//! The listener is started on a dedicated Tokio runtime in the same process.
//! The HTTP/3 adapter decodes HTTP/3 requests, then calls the same Robyn
//! dispatcher used by the Actix HTTP/1.1 + HTTP/2 frontend.

use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::BufReader,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::Arc,
    thread,
};

use anyhow::{anyhow, Context, Result};
use bytes::{Buf, Bytes};
use h3_quinn::{BidiStream as H3BidiStream, Connection as H3QuinnConnection};
use h3_webtransport::server::{
    Accepted as H3WebTransportAccepted, AcceptedBi, WebTransportSession as H3WebTransportSession,
};
use log::{error, warn};
use pyo3::{prelude::*, types::PyBytes};
use pyo3_async_runtimes::TaskLocals;
use quinn::{crypto::rustls::QuicServerConfig, Endpoint, ServerConfig as QuinnServerConfig};
use quinn_proto::TransportConfig as QuicTransportConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::{
    runtime::{Builder as RuntimeBuilder, Runtime},
    sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore},
};

use crate::{
    routers::{
        const_router::ConstRouter, http_router::HttpRouter, middleware_router::MiddlewareRouter,
        Router,
    },
    server::dispatch_request,
    types::{
        cookie::Cookies,
        headers::Headers,
        request::Request,
        response::{Response, ResponseType},
        HttpMethod,
    },
    webtransport::{PyWebTransportSession, WebTransportCommand, WebTransportSessionChannels},
};

const ALPN_H3: &[u8] = b"h3";
const MAX_HTTP3_HEADER_LIST_SIZE: u64 = 64 * 1024;
const MAX_INITIAL_HTTP3_BODY_CAPACITY: usize = 64 * 1024;
const HTTP3_REQUEST_HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const HTTP3_REQUEST_BODY_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const HTTP3_REQUEST_BODY_TOTAL_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(120);
const HTTP3_CONNECTION_QUEUE_CAPACITY: usize = 32;

type Http3ConnectionWork = (quinn::Connection, OwnedSemaphorePermit);

/// Owns the HTTP/3 listener thread. Dropping this handle signals endpoint
/// shutdown and joins the listener, preventing an orphaned UDP listener when
/// the Python application stops.
pub(crate) struct Http3ServerHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    listener_thread: Option<thread::JoinHandle<()>>,
}

impl Http3ServerHandle {
    fn stop(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
        if let Some(listener_thread) = self.listener_thread.take() {
            if listener_thread.join().is_err() {
                error!("HTTP/3 listener thread panicked during shutdown");
            }
        }
    }
}

impl Drop for Http3ServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone)]
struct Http3ConnectionState {
    max_payload_size: usize,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
    request_slots: Arc<Semaphore>,
    webtransport_slots: Arc<Semaphore>,
    pending_header_slots: Arc<Semaphore>,
}

/// Start the HTTP/3 listener in this process without blocking the Python event loop.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start(
    host: String,
    port: u16,
    certfile: String,
    keyfile: String,
    workers: usize,
    max_payload_size: usize,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
) -> Result<Http3ServerHandle> {
    // Report listener setup synchronously to Python. The QUIC runtime remains
    // on its own native thread, but app.start() only succeeds once TLS is
    // configured and the UDP socket has been bound successfully.
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();

    let listener_thread = thread::Builder::new()
        .name("robyn-http3".to_owned())
        .spawn(move || {
            // HTTP/3 h3 state and Python awaitables run on the dedicated
            // per-connection LocalSet threads below. Keep the shared Tokio
            // scheduler small for Send-only transport/handoff tasks; synchronous
            // Python handlers still get a bounded blocking pool sized by workers.
            let runtime = match RuntimeBuilder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(workers.max(1))
                .enable_all()
                .build()
            {
                Ok(runtime) => Arc::new(runtime),
                Err(error) => {
                    let message = format!("failed to create HTTP/3 Tokio runtime: {error}");
                    let _ = ready_tx.send(Err(message.clone()));
                    error!("{message}");
                    return;
                }
            };

            let setup_tx = ready_tx.clone();
            let worker_count = workers.max(1);
            let max_in_flight_requests = worker_count.saturating_mul(128);
            // The listener's LocalSet only performs QUIC handshakes and dispatches
            // established connections. Each connection worker owns its own
            // LocalSet because h3's connection driver and Python awaitables are
            // !Send. This lets independent QUIC connections make progress on
            // different native threads instead of serializing on one LocalSet.
            let local = tokio::task::LocalSet::new();
            let result = runtime.block_on(local.run_until(serve(
                host,
                port,
                certfile,
                keyfile,
                max_payload_size,
                max_in_flight_requests,
                worker_count,
                Arc::clone(&runtime),
                router,
                const_router,
                middleware_router,
                global_request_headers,
                global_response_headers,
                excluded_response_headers_paths,
                task_locals,
                setup_tx,
                shutdown_rx,
            )));

            if let Err(error) = result {
                let message = format!("HTTP/3 server stopped: {error:#}");
                let _ = ready_tx.send(Err(message.clone()));
                error!("{message}");
            }
        })
        .context("failed to start HTTP/3 runtime thread")?;

    match ready_rx.recv_timeout(std::time::Duration::from_secs(10)) {
        Ok(Ok(())) => Ok(Http3ServerHandle {
            shutdown_tx: Some(shutdown_tx),
            listener_thread: Some(listener_thread),
        }),
        Ok(Err(message)) => {
            let _ = shutdown_tx.send(());
            let _ = listener_thread.join();
            Err(anyhow!(message))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            let _ = shutdown_tx.send(());
            let _ = listener_thread.join();
            Err(anyhow!(
                "HTTP/3 runtime exited before binding its UDP listener"
            ))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            let _ = shutdown_tx.send(());
            let _ = listener_thread.join();
            Err(anyhow!("timed out waiting for HTTP/3 UDP listener startup"))
        }
    }
}

fn make_server_config(
    certfile: &str,
    keyfile: &str,
    max_incoming: usize,
) -> Result<QuinnServerConfig> {
    let cert_file =
        File::open(certfile).with_context(|| format!("cannot open TLS certificate {certfile}"))?;
    let key_file =
        File::open(keyfile).with_context(|| format!("cannot open TLS private key {keyfile}"))?;

    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut BufReader::new(cert_file))
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to parse PEM certificate chain")?;
    if certs.is_empty() {
        return Err(anyhow!("TLS certificate file contains no certificates"));
    }

    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut BufReader::new(key_file))
        .context("failed to parse PEM private key")?
        .ok_or_else(|| anyhow!("TLS private key file contains no supported private key"))?;

    // With ring enabled explicitly, make the provider deterministic instead of
    // depending on another extension having installed a process-global provider.
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("invalid TLS certificate/private-key pair")?;
    tls.alpn_protocols = vec![ALPN_H3.to_vec()];

    let crypto =
        QuicServerConfig::try_from(tls).context("failed to create QUIC TLS configuration")?;
    let mut config = QuinnServerConfig::with_crypto(Arc::new(crypto));

    // Make per-connection multiplexing capacity explicit and align it with the
    // bounded HTTP/3 dispatcher. The bidirectional limit matches the maximum
    // pending request-header resolver count. The unidirectional allowance
    // accommodates HTTP/3 control streams and independent WebTransport streams.
    // These limits are finite to keep per-connection stream state bounded on
    // CPU- and memory-constrained servers.
    let mut transport = QuicTransportConfig::default();
    transport
        .max_concurrent_bidi_streams(quinn::VarInt::from_u32(128))
        .max_concurrent_uni_streams(quinn::VarInt::from_u32(64))
        // QUIC DATAGRAM frames are not flow-controlled. Keep both queues
        // explicitly bounded per connection, independently of WebTransport's
        // own bounded Python-facing handoff queues.
        .datagram_receive_buffer_size(Some(64 * 1024))
        .datagram_send_buffer_size(64 * 1024);
    config.transport_config(Arc::new(transport));

    // Bound half-open connection state as well as accepted connection tasks.
    config.max_incoming(max_incoming.max(1));
    Ok(config)
}

async fn serve(
    host: String,
    port: u16,
    certfile: String,
    keyfile: String,
    max_payload_size: usize,
    max_in_flight_requests: usize,
    worker_count: usize,
    runtime: Arc<Runtime>,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
    ready_tx: std::sync::mpsc::SyncSender<Result<(), String>>,
    mut shutdown_rx: oneshot::Receiver<()>,
) -> Result<()> {
    // Bracket IPv6 literals before appending the port.
    let bind_address = match host.parse::<IpAddr>() {
        Ok(IpAddr::V6(_)) => format!("[{host}]:{port}"),
        _ => format!("{host}:{port}"),
    };
    let address = bind_address
        .to_socket_addrs()
        .with_context(|| format!("failed to resolve HTTP/3 bind address {host}:{port}"))?
        .next()
        .ok_or_else(|| anyhow!("HTTP/3 bind address {host}:{port} resolved to no addresses"))?;

    let max_quic_connections = max_in_flight_requests.saturating_mul(2).clamp(64, 4096);
    let endpoint = Endpoint::server(
        make_server_config(&certfile, &keyfile, max_quic_connections)?,
        address,
    )
    .with_context(|| format!("failed to bind HTTP/3 UDP socket to {address}"))?;

    log::info!("HTTP/3 listening on https://{address} (UDP)");
    let connection_slots = Arc::new(Semaphore::new(max_quic_connections));
    let request_slots = Arc::new(Semaphore::new(max_in_flight_requests.max(1)));
    // Pending request-header resolvers are shared across all QUIC connections.
    // A per-connection limit multiplies by the connection count and can still
    // create a large task backlog on a constrained server.
    let pending_header_slots = Arc::new(Semaphore::new(max_in_flight_requests.max(1)));
    // WebTransport sessions are long-lived and must not consume the same
    // permits as short-lived HTTP requests, otherwise a handful of sessions
    // could starve the ordinary HTTP/3 request pool on a small server.
    let max_webtransport_sessions = (max_in_flight_requests / 8).max(1);
    let webtransport_slots = Arc::new(Semaphore::new(max_webtransport_sessions));

    let connection_state = Http3ConnectionState {
        max_payload_size,
        router,
        const_router,
        middleware_router,
        global_request_headers,
        global_response_headers,
        excluded_response_headers_paths,
        task_locals,
        request_slots,
        webtransport_slots,
        pending_header_slots,
    };
    let mut connection_workers = Vec::with_capacity(worker_count);
    for worker_index in 0..worker_count {
        connection_workers.push(spawn_connection_worker(
            worker_index,
            Arc::clone(&runtime),
            connection_state.clone(),
        )?);
    }

    let _ = ready_tx.send(Ok(()));
    let mut next_worker = 0usize;

    loop {
        let incoming = tokio::select! {
            _ = &mut shutdown_rx => {
                // Send QUIC CONNECTION_CLOSE to active peers. Dropping the
                // worker senders below then allows their LocalSets to exit.
                endpoint.close(0u32.into(), b"Robyn HTTP/3 server shutdown");
                break;
            }
            incoming = endpoint.accept() => match incoming {
                Some(incoming) => incoming,
                None => break,
            }
        };

        let connection_permit = match Arc::clone(&connection_slots).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                // Refuse excess QUIC handshakes immediately instead of
                // queueing unbounded connection tasks on a constrained host.
                incoming.refuse();
                continue;
            }
        };

        // TLS handshakes are asynchronous and bounded by the connection slot
        // semaphore. Resolve them independently so one slow client cannot
        // block accepting connections from other peers. Try every worker from
        // the round-robin starting point so a busy long-lived session does not
        // cause an avoidable refusal while another worker has queue capacity.
        let start_worker = next_worker;
        next_worker = (next_worker + 1) % connection_workers.len();
        let workers = connection_workers.clone();
        tokio::task::spawn_local(async move {
            let connection = match incoming.await {
                Ok(connection) => connection,
                Err(error) => {
                    warn!("HTTP/3 QUIC handshake failed: {error}");
                    return;
                }
            };

            let mut work = Some((connection, connection_permit));
            for offset in 0..workers.len() {
                let worker_index = (start_worker + offset) % workers.len();
                let pending = work.take().expect("connection work remains until queued");
                match workers[worker_index].try_send(pending) {
                    Ok(()) => return,
                    Err(mpsc::error::TrySendError::Full(pending))
                    | Err(mpsc::error::TrySendError::Closed(pending)) => {
                        work = Some(pending);
                    }
                }
            }

            if let Some((connection, _permit)) = work {
                // All bounded worker queues are saturated. Refuse rather than
                // turning overload into an unbounded connection backlog.
                connection.close(0u32.into(), b"HTTP/3 worker overloaded");
            }
        });
    }

    Ok(())
}

fn spawn_connection_worker(
    worker_index: usize,
    runtime: Arc<Runtime>,
    state: Http3ConnectionState,
) -> Result<mpsc::Sender<Http3ConnectionWork>> {
    let (sender, mut receiver) =
        mpsc::channel::<Http3ConnectionWork>(HTTP3_CONNECTION_QUEUE_CAPACITY);

    thread::Builder::new()
        .name(format!("robyn-http3-worker-{worker_index}"))
        .spawn(move || {
            let local = tokio::task::LocalSet::new();
            runtime.block_on(local.run_until(async move {
                while let Some((connection, connection_permit)) = receiver.recv().await {
                    let state = state.clone();
                    tokio::task::spawn_local(async move {
                        let _connection_permit = connection_permit;
                        if let Err(error) = serve_connection(
                            connection,
                            state.max_payload_size,
                            state.router,
                            state.const_router,
                            state.middleware_router,
                            state.global_request_headers,
                            state.global_response_headers,
                            state.excluded_response_headers_paths,
                            state.task_locals,
                            state.request_slots,
                            state.webtransport_slots,
                            state.pending_header_slots,
                        )
                        .await
                        {
                            warn!("HTTP/3 connection ended: {error:#}");
                        }
                    });
                }
            }));
        })
        .with_context(|| format!("failed to start HTTP/3 connection worker {worker_index}"))?;

    Ok(sender)
}

#[allow(clippy::too_many_arguments)]
async fn serve_connection(
    quic_connection: quinn::Connection,
    max_payload_size: usize,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
    request_slots: Arc<Semaphore>,
    webtransport_slots: Arc<Semaphore>,
    pending_header_slots: Arc<Semaphore>,
) -> Result<()> {
    let remote_address = quic_connection.remote_address();
    let transport = H3QuinnConnection::new(quic_connection);
    let mut builder = h3::server::builder();
    // Bound decoded header memory independently of the request body limit.
    builder.max_field_section_size(MAX_HTTP3_HEADER_LIST_SIZE);
    // WebTransport is negotiated through HTTP/3 SETTINGS and requires both
    // extended CONNECT and HTTP datagrams. Advertise a conservative single
    // session per QUIC connection; separate QUIC connections are concurrent.
    builder
        .enable_webtransport(true)
        .enable_extended_connect(true)
        .enable_datagram(true)
        // Drafts 02-06 are used by Chrome and Firefox. Drafts 07-11 and
        // 13-14 are used by Safari 26. The fork negotiates the latest common
        // draft with each client and enforces the one-session-per-connection
        // limit required without WebTransport flow control.
        .webtransport_drafts([
            h3::ext::WebTransportDraft::Draft02,
            h3::ext::WebTransportDraft::Draft07,
            h3::ext::WebTransportDraft::Draft13,
            h3::ext::WebTransportDraft::Draft15,
            h3::ext::WebTransportDraft::Draft17,
        ]);
    let mut connection = builder
        .build(transport)
        .await
        .context("failed to initialize HTTP/3 connection")?;

    // Resolve multiple request headers concurrently. A slow/incomplete
    // request stream must not block accepting later streams or processing
    // connection control traffic (including QUIC/HTTP3 flow-control updates).
    let mut pending_requests = tokio::task::JoinSet::new();
    let mut accepting_requests = true;

    loop {
        if !accepting_requests && pending_requests.is_empty() {
            break;
        }

        tokio::select! {
            accepted = connection.accept(), if accepting_requests => {
                match accepted.context("HTTP/3 request accept failed")? {
                    Some(resolver) => {
                        let permit = match Arc::clone(&pending_header_slots).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                // Abandon an unclaimed stream rather than
                                // growing the request-resolver task set.
                                warn!("Refusing HTTP/3 request stream: pending header capacity exhausted");
                                drop(resolver);
                                continue;
                            }
                        };
                        pending_requests.spawn(async move {
                            // A peer may open a request stream and never finish
                            // the header block. Bound resolver lifetime so it
                            // cannot pin a global pending-header permit forever.
                            let result = tokio::time::timeout(
                                HTTP3_REQUEST_HEADER_TIMEOUT,
                                resolver.resolve_request(),
                            )
                            .await
                            .map_err(|_| anyhow!("timed out resolving HTTP/3 request headers"))
                            .and_then(|result| {
                                result.map_err(|error| {
                                    anyhow!("failed to resolve HTTP/3 request headers: {error}")
                                })
                            });
                            (permit, result)
                        });
                    }
                    None => accepting_requests = false,
                }
            }
            completed = pending_requests.join_next(), if !pending_requests.is_empty() => {
                let Some(completed) = completed else {
                    continue;
                };
                let (pending_permit, (request, mut stream)) = match completed {
                    Ok((permit, Ok(request))) => (permit, request),
                    Ok((_permit, Err(error))) => {
                        warn!("Failed to decode HTTP/3 request headers: {error}");
                        continue;
                    }
                    Err(error) => {
                        if !error.is_cancelled() {
                            warn!("HTTP/3 request resolver task failed: {error}");
                        }
                        continue;
                    }
                };
                drop(pending_permit);

                let is_webtransport = h3_webtransport::server::is_webtransport_request(&request);

                // Long-lived WebTransport sessions have their own bounded
                // capacity and do not consume the short-request permits.
                let permit = if is_webtransport {
                    Arc::clone(&webtransport_slots).try_acquire_owned()
                } else {
                    Arc::clone(&request_slots).try_acquire_owned()
                };
                let permit = match permit {
                    Ok(permit) => permit,
                    Err(_) => {
                        send_empty_http3_response(
                            &mut stream,
                            http::StatusCode::SERVICE_UNAVAILABLE,
                        )
                        .await?;
                        continue;
                    }
                };

                if is_webtransport {
                    let path = request.uri().path();
                    let route_path = if path.len() > 1 && path.ends_with('/') {
                        &path[..path.len() - 1]
                    } else {
                        path
                    };
                    if router.get_route(&HttpMethod::CONNECT, route_path).is_none() {
                        send_empty_http3_response(&mut stream, http::StatusCode::NOT_FOUND).await?;
                        continue;
                    }

                    // The WebTransport session takes ownership of the
                    // HTTP/3 connection driver, but request resolvers already
                    // accepted on this connection still own independent
                    // streams. Keep those requests alive under a small
                    // supervisor instead of cancelling multiplexed requests.
                    let pending_router = Arc::clone(&router);
                    let pending_const_router = Arc::clone(&const_router);
                    let pending_middleware_router = Arc::clone(&middleware_router);
                    let pending_request_headers = Arc::clone(&global_request_headers);
                    let pending_response_headers = Arc::clone(&global_response_headers);
                    let pending_excluded_headers = excluded_response_headers_paths.clone();
                    let pending_task_locals = Arc::clone(&task_locals);
                    let pending_slots = Arc::clone(&request_slots);
                    let mut accepted_requests = pending_requests;
                    tokio::task::spawn_local(async move {
                        while let Some(completed) = accepted_requests.join_next().await {
                            let (pending_permit, (request, mut stream)) = match completed {
                                Ok((permit, Ok(request))) => (permit, request),
                                Ok((_permit, Err(error))) => {
                                    warn!("Failed to resolve a concurrent HTTP/3 request: {error}");
                                    continue;
                                }
                                Err(error) => {
                                    if !error.is_cancelled() {
                                        warn!("Concurrent HTTP/3 resolver task failed: {error}");
                                    }
                                    continue;
                                }
                            };
                            drop(pending_permit);

                            // Only one WebTransport session is supported per
                            // QUIC connection. A second CONNECT is not an
                            // ordinary application route.
                            if h3_webtransport::server::is_webtransport_request(&request) {
                                // Without negotiated WebTransport flow control, RFC 9297 /
                                // the current WebTransport HTTP/3 draft permits only one
                                // active session per QUIC connection. Reject excess CONNECT
                                // streams with the protocol-defined H3_REQUEST_REJECTED code.
                                reject_excess_webtransport_session(&mut stream);
                                continue;
                            }

                            let permit = match Arc::clone(&pending_slots).try_acquire_owned() {
                                Ok(permit) => permit,
                                Err(_) => {
                                    if let Err(error) = send_empty_http3_response(
                                        &mut stream,
                                        http::StatusCode::SERVICE_UNAVAILABLE,
                                    )
                                    .await
                                    {
                                        warn!("Failed to reject overloaded HTTP/3 request: {error}");
                                    }
                                    continue;
                                }
                            };

                            let router = Arc::clone(&pending_router);
                            let const_router = Arc::clone(&pending_const_router);
                            let middleware_router = Arc::clone(&pending_middleware_router);
                            let global_request_headers = Arc::clone(&pending_request_headers);
                            let global_response_headers = Arc::clone(&pending_response_headers);
                            let excluded = pending_excluded_headers.clone();
                            let task_locals = Arc::clone(&pending_task_locals);

                            tokio::task::spawn_local(async move {
                                let _permit = permit;
                                if let Err(error) = handle_request(
                                    request,
                                    &mut stream,
                                    remote_address,
                                    max_payload_size,
                                    router,
                                    const_router,
                                    middleware_router,
                                    global_request_headers,
                                    global_response_headers,
                                    excluded,
                                    task_locals,
                                )
                                .await
                                {
                                    warn!("Concurrent HTTP/3 request failed: {error:#}");
                                }
                            });
                        }
                    });

                    let (session_handle, channels) = PyWebTransportSession::new();
                    let py_session: Py<PyAny> = Python::attach(|py| {
                        Py::new(py, session_handle).map(|session| session.into_any())
                    })?;
                    let python_request = webtransport_request(
                        request.clone(),
                        remote_address,
                        &global_request_headers,
                        py_session,
                    );

                    let session = match H3WebTransportSession::accept(
                        request,
                        stream,
                        connection,
                        http::HeaderMap::new(),
                    )
                    .await
                    {
                        Ok(H3WebTransportAccepted::Session(session)) => session,
                        Ok(H3WebTransportAccepted::NotWebTransport {
                            mut stream,
                            conn: _,
                            ..
                        }) => {
                            send_empty_http3_response(
                                &mut stream,
                                http::StatusCode::BAD_REQUEST,
                            )
                            .await?;
                            return Ok(());
                        }
                        Err(error) => {
                            warn!("WebTransport session negotiation failed: {error}");
                            return Ok(());
                        }
                    };

                    return serve_webtransport_session(
                        session,
                        channels,
                        permit,
                        python_request,
                        remote_address,
                        max_payload_size,
                        router,
                        const_router,
                        middleware_router,
                        global_request_headers,
                        global_response_headers,
                        excluded_response_headers_paths,
                        Arc::clone(&task_locals),
                        request_slots,
                    )
                    .await;
                }

                let router = Arc::clone(&router);
                let const_router = Arc::clone(&const_router);
                let middleware_router = Arc::clone(&middleware_router);
                let global_request_headers = Arc::clone(&global_request_headers);
                let global_response_headers = Arc::clone(&global_response_headers);
                let excluded_response_headers_paths = excluded_response_headers_paths.clone();
                let task_locals = Arc::clone(&task_locals);

                tokio::task::spawn_local(async move {
                    let _permit = permit;
                    if let Err(error) = handle_request(
                        request,
                        &mut stream,
                        remote_address,
                        max_payload_size,
                        router,
                        const_router,
                        middleware_router,
                        global_request_headers,
                        global_response_headers,
                        excluded_response_headers_paths,
                        task_locals,
                    )
                    .await
                    {
                        warn!("HTTP/3 request failed: {error:#}");
                    }
                });
            }
        }
    }

    // The connection's accept stream closed and all already accepted
    // request resolvers have been drained by the loop above.
    Ok(())
}

fn reject_excess_webtransport_session(stream: &mut H3RequestStream) {
    // A non-2xx HTTP response is not the protocol rejection signal for an
    // excessive WebTransport CONNECT. Reset both directions with the H3
    // application error so compliant clients can distinguish it from an
    // application-level refusal.
    stream.stop_stream(h3::error::Code::H3_REQUEST_REJECTED);
    stream.stop_sending(h3::error::Code::H3_REQUEST_REJECTED);
}

async fn send_empty_http3_response(
    stream: &mut H3RequestStream,
    status: http::StatusCode,
) -> Result<()> {
    stream
        .send_response(http::Response::builder().status(status).body(())?)
        .await?;
    stream.finish().await?;
    Ok(())
}

fn webtransport_request(
    request: http::Request<()>,
    remote_address: SocketAddr,
    global_request_headers: &Headers,
    session: Py<PyAny>,
) -> Request {
    let mut headers = Headers::new(None);
    for (name, value) in request.headers() {
        if let Ok(value) = value.to_str() {
            headers.append(name.as_str().to_owned(), value.to_owned());
        }
    }

    let uri = request.uri();
    let scheme = uri.scheme_str().unwrap_or("https").to_owned();
    let host = uri
        .authority()
        .map(|authority| authority.as_str().to_owned())
        .or_else(|| headers.get(String::from("host")))
        .unwrap_or_else(|| remote_address.ip().to_string());
    let path_and_query = uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/");
    let (path, query) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let mut robyn_request = Request::from_parts(
        http::Method::CONNECT.as_str().to_owned(),
        scheme,
        host,
        path.to_owned(),
        query.to_owned(),
        headers,
        Vec::new(),
        Some(remote_address.ip().to_string()),
        global_request_headers,
        Some(Default::default()),
        Some(Default::default()),
    );
    robyn_request.webtransport = Some(session);
    robyn_request
}

#[allow(clippy::too_many_arguments)]
async fn serve_webtransport_session(
    session: H3WebTransportSession<H3QuinnConnection, Bytes>,
    mut channels: WebTransportSessionChannels,
    _session_permit: tokio::sync::OwnedSemaphorePermit,
    request: Request,
    remote_address: SocketAddr,
    max_payload_size: usize,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
    request_slots: Arc<Semaphore>,
) -> Result<()> {
    let session_id = session.session_id();
    let mut datagram_reader = session.datagram_reader();
    let mut datagram_sender = session.datagram_sender();
    let closed = session.closed();
    tokio::pin!(closed);
    let task_locals_for_request = Python::attach(|py| task_locals.clone_ref(py));

    let handler_future = pyo3_async_runtimes::tokio::scope_local(
        task_locals_for_request,
        dispatch_request(
            request,
            HttpMethod::CONNECT,
            Arc::clone(&router),
            Arc::clone(&const_router),
            Arc::clone(&middleware_router),
            Arc::clone(&global_response_headers),
            excluded_response_headers_paths.clone(),
            true,
        ),
    );
    tokio::pin!(handler_future);

    // Bound accepted stream handoff tasks in addition to the Python-facing
    // mpsc queues. This prevents a slow handler from causing one Tokio task
    // per incoming stream to accumulate without limit.
    let bidi_handoff_slots = Arc::new(Semaphore::new(64));
    let uni_handoff_slots = Arc::new(Semaphore::new(64));
    loop {
        tokio::select! {
            outcome = &mut closed => {
                if let Err(error) = outcome {
                    warn!("WebTransport session closed with an error: {error}");
                }
                break;
            }
            response = &mut handler_future => {
                if let ResponseType::Standard(response) = response {
                    if response.status_code >= 400 {
                        warn!("WebTransport route completed with HTTP status {}", response.status_code);
                    }
                }
                // Send the close capsule and give the peer a bounded window
                // to receive it and close its CONNECT stream before dropping
                // the QUIC connection.
                if let Err(error) = session.close(0, "WebTransport handler completed").await {
                    warn!("Failed to close completed WebTransport handler: {error}");
                }
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    &mut closed,
                )
                .await;
                break;
            }
            accepted = session.accept_bi() => {
                match accepted {
                    Ok(Some(resolver)) => {
                        // Reading the initial stream frame can block. Resolve
                        // it independently so a peer that opens an incomplete
                        // stream cannot stall datagrams or other streams.
                        let handoff_permit = match Arc::clone(&bidi_handoff_slots).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                // Dropping an unclaimed resolver abandons this
                                // stream; never create an unbounded backlog.
                                warn!("Refusing WebTransport bidirectional stream: handler handoff capacity exhausted");
                                drop(resolver);
                                continue;
                            }
                        };
                        let bidirectional_tx = channels.bidirectional_tx.clone();
                        let router = Arc::clone(&router);
                        let const_router = Arc::clone(&const_router);
                        let middleware_router = Arc::clone(&middleware_router);
                        let global_request_headers = Arc::clone(&global_request_headers);
                        let global_response_headers = Arc::clone(&global_response_headers);
                        let excluded = excluded_response_headers_paths.clone();
                        let task_locals = Arc::clone(&task_locals);
                        let request_slots = Arc::clone(&request_slots);
                        tokio::task::spawn_local(async move {
                            let _handoff_permit = handoff_permit;
                            match resolver.resolve().await {
                                Ok(AcceptedBi::BidiStream(id, stream)) if id == session_id => {
                                    let (send, recv) = h3::quic::BidiStream::split(stream);
                                    if bidirectional_tx.send((send, recv)).await.is_err() {
                                        warn!("WebTransport handler stopped accepting bidirectional streams");
                                    }
                                }
                                Ok(AcceptedBi::BidiStream(_, _)) => {
                                    warn!("Ignoring WebTransport stream for an unregistered session id");
                                }
                                Ok(AcceptedBi::Request(request, mut stream)) => {
                                    if h3_webtransport::server::is_webtransport_request(&request) {
                                        reject_excess_webtransport_session(&mut stream);
                                        return;
                                    }
                                    let permit = match Arc::clone(&request_slots).try_acquire_owned() {
                                        Ok(permit) => permit,
                                        Err(_) => {
                                            if let Err(error) = send_empty_http3_response(
                                                &mut stream,
                                                http::StatusCode::SERVICE_UNAVAILABLE,
                                            ).await {
                                                warn!("Failed to reject overloaded HTTP/3 request: {error}");
                                            }
                                            return;
                                        }
                                    };
                                    tokio::task::spawn_local(async move {
                                        let _permit = permit;
                                        if let Err(error) = handle_request(
                                            request,
                                            &mut stream,
                                            remote_address,
                                            max_payload_size,
                                            router,
                                            const_router,
                                            middleware_router,
                                            global_request_headers,
                                            global_response_headers,
                                            excluded,
                                            task_locals,
                                        ).await {
                                            warn!("HTTP/3 request inside WebTransport connection failed: {error:#}");
                                        }
                                    });
                                }
                                Err(error) => warn!("Failed to resolve WebTransport bidirectional stream: {error}"),
                            }
                        });
                    }
                    Ok(None) => break,
                    Err(error) => {
                        warn!("WebTransport bidirectional stream accept failed: {error}");
                        break;
                    }
                }
            }
            accepted = session.accept_uni() => {
                match accepted {
                    Ok(Some((id, stream))) if id == session_id => {
                        let handoff_permit = match Arc::clone(&uni_handoff_slots).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                warn!("Refusing WebTransport unidirectional stream: handler handoff capacity exhausted");
                                drop(stream);
                                continue;
                            }
                        };
                        // Do not block the session driver while handing the
                        // reliable stream to the bounded Python event queue.
                        let unidirectional_tx = channels.unidirectional_tx.clone();
                        tokio::spawn(async move {
                            let _handoff_permit = handoff_permit;
                            if unidirectional_tx.send(stream).await.is_err() {
                                warn!("WebTransport handler stopped accepting unidirectional streams");
                            }
                        });
                    }
                    Ok(Some((_id, _stream))) => warn!("Ignoring WebTransport unidirectional stream for an unknown session id"),
                    Ok(None) => break,
                    Err(error) => {
                        warn!("WebTransport unidirectional stream accept failed: {error}");
                        break;
                    }
                }
            }
            datagram = datagram_reader.read_datagram() => {
                match datagram {
                    Ok(datagram) if datagram.stream_id() == session_id.into() => {
                        if channels.datagram_tx.try_send(datagram.into_payload()).is_err() {
                            warn!("Dropping WebTransport datagram: handler event queue is full");
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        warn!("WebTransport datagram receive failed: {error}");
                        break;
                    }
                }
            }
            command = channels.command_rx.recv() => {
                match command {
                    Some(WebTransportCommand::OpenBi(response)) => {
                        let result = match session.open_bi(session_id).await {
                            Ok(stream) => {
                                let (send, recv) = h3::quic::BidiStream::split(stream);
                                Ok((send, recv))
                            }
                            Err(error) => Err(error.to_string()),
                        };
                        let _ = response.send(result);
                    }
                    Some(WebTransportCommand::OpenUni(response)) => {
                        let result = session.open_uni(session_id).await.map_err(|error| error.to_string());
                        let _ = response.send(result);
                    }
                    Some(WebTransportCommand::SendDatagram(payload, response)) => {
                        let result = datagram_sender.send_datagram(payload).map_err(|error| error.to_string());
                        let _ = response.send(result);
                    }
                    Some(WebTransportCommand::Drain(response)) => {
                        let result = session.drain().await.map_err(|error| error.to_string());
                        let _ = response.send(result);
                    }
                    Some(WebTransportCommand::Close { code, reason, response }) => {
                        let result = session.close(code, &reason).await.map_err(|error| error.to_string());
                        let _ = response.send(result);
                        // Poll closed to observe the peer's close capsule or stream FIN.
                        // Bound the wait so a broken peer cannot hold the connection forever.
                        let _ = tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            &mut closed,
                        )
                        .await;
                        break;
                    }
                    None => break,
                }
            }
        }
    }

    Ok(())
}

type H3RequestStream = h3::server::RequestStream<H3BidiStream<Bytes>, Bytes>;

async fn handle_request(
    request: http::Request<()>,
    stream: &mut H3RequestStream,
    remote_address: SocketAddr,
    max_payload_size: usize,
    router: Arc<HttpRouter>,
    const_router: Arc<ConstRouter>,
    middleware_router: Arc<MiddlewareRouter>,
    global_request_headers: Arc<Headers>,
    global_response_headers: Arc<Headers>,
    excluded_response_headers_paths: Arc<Option<Vec<String>>>,
    task_locals: Arc<TaskLocals>,
) -> Result<()> {
    // Reject a declared oversized body before receiving or allocating it.
    // Content-Length is only a hint for capacity and early rejection; the
    // streaming length check below remains authoritative for missing or false
    // declarations.
    if request_body_exceeds_limit(request.headers(), max_payload_size) {
        send_empty_http3_response(stream, http::StatusCode::PAYLOAD_TOO_LARGE).await?;
        return Ok(());
    }

    // Content-Length is controlled by the peer. Use it only as a modest
    // allocation hint; a large declared size must not trigger a correspondingly
    // large allocation before the client has sent any body bytes.
    let body_capacity = initial_request_body_capacity(request.headers(), max_payload_size);
    let mut body = Vec::with_capacity(body_capacity);
    let body_deadline = tokio::time::Instant::now() + HTTP3_REQUEST_BODY_TOTAL_TIMEOUT;
    loop {
        // An idle timeout alone permits a slowloris to send one byte just
        // before every timeout indefinitely. Combine it with a total deadline.
        let next_chunk = tokio::time::timeout_at(
            body_deadline,
            tokio::time::timeout(HTTP3_REQUEST_BODY_IDLE_TIMEOUT, stream.recv_data()),
        )
        .await
        .context("HTTP/3 request body exceeded its total deadline")?
        .context("timed out waiting for HTTP/3 request body data")?
        .context("failed to read HTTP/3 request body")?;
        let Some(mut chunk) = next_chunk else {
            break;
        };
        let bytes = chunk.copy_to_bytes(chunk.remaining());
        if body.len().saturating_add(bytes.len()) > max_payload_size {
            send_empty_http3_response(stream, http::StatusCode::PAYLOAD_TOO_LARGE).await?;
            return Ok(());
        }
        body.extend_from_slice(&bytes);
    }

    let method = request.method().as_str().to_owned();
    let http_method = match HttpMethod::from_token(&method) {
        Ok(method) => method,
        Err(_) => {
            let response = http::Response::builder()
                .status(http::StatusCode::METHOD_NOT_ALLOWED)
                .body(())
                .unwrap();
            stream.send_response(response).await?;
            stream.finish().await?;
            return Ok(());
        }
    };

    // Match the TCP server's cached-constant route fast path. With no middleware,
    // these responses are fully precomputed at startup, including global headers.
    // Bypass Request construction, ContextVars, Python dispatch and response
    // conversion; Bytes and header storage remain shared across requests.
    if !middleware_router.has_any_middleware() {
        let path = request.uri().path();
        if let Some(cached) = const_router.get_cached_route(&http_method, path) {
            let include_global_headers = !excluded_response_headers_paths
                .as_ref()
                .as_ref()
                .is_some_and(|paths| paths.contains(path));
            send_cached_response(
                stream,
                &cached,
                http_method == HttpMethod::HEAD,
                include_global_headers,
            )
            .await?;
            return Ok(());
        }
    }

    // Match the TCP request adapter's multipart semantics: Python receives
    // decoded form_data/files and the body contains the concatenated part data.
    let (body, form_data, files) = match parse_multipart_form(request.headers(), &body) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => (body, HashMap::new(), HashMap::new()),
        Err(error) => {
            warn!("Invalid HTTP/3 multipart request: {error:#}");
            send_empty_http3_response(stream, http::StatusCode::BAD_REQUEST).await?;
            return Ok(());
        }
    };

    // Dynamic routes need Robyn's request-header wrapper; cached constant
    // responses above intentionally skip this per-request allocation.
    let mut headers = Headers::new(None);
    for (name, value) in request.headers() {
        if let Ok(value) = value.to_str() {
            headers.append(name.as_str().to_owned(), value.to_owned());
        }
    }

    let uri = request.uri();
    let scheme = uri.scheme_str().unwrap_or("https").to_owned();
    // Servers normally receive :authority in the parsed URI. Retain the Host
    // header fallback for clients/proxies that normalize it separately.
    let host = uri
        .authority()
        .map(|authority| authority.as_str().to_owned())
        .or_else(|| headers.get(String::from("host")))
        .unwrap_or_else(|| remote_address.ip().to_string());
    let path_and_query = uri
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/");
    let (path, query) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let request = Request::from_parts(
        method,
        scheme,
        host,
        path.to_owned(),
        query.to_owned(),
        headers,
        body,
        Some(remote_address.ip().to_string()),
        &global_request_headers,
        Some(form_data),
        Some(files),
    );

    // The QUIC runtime uses different Tokio workers from Robyn's TCP server.
    // Carry the Python asyncio loop and context explicitly into each HTTP/3
    // request so sync/async handlers and ContextVars behave identically.
    let is_head_request = http_method == HttpMethod::HEAD;
    let locals = Python::attach(|py| task_locals.clone_ref(py));
    let response = pyo3_async_runtimes::tokio::scope_local(
        locals,
        dispatch_request(
            request,
            http_method,
            router,
            const_router,
            middleware_router,
            global_response_headers,
            excluded_response_headers_paths,
            true,
        ),
    )
    .await;

    send_response(stream, response, is_head_request).await
}

const MAX_MULTIPART_PARTS: usize = 1024;
const MAX_MULTIPART_PART_HEADERS: usize = 16 * 1024;

/// Keep attacker-controlled Content-Length from causing large eager allocations.
fn initial_request_body_capacity(headers: &http::HeaderMap, max_payload_size: usize) -> usize {
    headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
        .min(max_payload_size)
        .min(MAX_INITIAL_HTTP3_BODY_CAPACITY)
}

/// Decode multipart/form-data in the same shape as Robyn's TCP adapter.
/// The full body has already been bounded by max_payload_size before parsing.
fn parse_multipart_form(
    headers: &http::HeaderMap,
    raw_body: &[u8],
) -> Result<Option<(Vec<u8>, HashMap<String, String>, HashMap<String, Vec<u8>>)>> {
    let Some(content_type) = headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return Ok(None);
    };
    if !content_type.split(';').next().is_some_and(|media_type| {
        media_type
            .trim()
            .eq_ignore_ascii_case("multipart/form-data")
    }) {
        return Ok(None);
    }

    let boundary = parse_header_parameter(content_type, "boundary")
        .ok_or_else(|| anyhow!("multipart/form-data is missing its boundary parameter"))?;
    if boundary.is_empty()
        || boundary.len() > 70
        || boundary.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(anyhow!("multipart boundary is invalid"));
    }

    let mut delimiter = Vec::with_capacity(boundary.len() + 2);
    delimiter.extend_from_slice(b"--");
    delimiter.extend_from_slice(boundary.as_bytes());
    let mut separator = Vec::with_capacity(delimiter.len() + 2);
    separator.extend_from_slice(b"\r\n");
    separator.extend_from_slice(&delimiter);

    let mut form_body = Vec::with_capacity(raw_body.len());
    let mut form_data = HashMap::new();
    let mut files = HashMap::new();
    let (mut position, _) = find_valid_multipart_delimiter(raw_body, &delimiter, 0, false)
        .ok_or_else(|| anyhow!("multipart body does not contain its opening boundary"))?;
    let mut part_count = 0usize;

    loop {
        position += delimiter.len();
        if raw_body
            .get(position..position.saturating_add(2))
            .is_some_and(|suffix| suffix == b"--")
        {
            break;
        }
        if !raw_body
            .get(position..position.saturating_add(2))
            .is_some_and(|suffix| suffix == b"\r\n")
        {
            return Err(anyhow!("multipart boundary is not followed by CRLF"));
        }
        position += 2;

        let header_end = find_bytes(raw_body, b"\r\n\r\n", position)
            .ok_or_else(|| anyhow!("multipart part has an unterminated header block"))?;
        if header_end - position > MAX_MULTIPART_PART_HEADERS {
            return Err(anyhow!(
                "multipart part headers exceed the configured limit"
            ));
        }
        let header_block = &raw_body[position..header_end];
        let mut field_name = String::new();
        let mut file_name = None;
        for line in header_block.split(|byte| *byte == b'\n') {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let Some(colon) = line.iter().position(|byte| *byte == b':') else {
                continue;
            };
            let header_name = std::str::from_utf8(&line[..colon])
                .context("multipart header name is not valid UTF-8")?;
            if header_name.eq_ignore_ascii_case("content-disposition") {
                let value = std::str::from_utf8(&line[colon + 1..])
                    .context("multipart Content-Disposition is not valid UTF-8")?
                    .trim();
                field_name = parse_header_parameter(value, "name").unwrap_or_default();
                file_name = parse_header_parameter(value, "filename");
                break;
            }
        }

        let data_start = header_end + 4;
        let (next_boundary, _) =
            find_valid_multipart_delimiter(raw_body, &separator, data_start, true)
                .ok_or_else(|| anyhow!("multipart body is missing its closing boundary"))?;
        let data = &raw_body[data_start..next_boundary];
        form_body.extend_from_slice(data);
        if let Some(file_name) = file_name {
            // Preserve the keying convention of Request::from_actix_request,
            // which indexes uploaded files by the client-supplied filename.
            files.insert(file_name, data.to_vec());
        } else if let Ok(text) = std::str::from_utf8(data) {
            form_data.insert(field_name, text.to_owned());
        }

        part_count += 1;
        if part_count > MAX_MULTIPART_PARTS {
            return Err(anyhow!("multipart request contains too many parts"));
        }

        // Skip the CRLF prefix and consume the next "--boundary".
        position = next_boundary + 2;
        if raw_body.get(position..position.saturating_add(delimiter.len()))
            != Some(delimiter.as_slice())
        {
            return Err(anyhow!("multipart boundary parsing lost synchronization"));
        }
    }

    Ok(Some((form_body, form_data, files)))
}

/// Find a boundary delimiter only when it is followed by CRLF or the final "--".
fn find_valid_multipart_delimiter(
    body: &[u8],
    delimiter: &[u8],
    from: usize,
    delimiter_includes_crlf: bool,
) -> Option<(usize, bool)> {
    let mut search_from = from;
    loop {
        let index = find_bytes(body, delimiter, search_from)?;
        if !delimiter_includes_crlf && index > 0 {
            // A malformed candidate can begin at byte offset one; check the
            // prefix length before slicing so hostile input cannot underflow.
            if index < 2 || body.get(index - 2..index) != Some(&b"\r\n"[..]) {
                search_from = index.saturating_add(1);
                continue;
            }
        }
        let suffix_start = index + delimiter.len();
        let suffix = body.get(suffix_start..suffix_start.saturating_add(2))?;
        let is_final = suffix == b"--";
        if is_final || suffix == b"\r\n" {
            return Some((index, is_final));
        }
        search_from = index.saturating_add(1);
    }
}

/// Read one semicolon-delimited MIME parameter, including quoted values.
fn parse_header_parameter(header_value: &str, parameter_name: &str) -> Option<String> {
    let mut parameters = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (index, character) in header_value.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes && character == '\\' {
            escaped = true;
        } else if character == '"' {
            in_quotes = !in_quotes;
        } else if character == ';' && !in_quotes {
            parameters.push(&header_value[start..index]);
            start = index + character.len_utf8();
        }
    }
    parameters.push(&header_value[start..]);

    for parameter in parameters.into_iter().skip(1) {
        let Some((name, raw_value)) = parameter.trim().split_once('=') else {
            continue;
        };
        if !name.trim().eq_ignore_ascii_case(parameter_name) {
            continue;
        }
        let raw_value = raw_value.trim();
        if raw_value.starts_with('"') && raw_value.ends_with('"') && raw_value.len() >= 2 {
            let inner = &raw_value[1..raw_value.len() - 1];
            let mut value = String::with_capacity(inner.len());
            let mut escaped = false;
            for character in inner.chars() {
                if escaped {
                    value.push(character);
                    escaped = false;
                } else if character == '\\' {
                    escaped = true;
                } else {
                    value.push(character);
                }
            }
            if escaped {
                value.push('\\');
            }
            return Some(value);
        }
        return Some(raw_value.to_owned());
    }
    None
}

fn find_bytes(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if needle.is_empty() || from > haystack.len() || needle.len() > haystack.len() - from {
        return None;
    }
    haystack[from..]
        .windows(needle.len())
        .position(|window| window == needle)
        .map(|offset| from + offset)
}

fn request_body_exceeds_limit(headers: &http::HeaderMap, max_payload_size: usize) -> bool {
    headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|length| length > max_payload_size)
}

fn response_body_forbidden(status: u16, head_request: bool) -> bool {
    head_request || (100..200).contains(&status) || matches!(status, 204 | 205 | 304)
}

async fn send_cached_response(
    stream: &mut H3RequestStream,
    cached: &crate::routers::const_router::CachedResponse,
    head_request: bool,
    include_global_headers: bool,
) -> Result<()> {
    let status = match http::StatusCode::from_u16(cached.status.as_u16()) {
        Ok(status) if (200..=599).contains(&status.as_u16()) => status,
        _ => http::StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut wire_response = http::Response::builder().status(status).body(())?;
    let cached_headers = cached.headers_for_http3(include_global_headers);

    // The const-route encoder prevalidates headers once at startup. Still
    // enforce the complete HTTP/3 hop-by-hop rules at send time, because
    // Connection tokens can nominate a field added later by global headers
    // (or a route field nominated by a global Connection header).
    let connection_tokens: HashSet<String> = cached_headers
        .iter()
        .filter(|(name, _)| name == http::header::CONNECTION)
        .flat_map(|(_, value)| value.to_str().unwrap_or("").split(',').map(str::trim))
        .filter(|token| !token.is_empty())
        .map(str::to_ascii_lowercase)
        .collect();

    for (name, value) in cached_headers {
        if matches!(
            name.as_str(),
            "connection"
                | "keep-alive"
                | "proxy-connection"
                | "transfer-encoding"
                | "upgrade"
                | "te"
        ) || connection_tokens.contains(name.as_str())
        {
            continue;
        }
        wire_response
            .headers_mut()
            .append(name.clone(), value.clone());
    }

    stream.send_response(wire_response).await?;
    if !response_body_forbidden(status.as_u16(), head_request) && !cached.body.is_empty() {
        stream.send_data(cached.body.clone()).await?;
    }
    stream.finish().await?;
    Ok(())
}

async fn send_response(
    stream: &mut H3RequestStream,
    response: ResponseType,
    head_request: bool,
) -> Result<()> {
    match response {
        ResponseType::Standard(response) => {
            let wire_response =
                response_to_http3(response.status_code, &response.headers, &response.cookies);
            stream.send_response(wire_response).await?;
            let body_forbidden = response_body_forbidden(response.status_code, head_request);
            if !body_forbidden && !response.description.is_empty() {
                stream.send_data(Bytes::from(response.description)).await?;
            }
            stream.finish().await?;
        }
        ResponseType::Streaming(response) => {
            let wire_response =
                response_to_http3(response.status_code, &response.headers, &Cookies::new());
            stream.send_response(wire_response).await?;

            let body_forbidden = response_body_forbidden(response.status_code, head_request);
            if body_forbidden {
                stream.finish().await?;
                return Ok(());
            }

            // Advance the Python generator on Tokio's bounded blocking pool,
            // then release that thread while QUIC sends the chunk. A slow client
            // must not pin a blocking thread and starve synchronous Python handlers.
            let mut generator = response.content_generator;
            loop {
                let next_chunk = tokio::task::spawn_blocking(move || {
                    next_python_chunk(generator)
                })
                .await?;
                match next_chunk {
                    Ok(Some((chunk, next_generator))) => {
                        generator = next_generator;
                        if !chunk.is_empty() {
                            stream.send_data(Bytes::from(chunk)).await?;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        // The response headers may already be on the wire, so
                        // a generator exception cannot be converted into a
                        // normal 500. Reset the stream instead of silently
                        // sending a successful-looking truncated response.
                        warn!("HTTP/3 streaming response generator failed: {error}");
                        stream.stop_stream(h3::error::Code::H3_INTERNAL_ERROR);
                        return Ok(());
                    }
                }
            }
            stream.finish().await?;
        }
    }
    Ok(())
}

fn response_to_http3(status: u16, headers: &Headers, cookies: &Cookies) -> http::Response<()> {
    // A final HTTP/3 response cannot be a 1xx informational response. Robyn's
    // response API exposes a single final response, so map such statuses to a
    // server error rather than emitting an incomplete exchange.
    let status = match http::StatusCode::from_u16(status) {
        // HTTP's defined status-code range is 200-599 for a final response.
        // The http crate permits 600-999 as syntactically three-digit values,
        // but those are not valid HTTP response status codes.
        Ok(status) if (200..=599).contains(&status.as_u16()) => status,
        _ => http::StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut builder = http::Response::builder().status(status);

    // Connection is forbidden in HTTP/3. Also remove every field it nominates,
    // as required for hop-by-hop fields, even if the Connection header itself
    // is stripped. TE is request-only (and only permits "trailers").
    let mut connection_tokens = HashSet::new();
    if let Some(values) = headers.headers.get("connection") {
        for value in values.iter() {
            for token in value
                .split(',')
                .map(str::trim)
                .filter(|token| !token.is_empty())
            {
                if http::header::HeaderName::from_bytes(token.as_bytes()).is_ok() {
                    connection_tokens.insert(token.to_ascii_lowercase());
                }
            }
        }
    }

    // Iterate the underlying multimap directly. `multi_items()` clones every
    // name/value into a temporary Vec for each response; avoid that allocation
    // and validate each header name only once, regardless of duplicate values.
    for entry in headers.headers.iter() {
        let name = entry.key();
        if matches!(
            name.as_str(),
            "connection"
                | "keep-alive"
                | "proxy-connection"
                | "transfer-encoding"
                | "upgrade"
                | "te"
        ) || connection_tokens.contains(name)
        {
            continue;
        }
        let Ok(header_name) = http::header::HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        for value in entry.value() {
            if let Ok(header_value) = http::header::HeaderValue::from_str(value) {
                builder = builder.header(header_name.clone(), header_value);
            }
        }
    }

    for (name, cookie) in &cookies.cookies {
        match cookie.to_header_value(name) {
            Ok(value) => builder = builder.header(http::header::SET_COOKIE, value),
            Err(error) => warn!("Skipping invalid Set-Cookie value for {name}: {error}"),
        }
    }

    builder.body(()).unwrap_or_else(|_| http::Response::new(()))
}

fn next_python_chunk(
    generator: Py<PyAny>,
) -> std::result::Result<Option<(Vec<u8>, Py<PyAny>)>, String> {
    Python::attach(|py| {
        let output = match generator.bind(py).call_method0("__next__") {
            Ok(output) => output,
            Err(error) if error.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) => {
                return Ok(None);
            }
            Err(error) => return Err(error.to_string()),
        };

        if let Ok(bytes) = output.cast::<PyBytes>() {
            Ok(Some((bytes.as_bytes().to_vec(), generator)))
        } else if let Ok(text) = output.extract::<String>() {
            Ok(Some((text.into_bytes(), generator)))
        } else {
            Err(
                "HTTP/3 streaming response generator yielded a value other than str or bytes"
                    .to_owned(),
            )
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_removes_connection_specific_headers_and_preserves_duplicates() {
        let mut headers = Headers::new(None);
        headers.append("x-trace-id".to_owned(), "first".to_owned());
        headers.append("x-trace-id".to_owned(), "second".to_owned());
        headers.set("connection".to_owned(), "close".to_owned());
        headers.set("transfer-encoding".to_owned(), "chunked".to_owned());
        headers.set("content-type".to_owned(), "application/json".to_owned());

        let response = response_to_http3(200, &headers, &Cookies::new());

        assert_eq!(response.status(), http::StatusCode::OK);
        assert!(response.headers().get(http::header::CONNECTION).is_none());
        assert!(response
            .headers()
            .get(http::header::TRANSFER_ENCODING)
            .is_none());
        assert_eq!(response.headers().get_all("x-trace-id").iter().count(), 2);
        assert_eq!(
            response.headers().get(http::header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
    }

    #[test]
    fn response_encoder_rejects_informational_and_invalid_status_codes() {
        let headers = Headers::new(None);
        let cookies = Cookies::new();

        for status in [0, 99, 100, 103, 199, 600, u16::MAX] {
            let response = response_to_http3(status, &headers, &cookies);
            assert_eq!(
                response.status(),
                http::StatusCode::INTERNAL_SERVER_ERROR,
                "status {status} must not be encoded as a final HTTP/3 response"
            );
        }
    }

    #[test]
    fn response_encoder_preserves_valid_empty_status_responses() {
        let headers = Headers::new(None);
        let response = response_to_http3(204, &headers, &Cookies::new());
        assert_eq!(response.status(), http::StatusCode::NO_CONTENT);
    }

    #[test]
    fn multipart_boundary_search_handles_short_malformed_prefixes() {
        assert_eq!(
            find_valid_multipart_delimiter(b"x--boundary\r\n", b"--boundary", 0, false),
            None
        );
        assert_eq!(
            find_valid_multipart_delimiter(b"--boundary\r\n", b"--boundary", 0, false),
            Some((0, false))
        );
    }

    #[test]
    fn multipart_parser_extracts_text_fields_files_and_concatenated_body() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "multipart/form-data; boundary=RobynBoundary"
                .parse()
                .unwrap(),
        );
        let body = concat!(
            "--RobynBoundary\r\n",
            "Content-Disposition: form-data; name=\"username\"\r\n",
            "Content-Type: text/plain; charset=utf-8\r\n",
            "\r\n",
            "robyn\r\n",
            "--RobynBoundary\r\n",
            "Content-Disposition: form-data; name=\"upload\"; filename=\"hello.txt\"\r\n",
            "Content-Type: text/plain\r\n",
            "\r\n",
            "hello file\r\n",
            "--RobynBoundary--\r\n"
        );

        let (body, form_data, files) = parse_multipart_form(&headers, body.as_bytes())
            .unwrap()
            .unwrap();

        assert_eq!(form_data.get("username").map(String::as_str), Some("robyn"));
        assert_eq!(
            files.get("hello.txt").map(Vec::as_slice),
            Some(b"hello file".as_slice())
        );
        assert_eq!(body, b"robynhello file");
    }

    #[test]
    fn multipart_parser_supports_quoted_boundaries_and_rejects_malformed_input() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            "Multipart/Form-Data; charset=utf-8; boundary=\"quoted-boundary\""
                .parse()
                .unwrap(),
        );
        assert!(parse_multipart_form(&headers, b"not multipart").is_err());

        headers.insert(
            http::header::CONTENT_TYPE,
            "application/json".parse().unwrap(),
        );
        assert!(parse_multipart_form(&headers, b"{}").unwrap().is_none());
    }

    #[test]
    fn declared_request_body_is_rejected_before_receiving_when_oversized() {
        let mut headers = http::HeaderMap::new();
        assert!(!request_body_exceeds_limit(&headers, 1024));

        headers.insert(http::header::CONTENT_LENGTH, "1024".parse().unwrap());
        assert!(!request_body_exceeds_limit(&headers, 1024));

        headers.insert(http::header::CONTENT_LENGTH, "1025".parse().unwrap());
        assert!(request_body_exceeds_limit(&headers, 1024));

        headers.insert(http::header::CONTENT_LENGTH, "invalid".parse().unwrap());
        assert!(!request_body_exceeds_limit(&headers, 1024));
    }

    #[test]
    fn untrusted_content_length_does_not_control_large_initial_allocation() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_LENGTH,
            usize::MAX.to_string().parse().unwrap(),
        );

        assert_eq!(
            initial_request_body_capacity(&headers, usize::MAX),
            MAX_INITIAL_HTTP3_BODY_CAPACITY
        );
        assert_eq!(initial_request_body_capacity(&headers, 1024), 1024);

        headers.insert(http::header::CONTENT_LENGTH, "invalid".parse().unwrap());
        assert_eq!(initial_request_body_capacity(&headers, usize::MAX), 0);
    }

    #[test]
    fn response_encoder_drops_te_and_connection_nominated_headers() {
        let mut headers = Headers::new(None);
        headers.set(
            "connection".to_owned(),
            "x-hop, content-language".to_owned(),
        );
        headers.set("x-hop".to_owned(), "must-not-be-forwarded".to_owned());
        headers.set(
            "content-language".to_owned(),
            "must-not-be-forwarded".to_owned(),
        );
        headers.set("te".to_owned(), "trailers".to_owned());
        headers.set("x-end-to-end".to_owned(), "kept".to_owned());

        let response = response_to_http3(200, &headers, &Cookies::new());

        assert!(response.headers().get("connection").is_none());
        assert!(response.headers().get("x-hop").is_none());
        assert!(response.headers().get("content-language").is_none());
        assert!(response.headers().get("te").is_none());
        assert_eq!(response.headers().get("x-end-to-end").unwrap(), "kept");
    }

    #[test]
    fn cached_response_header_filter_applies_connection_tokens_across_all_headers() {
        let headers = vec![
            (
                http::header::CONNECTION,
                http::HeaderValue::from_static("x-route, x-global"),
            ),
            (
                http::header::HeaderName::from_static("x-route"),
                http::HeaderValue::from_static("route"),
            ),
            (
                http::header::HeaderName::from_static("x-global"),
                http::HeaderValue::from_static("global"),
            ),
            (
                http::header::HeaderName::from_static("x-safe"),
                http::HeaderValue::from_static("safe"),
            ),
        ];
        let connection_tokens: HashSet<String> = headers
            .iter()
            .filter(|(name, _)| name == http::header::CONNECTION)
            .flat_map(|(_, value)| value.to_str().unwrap().split(',').map(str::trim))
            .map(str::to_ascii_lowercase)
            .collect();
        let forwarded: Vec<_> = headers
            .iter()
            .filter(|(name, _)| {
                !matches!(
                    name.as_str(),
                    "connection"
                        | "keep-alive"
                        | "proxy-connection"
                        | "transfer-encoding"
                        | "upgrade"
                        | "te"
                ) && !connection_tokens.contains(name.as_str())
            })
            .map(|(name, _)| name.as_str())
            .collect();

        assert_eq!(forwarded, vec!["x-safe"]);
    }

    #[test]
    fn body_forbidden_statuses_match_http_semantics() {
        assert!(response_body_forbidden(200, true));
        for status in 100..200 {
            assert!(response_body_forbidden(status, false));
        }
        for status in [204, 205, 304] {
            assert!(response_body_forbidden(status, false));
        }
        assert!(!response_body_forbidden(200, false));
        assert!(!response_body_forbidden(206, false));
    }
}
