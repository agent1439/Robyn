//! Python-facing WebTransport session and stream handles.
//!
//! The QUIC/HTTP3 driver owns the actual h3-webtransport session. Python
//! receives bounded channels for incoming streams/datagrams and sends commands
//! to that driver. This keeps the non-Send HTTP/3 connection state on one Tokio
//! task while allowing Python handlers to await multiple independent operations.

use std::sync::Arc;

use bytes::Bytes;
use h3_quinn::{RecvStream as QuicRecvStream, SendStream as QuicSendStream};
use h3_webtransport::stream::{RecvStream, SendStream};
use pyo3::{
    exceptions::{PyIOError, PyRuntimeError, PyValueError},
    prelude::*,
    types::PyBytes,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, oneshot, Mutex},
};

pub(crate) type WebTransportRecv = RecvStream<QuicRecvStream, Bytes>;
pub(crate) type WebTransportSend = SendStream<QuicSendStream<Bytes>, Bytes>;

const EVENT_BUFFER_CAPACITY: usize = 64;
const MAX_READ_SIZE: usize = 1024 * 1024;
// Avoid copying arbitrarily large unreliable payloads before Quinn applies its
// negotiated path-MTU limit. Applications should use streams for larger data.
const MAX_DATAGRAM_SIZE: usize = 64 * 1024;

fn validate_datagram_size(payload_length: usize) -> PyResult<()> {
    if payload_length > MAX_DATAGRAM_SIZE {
        return Err(PyValueError::new_err(format!(
            "WebTransport datagrams are limited to {MAX_DATAGRAM_SIZE} bytes; use a stream for larger payloads"
        )));
    }
    Ok(())
}

/// Commands sent from a Python WebTransport session handle to its QUIC driver.
pub(crate) enum WebTransportCommand {
    OpenBi(oneshot::Sender<Result<(WebTransportSend, WebTransportRecv), String>>),
    OpenUni(oneshot::Sender<Result<WebTransportSend, String>>),
    SendDatagram(Bytes, oneshot::Sender<Result<(), String>>),
    Drain(oneshot::Sender<Result<(), String>>),
    Close {
        code: u32,
        reason: String,
        response: oneshot::Sender<Result<(), String>>,
    },
}

/// Channels connecting one Python session handle to one native session driver.
pub(crate) struct WebTransportSessionChannels {
    pub command_rx: mpsc::Receiver<WebTransportCommand>,
    pub bidirectional_tx: mpsc::Sender<(WebTransportSend, WebTransportRecv)>,
    pub unidirectional_tx: mpsc::Sender<WebTransportRecv>,
    pub datagram_tx: mpsc::Sender<Bytes>,
}

/// A WebTransport session exposed to Python.
///
/// Create sessions using `@app.web_transport("/path")`. The handler receives
/// the session through `request.webtransport` (or a typed `webtransport`
/// parameter). Stream acceptance and session operations are awaitable.
#[pyclass(name = "WebTransportSession")]
pub struct PyWebTransportSession {
    command_tx: mpsc::Sender<WebTransportCommand>,
    bidirectional_rx: Arc<Mutex<mpsc::Receiver<(WebTransportSend, WebTransportRecv)>>>,
    unidirectional_rx: Arc<Mutex<mpsc::Receiver<WebTransportRecv>>>,
    datagram_rx: Arc<Mutex<mpsc::Receiver<Bytes>>>,
}

impl PyWebTransportSession {
    pub(crate) fn new() -> (Self, WebTransportSessionChannels) {
        let (command_tx, command_rx) = mpsc::channel(EVENT_BUFFER_CAPACITY);
        let (bidirectional_tx, bidirectional_rx) = mpsc::channel(EVENT_BUFFER_CAPACITY);
        let (unidirectional_tx, unidirectional_rx) = mpsc::channel(EVENT_BUFFER_CAPACITY);
        let (datagram_tx, datagram_rx) = mpsc::channel(EVENT_BUFFER_CAPACITY);

        (
            Self {
                command_tx,
                bidirectional_rx: Arc::new(Mutex::new(bidirectional_rx)),
                unidirectional_rx: Arc::new(Mutex::new(unidirectional_rx)),
                datagram_rx: Arc::new(Mutex::new(datagram_rx)),
            },
            WebTransportSessionChannels {
                command_rx,
                bidirectional_tx,
                unidirectional_tx,
                datagram_tx,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webtransport_datagrams_are_bounded_before_copying() {
        assert!(validate_datagram_size(MAX_DATAGRAM_SIZE).is_ok());
        assert!(validate_datagram_size(MAX_DATAGRAM_SIZE + 1).is_err());
    }
}

#[pymethods]
impl PyWebTransportSession {
    /// Wait for the next client-initiated bidirectional stream.
    pub fn accept_bi<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = Arc::clone(&self.bidirectional_rx);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (send, recv) = receiver
                .lock()
                .await
                .recv()
                .await
                .ok_or_else(|| PyRuntimeError::new_err("WebTransport session is closed"))?;
            Python::attach(|py| {
                Py::new(py, PyWebTransportStream::from_bidi(send, recv))
                    .map(|stream| stream.into_any())
            })
        })
    }

    /// Wait for the next client-initiated unidirectional receive stream.
    pub fn accept_uni<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = Arc::clone(&self.unidirectional_rx);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let recv = receiver
                .lock()
                .await
                .recv()
                .await
                .ok_or_else(|| PyRuntimeError::new_err("WebTransport session is closed"))?;
            Python::attach(|py| {
                Py::new(py, PyWebTransportStream::from_recv(recv)).map(|stream| stream.into_any())
            })
        })
    }

    /// Wait for the next QUIC datagram belonging to this session.
    pub fn recv_datagram<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = Arc::clone(&self.datagram_rx);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let datagram = receiver
                .lock()
                .await
                .recv()
                .await
                .ok_or_else(|| PyRuntimeError::new_err("WebTransport session is closed"))?;
            Python::attach(|py| Ok(PyBytes::new(py, &datagram).unbind()))
        })
    }

    /// Send a QUIC datagram. Datagrams are unreliable and may be dropped.
    pub fn send_datagram<'py>(
        &self,
        py: Python<'py>,
        payload: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        validate_datagram_size(payload.as_bytes().len())?;
        let command_tx = self.command_tx.clone();
        let payload = Bytes::copy_from_slice(payload.as_bytes());
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx
                .send(WebTransportCommand::SendDatagram(payload, response_tx))
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session is closed"))?;
            response_rx
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport datagram driver stopped"))?
                .map_err(PyRuntimeError::new_err)?;
            Ok(())
        })
    }

    /// Open a server-initiated bidirectional stream.
    pub fn open_bi<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let command_tx = self.command_tx.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx
                .send(WebTransportCommand::OpenBi(response_tx))
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session is closed"))?;
            let (send, recv) = response_rx
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport stream opener stopped"))?
                .map_err(PyRuntimeError::new_err)?;
            Python::attach(|py| {
                Py::new(py, PyWebTransportStream::from_bidi(send, recv))
                    .map(|stream| stream.into_any())
            })
        })
    }

    /// Open a server-initiated unidirectional send stream.
    pub fn open_uni<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let command_tx = self.command_tx.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx
                .send(WebTransportCommand::OpenUni(response_tx))
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session is closed"))?;
            let send = response_rx
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport stream opener stopped"))?
                .map_err(PyRuntimeError::new_err)?;
            Python::attach(|py| {
                Py::new(py, PyWebTransportStream::from_send(send)).map(|stream| stream.into_any())
            })
        })
    }

    /// Ask the peer to close the session gracefully while keeping the session usable.
    pub fn drain<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let command_tx = self.command_tx.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx
                .send(WebTransportCommand::Drain(response_tx))
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session is closed"))?;
            response_rx
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session driver stopped"))?
                .map_err(PyRuntimeError::new_err)?;
            Ok(())
        })
    }

    /// Close the WebTransport session with an application error code and reason.
    #[pyo3(signature = (code=0, reason=""))]
    pub fn close<'py>(
        &self,
        py: Python<'py>,
        code: u32,
        reason: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let command_tx = self.command_tx.clone();
        let reason = reason.to_owned();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx
                .send(WebTransportCommand::Close {
                    code,
                    reason,
                    response: response_tx,
                })
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session is closed"))?;
            response_rx
                .await
                .map_err(|_| PyRuntimeError::new_err("WebTransport session driver stopped"))?
                .map_err(PyRuntimeError::new_err)?;
            Ok(())
        })
    }
}

/// A bidirectional or unidirectional WebTransport stream.
///
/// Use `await stream.read()`, `await stream.write(data)`, and
/// `await stream.finish()`. A receive-only stream rejects writes; a send-only
/// stream rejects reads.
#[pyclass(name = "WebTransportStream")]
pub struct PyWebTransportStream {
    reader: Option<Arc<Mutex<WebTransportRecv>>>,
    writer: Option<Arc<Mutex<WebTransportSend>>>,
}

impl PyWebTransportStream {
    pub(crate) fn from_bidi(send: WebTransportSend, recv: WebTransportRecv) -> Self {
        Self {
            reader: Some(Arc::new(Mutex::new(recv))),
            writer: Some(Arc::new(Mutex::new(send))),
        }
    }

    pub(crate) fn from_recv(recv: WebTransportRecv) -> Self {
        Self {
            reader: Some(Arc::new(Mutex::new(recv))),
            writer: None,
        }
    }

    pub(crate) fn from_send(send: WebTransportSend) -> Self {
        Self {
            reader: None,
            writer: Some(Arc::new(Mutex::new(send))),
        }
    }
}

#[pymethods]
impl PyWebTransportStream {
    /// Read up to `max_bytes` from the stream. Returns empty bytes on EOF.
    #[pyo3(signature = (max_bytes=65536))]
    pub fn read<'py>(&self, py: Python<'py>, max_bytes: usize) -> PyResult<Bound<'py, PyAny>> {
        let reader = self
            .reader
            .as_ref()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err("This WebTransport stream is send-only"))?;
        let max_bytes = max_bytes.clamp(1, MAX_READ_SIZE);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut buffer = vec![0; max_bytes];
            let length = reader
                .lock()
                .await
                .read(&mut buffer)
                .await
                .map_err(|error| PyIOError::new_err(error.to_string()))?;
            buffer.truncate(length);
            Python::attach(|py| Ok(PyBytes::new(py, &buffer).unbind()))
        })
    }

    /// Write bytes to a bidirectional or send-only stream.
    pub fn write<'py>(
        &self,
        py: Python<'py>,
        payload: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let writer =
            self.writer.as_ref().cloned().ok_or_else(|| {
                PyRuntimeError::new_err("This WebTransport stream is receive-only")
            })?;
        let payload = payload.as_bytes().to_vec();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            writer
                .lock()
                .await
                .write_all(&payload)
                .await
                .map_err(|error| PyIOError::new_err(error.to_string()))?;
            Ok(())
        })
    }

    /// Finish the send side of this stream.
    pub fn finish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let writer =
            self.writer.as_ref().cloned().ok_or_else(|| {
                PyRuntimeError::new_err("This WebTransport stream is receive-only")
            })?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            writer
                .lock()
                .await
                .shutdown()
                .await
                .map_err(|error| PyIOError::new_err(error.to_string()))?;
            Ok(())
        })
    }
}
