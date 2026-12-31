//! SDK-private byte transport, bounded JSONL, and full-duplex RPC.
//! No Server implementation is imported; common behavior is checked by conformance.
pub(crate) mod local;

use moly_protocol::{Body, MAX_FRAME_BYTES, Message, ProtocolError, VERSION};
use serde_json::Value;
use std::{
    collections::HashMap,
    future::poll_fn,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;

/// Recoverable wire or remote semantic error. Payloads are deliberately excluded.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Underlying stream failed.
    #[error("stream I/O failed")]
    Io(#[from] std::io::Error),
    /// Invalid framing, encoding, version, or envelope.
    #[error("invalid protocol frame: {0}")]
    Frame(&'static str),
    /// Peer closed or its bounded queues were exhausted.
    #[error("connection closed")]
    Closed,
    /// Too many concurrent outstanding requests.
    #[error("outstanding request limit reached")]
    Busy,
    /// Remote operation rejected the request.
    #[error("{0}")]
    Remote(#[from] ProtocolError),
}
/// Read exactly one LF-delimited object without unbounded buffering.
pub async fn read_frame<R: AsyncBufRead + Unpin>(reader: &mut R) -> Result<Option<Message>, Error> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if frame.is_empty() {
                Ok(None)
            } else {
                Err(Error::Frame("partial frame at EOF"))
            };
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let count = newline.unwrap_or(available.len());
        if frame.len() + count > MAX_FRAME_BYTES {
            return Err(Error::Frame("frame too large"));
        }
        frame.extend_from_slice(&available[..count]);
        reader.consume(count + usize::from(newline.is_some()));
        if newline.is_some() {
            let value = moly_protocol::decode_agent_json(&frame)
                .map_err(|_| Error::Frame("invalid UTF-8 or JSON"))?;
            if !value.is_object() {
                return Err(Error::Frame("expected JSON object"));
            }
            let message: Message =
                serde_json::from_value(value).map_err(|_| Error::Frame("invalid envelope"))?;
            if message.version != VERSION {
                return Err(Error::Frame("unsupported version"));
            }
            return Ok(Some(message));
        }
    }
}
/// Encode one bounded frame; only the connection's writer task writes it.
pub fn encode_frame(message: &Message) -> Result<Vec<u8>, Error> {
    let mut bytes =
        serde_json::to_vec(message).map_err(|_| Error::Frame("cannot encode envelope"))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(Error::Frame("frame too large"));
    }
    bytes.push(b'\n');
    Ok(bytes)
}

const QUEUE: usize = 128;
type Deliver = Box<dyn FnOnce(Result<Value, Error>) + Send>;

// A predictable correlation ID is not evidence of sending the request.
// Serialize reply admission only with a single nonblocking poll_write,
// never across an await or while holding the pending map lock.
#[derive(Default)]
struct Progress {
    sent: bool,
    premature: bool,
}

struct Dispatch {
    progress: Mutex<Progress>,
    unsent: CancellationToken,
}

impl Dispatch {
    fn accept(&self) -> bool {
        let mut progress = self.progress.lock().expect("dispatch lock not poisoned");
        if progress.sent {
            return true;
        }
        progress.premature = true;
        drop(progress);
        self.unsent.cancel();
        false
    }

    async fn write(&self, writer: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let first = remaining.len() == bytes.len();
            let write = poll_fn(|cx| {
                let mut progress = self.progress.lock().expect("dispatch lock not poisoned");
                if first && (progress.premature || self.unsent.is_cancelled()) {
                    return std::task::Poll::Ready(Ok(None));
                }
                let n = std::task::ready!(Pin::new(&mut *writer).poll_write(cx, remaining))?;
                progress.sent = n == remaining.len();
                std::task::Poll::Ready(Ok(Some(n)))
            });
            // A partial frame must finish or close the connection.
            let n: io::Result<_> = tokio::select! {
                biased;
                _ = self.unsent.cancelled(), if first => return Ok(()),
                result = write => result,
            };
            match n? {
                None => return Ok(()),
                Some(0) => return Err(io::ErrorKind::WriteZero.into()),
                Some(n) => remaining = &remaining[n..],
            }
        }
        writer.flush().await
    }
}

struct Write {
    bytes: Vec<u8>,
    dispatch: Option<Arc<Dispatch>>,
    flushed: Option<oneshot::Sender<()>>,
}
struct Inner {
    writer: mpsc::Sender<Write>,
    pending: Mutex<HashMap<u64, Deliver>>,
    next_id: AtomicU64,
    closed: CancellationToken,
}
/// Cloneable, full-duplex wire peer with independent request correlation.
#[derive(Clone)]
pub struct Peer(Arc<Inner>);
/// Uncorrelated messages for the application dispatcher.
#[derive(Debug)]
pub enum Incoming {
    /// Dispatch concurrently; responses may arrive out of order.
    Request {
        /// Correlation ID.
        id: u64,
        /// Semantic operation.
        method: String,
        /// Typed by the application.
        params: Value,
    },
    /// Unsolicited notification.
    Event {
        /// Event stream name.
        event: String,
        /// Typed by the application.
        params: Value,
    },
}
/// Bounded application inbox. Dropping it closes the connection.
pub struct Inbox {
    receiver: mpsc::Receiver<Incoming>,
    peer: Peer,
}
impl Inbox {
    /// Receive the next request/event; None means disconnection.
    pub async fn recv(&mut self) -> Option<Incoming> {
        self.receiver.recv().await
    }
}
impl Drop for Inbox {
    fn drop(&mut self) {
        self.peer.close();
    }
}

struct PendingGuard {
    peer: Peer,
    id: u64,
}
impl Drop for PendingGuard {
    fn drop(&mut self) {
        // Dropping the sender may synchronously wake a reentrant caller.
        drop(self.peer.take_pending(self.id));
    }
}
impl Peer {
    /// Start one reader and exactly one writer for a connected byte stream.
    pub fn spawn<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(stream: S) -> (Self, Inbox) {
        let (reader, mut writer) = tokio::io::split(stream);
        let (tx, mut rx) = mpsc::channel::<Write>(QUEUE);
        let (incoming_tx, incoming_rx) = mpsc::channel(QUEUE);
        let peer = Self(Arc::new(Inner {
            writer: tx,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            closed: CancellationToken::new(),
        }));
        let writer_peer = peer.clone();
        tokio::spawn(async move {
            loop {
                let write = tokio::select! {
                    biased;
                    _ = writer_peer.closed() => break,
                    value = rx.recv() => match value { Some(value) => value, None => break },
                };
                let result = tokio::select! {
                    biased;
                    _ = writer_peer.closed() => break,
                    result = async {
                        if let Some(dispatch) = write.dispatch {
                            dispatch.write(&mut writer, &write.bytes).await
                        } else {
                            writer.write_all(&write.bytes).await?;
                            writer.flush().await
                        }
                    } => result,
                };
                if result.is_err() {
                    break;
                }
                if let Some(ack) = write.flushed {
                    let _ = ack.send(());
                }
            }
            writer_peer.close();
            let _ = writer.shutdown().await;
        });
        let reader_peer = peer.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(reader);
            loop {
                let frame = tokio::select! {
                    _ = reader_peer.closed() => break,
                    frame = read_frame(&mut reader) => frame,
                };
                let message = match frame {
                    Ok(Some(message)) => message,
                    Ok(None) => break,
                    Err(_) => {
                        reader_peer
                            .fatal("invalid_frame", "malformed, oversized, or incomplete frame")
                            .await;
                        break;
                    }
                };
                match message.body {
                    Body::Response { id, result } => reader_peer.complete(id, Ok(result)),
                    Body::Error {
                        id: Some(id),
                        error,
                    } => reader_peer.complete(id, Err(Error::Remote(error))),
                    Body::Error { id: None, .. } => break,
                    Body::Request { id, method, params } => {
                        if incoming_tx
                            .try_send(Incoming::Request { id, method, params })
                            .is_err()
                        {
                            reader_peer
                                .fatal("slow_consumer", "application inbox exhausted")
                                .await;
                            break;
                        }
                    }
                    Body::Event { event, params } => {
                        if incoming_tx
                            .try_send(Incoming::Event { event, params })
                            .is_err()
                        {
                            reader_peer
                                .fatal("slow_consumer", "application inbox exhausted")
                                .await;
                            break;
                        }
                    }
                }
            }
            reader_peer.close();
        });
        (
            peer.clone(),
            Inbox {
                receiver: incoming_rx,
                peer,
            },
        )
    }
    fn take_pending(&self, id: u64) -> Option<Deliver> {
        self.0
            .pending
            .lock()
            .expect("pending lock not poisoned")
            .remove(&id)
    }
    fn complete(&self, id: u64, value: Result<Value, Error>) {
        if let Some(deliver) = self.take_pending(id) {
            deliver(value);
        }
        // Late replies to cancelled requests are harmless, never new requests.
    }
    async fn send(&self, body: Body, dispatch: Option<Arc<Dispatch>>) -> Result<(), Error> {
        let bytes = encode_frame(&Message::new(body))?;
        tokio::select! {
            biased;
            _ = self.closed() => Err(Error::Closed),
            result = self.0.writer.send(Write { bytes, dispatch, flushed: None }) => result.map_err(|_| Error::Closed),
        }
    }
    async fn fatal(&self, code: &str, description: &str) {
        let (tx, rx) = oneshot::channel();
        if let Ok(bytes) = encode_frame(&Message::new(Body::Error {
            id: None,
            error: ProtocolError::new(code, description),
        })) {
            // A malicious peer must not keep a decoder alive by refusing to read.
            let send = async {
                self.0
                    .writer
                    .send(Write {
                        bytes,
                        dispatch: None,
                        flushed: Some(tx),
                    })
                    .await
                    .map_err(|_| Error::Closed)?;
                rx.await.map_err(|_| Error::Closed)
            };
            let _ = tokio::time::timeout(std::time::Duration::from_secs(1), send).await;
        }
    }
    /// Send without waiting for any other request to complete.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value, Error> {
        self.rpc(method, params, None, std::convert::identity).await
    }

    /// Apply bounded SDK bookkeeping in reply order, before waking the caller.
    /// Runs on the reader outside the pending lock. Never use for user callbacks,
    /// blocking work, or full history validation. If a fence is supplied,
    /// the caller must also stop waiting for the reply on invalidation.
    pub(crate) async fn request_with<T: Send + 'static>(
        &self,
        method: &str,
        params: Value,
        fence: Option<&CancellationToken>,
        receive: impl FnOnce(Value) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let dispatch = Arc::new(Dispatch {
            progress: Mutex::default(),
            unsent: fence
                .map(CancellationToken::child_token)
                .unwrap_or_default(),
        });
        let _discard = dispatch.unsent.clone().drop_guard();
        self.rpc(method, params, Some(dispatch), receive).await
    }

    async fn rpc<T: Send + 'static>(
        &self,
        method: &str,
        params: Value,
        dispatch: Option<Arc<Dispatch>>,
        receive: impl FnOnce(Value) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let id = self
            .0
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Error::Busy)?;
        let (tx, mut rx) = oneshot::channel();
        {
            let check = dispatch.clone();
            let mut pending = self.0.pending.lock().expect("pending lock not poisoned");
            if pending.len() >= QUEUE {
                return Err(Error::Busy);
            }
            pending.insert(
                id,
                Box::new(move |result| {
                    let reply = if check.is_some_and(|dispatch| !dispatch.accept()) {
                        Err(Error::Frame("reply before request dispatch"))
                    } else {
                        result.map(receive)
                    };
                    let _ = tx.send(reply);
                }),
            );
        }
        let _guard = PendingGuard {
            peer: self.clone(),
            id,
        };
        let request = Body::Request {
            id,
            method: method.into(),
            params,
        };
        // Even a full writer queue must not hide a premature response.
        let tracked = dispatch.is_some();
        tokio::select! {
            biased;
            result = &mut rx, if tracked => return result.map_err(|_| Error::Closed)?,
            sent = self.send(request, dispatch) => sent?,
        }
        rx.await.map_err(|_| Error::Closed)?
    }
    /// Respond to an inbound request.
    pub async fn respond(
        &self,
        id: u64,
        result: Result<Value, ProtocolError>,
    ) -> Result<(), Error> {
        self.send(
            match result {
                Ok(result) => Body::Response { id, result },
                Err(error) => Body::Error {
                    id: Some(id),
                    error,
                },
            },
            None,
        )
        .await
    }
    /// Test peer notification used by duplex conformance; Clients send commands.
    #[cfg(test)]
    pub async fn event(&self, event: &str, params: Value) -> Result<(), Error> {
        self.send(
            Body::Event {
                event: event.into(),
                params,
            },
            None,
        )
        .await
    }
    /// End this connection only, failing outstanding requests promptly.
    pub fn close(&self) {
        self.0.closed.cancel();
        let pending =
            std::mem::take(&mut *self.0.pending.lock().expect("pending lock not poisoned"));
        // Dropped senders resolve to Closed without waking waiters under the lock.
        drop(pending);
    }
    /// Check transport closure before granting a new callback authority.
    pub fn is_closed(&self) -> bool {
        self.0.closed.is_cancelled()
    }
    /// Wait for closure without polling.
    pub async fn closed(&self) {
        self.0.closed.cancelled().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::AtomicBool,
        task::{Context, Poll, Wake, Waker},
    };

    #[tokio::test]
    async fn full_writer_queue_cannot_hide_a_premature_reply()
    -> Result<(), Box<dyn std::error::Error>> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (stream, remote) = tokio::io::duplex(32);
            let (peer, mut inbox) = Peer::spawn(stream);
            let mut remote = BufReader::new(remote);
            peer.event("held", Value::String("x".repeat(1024))).await?;
            assert!(!remote.fill_buf().await?.is_empty());
            for _ in 0..QUEUE {
                peer.event("queued", Value::Null).await?;
            }
            assert_eq!(peer.0.writer.capacity(), 0);
            let id = peer.0.next_id.load(Ordering::Relaxed);
            let mut request = std::pin::pin!(tokio::task::unconstrained(peer.request_with(
                "test",
                Value::Null,
                None,
                std::convert::identity,
            )));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(request.as_mut().poll(&mut cx).is_pending());
            assert!(peer.0.pending.lock().expect("pending lock").contains_key(&id));
            for body in [
                Body::Response { id, result: Value::Null },
                Body::Event { event: "barrier".into(), params: Value::Null },
            ] {
                remote.get_mut().write_all(&encode_frame(&Message::new(body))?).await?;
            }
            assert!(matches!(inbox.recv().await, Some(Incoming::Event { .. })));
            assert_eq!(peer.0.writer.capacity(), 0);
            assert!(matches!(
                request.as_mut().poll(&mut cx),
                Poll::Ready(Err(Error::Frame(_)))
            ));
            for _ in 0..=QUEUE {
                assert!(matches!(read_frame(&mut remote).await?.ok_or("missing event")?.body, Body::Event{..}));
            }
            peer.event("end", Value::Null).await?;
            assert!(matches!(read_frame(&mut remote).await?.ok_or("no barrier")?.body, Body::Event{event,..} if event=="end"));
            Ok::<_, Box<dyn std::error::Error>>(())
        }).await?
    }

    struct Probe {
        peer: Peer,
        woke: AtomicBool,
        locked: AtomicBool,
    }

    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            // A real waker could synchronously reenter Peer::close.
            self.woke.store(true, Ordering::SeqCst);
            if self.peer.0.pending.try_lock().is_err() {
                self.locked.store(true, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn failed_enqueue_never_wakes_under_the_pending_lock() {
        let (stream, _remote) = tokio::io::duplex(1);
        let (peer, _inbox) = Peer::spawn(stream);
        let probe = Arc::new(Probe {
            peer: peer.clone(),
            woke: AtomicBool::new(false),
            locked: AtomicBool::new(false),
        });
        let waker = Waker::from(probe.clone());
        let mut request = std::pin::pin!(peer.request_with(
            "test",
            Value::String("x".repeat(MAX_FRAME_BYTES)),
            None,
            std::convert::identity,
        ));
        assert!(matches!(
            request.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Ready(Err(Error::Frame(_)))
        ));
        assert!(probe.woke.load(Ordering::SeqCst));
        assert!(!probe.locked.load(Ordering::SeqCst));
    }
}
