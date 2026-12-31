//! Guarded discovery handoff. The ordinary FIFO holds only a place in line.
use super::{Body, Error, Message, Peer, ProtocolError, Write, encode_frame};
use crate::core::DiscoveryReply;
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::oneshot,
};
use tokio_util::sync::CancellationToken;

pub(super) struct Turn(oneshot::Sender<oneshot::Sender<Delivery>>);

struct Delivery {
    bytes: Box<[u8]>,
    reply: DiscoveryReply,
    flushed: oneshot::Sender<Result<(), Error>>,
}

impl Peer {
    pub(crate) fn close_token(&self) -> CancellationToken {
        self.0.closed.clone()
    }

    /// Resolve the RPC or fail the connection. Never follow an ambiguous
    /// response with a second frame for the same request.
    pub(crate) async fn answer_discovery(
        &self,
        id: u64,
        result: Result<DiscoveryReply, ProtocolError>,
    ) -> Result<(), Error> {
        let error = match result {
            Err(error) => error,
            Ok(reply) => match self.deliver(id, reply).await {
                Err(Error::Unsent | Error::Frame(_)) => {
                    ProtocolError::new("discovery_unavailable", "Saved discovery reply not sent")
                }
                other => return other,
            },
        };
        self.send_error(Some(id), error).await
    }

    /// Wait for local flush, not Client receipt. No ordinary reply on this path.
    pub(crate) async fn deliver(&self, id: u64, mut reply: DiscoveryReply) -> Result<(), Error> {
        if !reply.for_connection(&self.0.closed) {
            return Err(Error::Closed);
        }
        if !reply.live() {
            return Err(Error::Unsent);
        }
        let _cancel = reply.abandon_on_drop();
        let result = reply.result.take();
        let bytes = encode_frame(&Message::new(Body::Response { id, result }))?.into_boxed_slice();
        let (flushed, done) = oneshot::channel();
        let (ask, turn) = oneshot::channel();
        self.0
            .writer
            .try_send(Write::Discovery(Turn(ask)))
            .map_err(|_| Error::Unsent)?;

        // One task per charged reply until the writer is ready. A stalled
        // earlier frame cannot retain the payload or its permit indefinitely,
        // even when the requester is never polled again.
        tokio::spawn(async move {
            let writer = tokio::select! {
                biased;
                _ = reply.stopped() => {
                    drop(bytes);
                    drop(reply);
                    let _ = flushed.send(Err(Error::Unsent));
                    return;
                }
                ready = turn => match ready { Ok(writer) => writer, Err(_) => return },
            };
            let _ = writer.send(Delivery {
                bytes,
                reply,
                flushed,
            });
        });
        done.await.map_err(|_| Error::Closed)?
    }
}

impl Turn {
    pub(super) async fn write(self, writer: &mut (impl AsyncWrite + Unpin)) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        if self.0.send(tx).is_err() {
            return Ok(());
        }
        let Ok(Delivery {
            bytes,
            reply,
            flushed,
        }) = rx.await
        else {
            return Ok(());
        };

        let mut remaining = &bytes[..];
        while !remaining.is_empty() {
            let n = tokio::select! {
                biased;
                _ = reply.stopped() => {
                    // Before the first byte we can skip this slot. After
                    // progress there can be no next frame on this connection.
                    if remaining.len() != bytes.len() {
                        return Err(Error::Closed);
                    }
                    drop(bytes);
                    drop(reply);
                    let _ = flushed.send(Err(Error::Unsent));
                    return Ok(());
                }
                result = writer.write(remaining) => result?,
            };
            if n == 0 {
                return Err(Error::Closed);
            }
            remaining = &remaining[n..];
        }
        tokio::select! {
            biased;
            _ = reply.stopped() => return Err(Error::Closed),
            result = writer.flush() => result?,
        }
        if !reply.live() {
            return Err(Error::Closed);
        }
        drop(bytes);
        reply.flushed();
        let _ = flushed.send(Ok(()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, BufReader, BufWriter, duplex};

    #[tokio::test(start_paused = true)]
    async fn stalled_shutdown_does_not_retain_queue_entries() -> crate::tests::Test {
        let (stream, remote) = duplex(1);
        // A partial flush leaves buffered bytes for shutdown to drain.
        let (wire, _inbox) = Peer::spawn(BufWriter::new(stream));
        let mut reader = BufReader::new(remote);
        wire.event("prior", serde_json::Value::Null).await?;
        assert_eq!(reader.fill_buf().await?.len(), 1);
        let (ask, turn) = oneshot::channel();
        wire.0
            .writer
            .try_send(Write::Discovery(Turn(ask)))
            .map_err(|_| "queue")?;
        wire.close();
        let result = tokio::time::timeout(Duration::from_secs(1), turn).await?;
        assert!(result.is_err());
        Ok(())
    }
}
