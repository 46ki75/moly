//! Invalidation, premature replies and dropped waits at the Client writer.
use super::*;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncWrite, DuplexStream, WriteHalf},
    sync::oneshot,
};

struct Gate {
    writer: WriteHalf<DuplexStream>,
    method: &'static str,
    partial: bool,
    entered: Option<oneshot::Sender<()>>,
    release: oneshot::Receiver<()>,
}

impl AsyncWrite for Gate {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.entered.is_some()
            && buf
                .windows(self.method.len())
                .any(|w| w == self.method.as_bytes())
        {
            if self.partial {
                // Accept exactly one byte. The rest must survive invalidation.
                let written =
                    std::task::ready!(Pin::new(&mut self.writer).poll_write(cx, &buf[..1]))?;
                if let Some(entered) = self.entered.take() {
                    let _ = entered.send(());
                }
                return Poll::Ready(Ok(written));
            }
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
        }
        if self.entered.is_none()
            && !self.release.is_terminated()
            && Pin::new(&mut self.release).poll(cx).is_pending()
        {
            return Poll::Pending;
        }
        Pin::new(&mut self.writer).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

async fn gated(
    method: &'static str,
    partial: bool,
) -> Result<
    (
        Client,
        crate::Events,
        Peer,
        Inbox,
        oneshot::Receiver<()>,
        oneshot::Sender<()>,
    ),
    TestError,
> {
    let (stream, server) = tokio::io::duplex(8192);
    let (reader, writer) = tokio::io::split(stream);
    let (entered, blocked) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let stream = tokio::io::join(
        reader,
        Gate {
            writer,
            method,
            partial,
            entered: Some(entered),
            release: wait,
        },
    );
    let (client, _events, peer, inbox) = super::super::connected_over(stream, server).await?;
    Ok((client, _events, peer, inbox, blocked, release))
}

// Leave the invalidated waiter unpolled through the probe so the writer
// cannot rely on the request future noticing cancellation first.
async fn collision(continuation: bool, partial: bool) -> Result<(), TestError> {
    let method = if continuation {
        "saved.discovery.next"
    } else {
        "saved.discovery.query"
    };
    let (client, _events, peer, mut inbox, blocked, release) = gated(method, partial).await?;
    // Arrange the duplicate's RPC before stopping the writer.
    let mut other = std::pin::pin!(client.list_saved(V1, binding(), scoped(), 1));
    if continuation {
        let result = page();
        let next = first(&client, &peer, &mut inbox, result.clone())
            .await??
            .next
            .ok_or("missing continuation")?;
        let id = tokio::select! {
            _ = &mut other => return Err("unexpected completion".into()),
            id = query(&peer, &mut inbox, V1, list()) => id?,
        };
        let mut fetch = std::pin::pin!(next.fetch());
        tokio::select! {
            _ = &mut fetch => return Err("unexpected completion".into()),
            ready = blocked => ready?,
        }
        peer.respond(id, Ok(result)).await?;
        assert!(matches!(other.await, Err(Error::Frame(_))));
        let _ = release.send(());
        probe(&client, &peer, &mut inbox).await?;
        assert!(matches!(fetch.await, Err(Error::Frame(_))));
    } else {
        let id = tokio::select! {
            _ = &mut other => return Err("unexpected completion".into()),
            id = offer(&mut inbox, V1) => id?,
        };
        let answer = ack(V1);
        let mut first = std::pin::pin!(client.list_saved(V1, binding(), scoped(), 1));
        let initial = tokio::select! {
            _ = &mut first => return Err("unexpected completion".into()),
            id = offer(&mut inbox, V1) => id?,
        };
        peer.respond(initial, Ok(answer.clone())).await?;
        tokio::select! {
            _ = &mut first => return Err("unexpected completion".into()),
            ready = blocked => ready?,
        }
        peer.respond(id, Ok(answer)).await?;
        assert!(matches!(other.await, Err(Error::Handshake)));
        let _ = release.send(());
        if partial {
            request(&mut inbox, method).await?;
        }
        probe(&client, &peer, &mut inbox).await?;
        assert!(matches!(first.await, Err(Error::Handshake)));
    }
    Ok(())
}

#[tokio::test]
async fn skip_invalidated_query_but_finish_a_partial_frame() -> Result<(), TestError> {
    for partial in [true, false] {
        timeout(Duration::from_secs(5), collision(false, partial)).await??;
    }
    Ok(())
}

#[tokio::test]
async fn skip_an_invalidated_listing_continuation_before_first_byte() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), collision(true, false)).await?
}

// A matching numeric ID alone does not establish request dispatch.
async fn premature(method: &'static str, partial: bool) -> Result<(), TestError> {
    let (client, _events, peer, mut inbox, blocked, release) = gated(method, partial).await?;
    let mut control = std::pin::pin!(client.config());
    let (barrier, _) = tokio::select! {
        _ = &mut control => return Err("unexpected completion".into()),
        request = request(&mut inbox, "config.get") => request?,
    };
    // Predict the next correlation on an otherwise quiescent connection.
    let session = SessionId::new();
    let mut result = page();
    let mut operation: Pin<Box<dyn Future<Output = Result<(), Error>> + '_>> = match method {
        "saved.discovery.next" => {
            let next = first(&client, &peer, &mut inbox, result.clone())
                .await??
                .next
                .ok_or("missing continuation")?;
            result["position"]["page"] = json!(1);
            Box::pin(async move { next.fetch().await.map(drop) })
        }
        "saved.discovery.read" => {
            Box::pin(async { client.inspect_saved(V1, binding(), session).await.map(drop) })
        }
        _ => Box::pin(async {
            client
                .list_saved(V1, binding(), scoped(), 1)
                .await
                .map(drop)
        }),
    };
    let (id, answer) = tokio::select! {
        _ = &mut operation => return Err("premature completion".into()),
        prediction = async {
            let pair = match method {
                "saved.discovery.negotiate" => (barrier + 1, ack(V1)),
                "saved.discovery.query" => {
                    let id = offer(&mut inbox, V1).await?;
                    peer.respond(id, Ok(ack(V1))).await?;
                    (id + 1, result)
                }
                "saved.discovery.next" => (barrier + 3, result),
                "saved.discovery.read" => {
                    let id = query(&peer, &mut inbox, V1, inspect(session)).await?;
                    let (chunk, next) = Transfer::start(V1, fixture(V1, session, MAX_CHUNK_BYTES))?;
                    let mut position = chunk["position"].clone();
                    position["offset"] = json!(MAX_CHUNK_BYTES);
                    peer.respond(id, Ok(chunk)).await?;
                    let (last, rest) = next.ok_or("missing transfer")?.read(position)?;
                    assert!(rest.is_none());
                    (id + 1, last)
                }
                _ => return Err("unknown fixture".into()),
            };
            blocked.await?;
            Ok::<_, TestError>(pair)
        } => prediction?,
    };
    peer.respond(id, Ok(answer)).await?;
    // Establish delivery before allowing any more progress on the writer.
    peer.respond(barrier, Ok(json!({"revision":0,"config":null})))
        .await?;
    control.await?;
    if method == "saved.discovery.negotiate" {
        tokio::select! {
            biased;
            reply = &mut operation => assert!(matches!(reply, Err(Error::Frame(_)))),
            _ = std::future::ready(()) => return Err("premature offer reply advanced to query".into()),
        }
    } else {
        assert!(matches!(operation.await, Err(Error::Frame(_))), "{method}");
    }
    let _ = release.send(());
    if partial {
        assert_eq!(request(&mut inbox, method).await?.0, id);
    }
    probe(&client, &peer, &mut inbox).await
}

#[tokio::test]
async fn premature_agreement_cannot_authorize_disclosure() -> Result<(), TestError> {
    for partial in [false, true] {
        timeout(
            Duration::from_secs(5),
            premature("saved.discovery.negotiate", partial),
        )
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn premature_pages_or_chunks_are_not_observations() -> Result<(), TestError> {
    for method in [
        "saved.discovery.query",
        "saved.discovery.next",
        "saved.discovery.read",
    ] {
        for partial in [false, true] {
            timeout(Duration::from_secs(5), premature(method, partial)).await??;
        }
    }
    Ok(())
}

async fn dropped(method: &'static str, partial: bool) -> Result<(), TestError> {
    let (client, _events, peer, mut inbox, blocked, release) = gated(method, partial).await?;
    // Drop the wait after a confirmed writer poll but before opening the gate.
    match method {
        "saved.discovery.query" => {
            tokio::select! {
                _ = client.list_saved(V1, binding(), scoped(), 1) => return Err("early query".into()),
                stopped = async {
                    peer.respond(offer(&mut inbox, V1).await?, Ok(ack(V1))).await?;
                    blocked.await?;
                    Ok::<_, TestError>(())
                } => stopped?,
            }
        }
        "saved.discovery.next" => {
            let next = first(&client, &peer, &mut inbox, page())
                .await??
                .next
                .ok_or("missing continuation")?;
            tokio::select! {
                _ = next.fetch() => return Err("early continuation".into()),
                stopped = blocked => stopped?,
            }
        }
        "config.get" => {
            tokio::select! {
                _ = client.config() => return Err("early control".into()),
                stopped = blocked => stopped?,
            }
        }
        _ => return Err("unknown fixture".into()),
    }
    let _ = release.send(());
    if partial || method == "config.get" {
        request(&mut inbox, method).await?;
    }
    probe(&client, &peer, &mut inbox).await
}

#[tokio::test]
async fn dropping_a_wait_skips_only_unsent_discovery_frames() -> Result<(), TestError> {
    for method in [
        "saved.discovery.query",
        "saved.discovery.next",
        "config.get",
    ] {
        for partial in [false, true] {
            timeout(Duration::from_secs(5), dropped(method, partial)).await??;
        }
    }
    Ok(())
}
