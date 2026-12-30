//! Server-side protocol adapter; only Core commands/effects cross this module.
use super::{Incoming, Peer, local};
use crate::core::{Connection, Output, Server};
use moly_protocol::{Initialized, ProtocolError, SERVER_VERSION};
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    task::JoinSet,
};

/// Serve one connection. Dropping it never cancels its sessions or runs.
pub async fn serve_connection<S>(server: Server, stream: S)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (peer, mut inbox) = Peer::spawn(stream);
    // Dropping the inbox also closes Core authority, even if this task is aborted.
    let (connection, mut output) = Connection::with_close(peer.0.closed.clone());
    tracing::debug!(server_id = %server.id(), connection_id = %connection.id(), "connection attached");
    let mut initialized = false;
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = peer.closed() => break,
            Some(result) = tasks.join_next(), if !tasks.is_empty() => { if result.is_err() { break; } },
            effect = output.recv() => match effect {
                None => break,
                Some(Output::Event(event)) => {
                    let Ok(params) = serde_json::to_value(event) else { break; };
                    if peer.event("session.event", params).await.is_err() { break; }
                }
                Some(Output::Message(receipt)) => {
                    let Ok(params) = serde_json::to_value(receipt) else { break; };
                    if peer.event("message.event", params).await.is_err() { break; }
                }
                Some(Output::Interaction { request, mut reply }) => {
                    let peer = peer.clone();
                    tasks.spawn(async move {
                        let result = async {
                            let params = serde_json::to_value(request).map_err(|_| ProtocolError::new("internal", "Invalid interaction request"))?;
                            let value = peer.request("interaction.request", params).await.map_err(|_| ProtocolError::new("interaction_unavailable", "Client interaction unavailable"))?;
                            if !value.is_object() { return Err(ProtocolError::new("provider_protocol", "Invalid interaction result")); }
                            serde_json::from_value(value).map_err(|_| ProtocolError::new("provider_protocol", "Invalid interaction result"))
                        };
                        // Cancellation closes the effect receiver. Drop the reverse
                        // RPC immediately so late UI replies have no live authority.
                        let result = tokio::select! {
                            biased;
                            _ = reply.closed() => return,
                            result = result => result,
                        };
                        let _ = reply.send(result);
                    });
                }
                Some(Output::Tool { request, cancel, mut reply }) => {
                    let peer = peer.clone();
                    tasks.spawn(async move {
                        let result = async {
                            let params = serde_json::to_value(request).map_err(|_| ProtocolError::new("internal", "invalid tool request"))?;
                            let value = peer.tool_request(params, &cancel).await
                                .map_err(|_| ProtocolError::new("executor_lost", "executor request failed"))?;
                            serde_json::from_value(value).map_err(|_| ProtocolError::new("invalid_tool_result", "invalid executor result"))
                        };
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return,
                            _ = reply.closed() => return,
                            result = tokio::time::timeout(std::time::Duration::from_secs(60), result) =>
                                result.unwrap_or_else(|_| Err(ProtocolError::new("tool_timeout", "executor did not respond"))),
                        };
                        let _ = reply.send(result);
                    });
                }
            },
            incoming = inbox.recv() => match incoming {
                None => break,
                Some(Incoming::Event { .. }) => {},
                Some(Incoming::Request { id, method, params }) => {
                    if method == "initialize" {
                        let result = if initialized {
                            Err(ProtocolError::new("already_initialized", "connection already initialized"))
                        } else if params.get("protocol_version").and_then(Value::as_u64) != Some(u64::from(SERVER_VERSION)) {
                            Err(ProtocolError::new("incompatible_version", "unsupported protocol version"))
                        } else {
                            initialized = true;
                            serde_json::to_value(Initialized { server_id: server.id(), role: "server".into(), protocol_version: SERVER_VERSION })
                                .map_err(|_| ProtocolError::new("internal", "cannot encode handshake"))
                        };
                        if peer.respond(id, result).await.is_err() { break; }
                    } else if !initialized {
                        if peer.respond(id, Err(ProtocolError::new("not_initialized", "initialize first"))).await.is_err() { break; }
                    } else {
                        if tasks.len() >= 128 { break; }
                        let server = server.clone();
                        let connection = connection.clone();
                        let peer = peer.clone();
                        tasks.spawn(async move {
                            let result = server.request(&connection, &method, params).await;
                            if peer.respond(id, result).await.is_err() { peer.close(); }
                        });
                    }
                }
            }
        }
    }
    peer.close();
    tasks.abort_all();
    server.disconnect(&connection).await;
    tracing::debug!(server_id = %server.id(), connection_id = %connection.id(), "connection detached");
}
/// Accept multiple direct Clients on one logical endpoint until shutdown.
pub async fn serve(
    server: Server,
    listener: local::Listener,
    shutdown: tokio_util::sync::CancellationToken,
) -> std::io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            stream = listener.accept() => { connections.spawn(serve_connection(server.clone(), stream?)); }
        }
    }
    server.shutdown();
    connections.abort_all();
    Ok(())
}
