//! Run the initialized v3 dispatcher and connection tasks, not direct policy calls.
use super::*;
use crate::{
    core::Server,
    tests::{child, gate},
    transport::{Error, Inbox, Peer, serve_connection},
};
use tokio::{io::duplex, net::TcpListener, time::timeout};

fn serve(server: &Server) -> (Peer, Inbox) {
    let (client, stream) = duplex(4096);
    tokio::spawn(serve_connection(server.clone(), stream));
    Peer::spawn(client)
}

async fn checked(peer: &Peer, method: &str, params: Value, code: &str) {
    assert!(
        matches!(peer.request(method, params).await,
        Err(Error::Remote(error)) if error.code == code),
        "{method} expected {code}"
    );
}

async fn connect(server: &Server) -> Test<(Peer, Inbox)> {
    let (wire, inbox) = serve(server);
    wire.request("initialize", json!({"protocol_version":3}))
        .await?;
    Ok((wire, inbox))
}

const OFFER: &str = "saved.discovery.negotiate";
const QUERY: &str = "saved.discovery.query";

#[tokio::test]
async fn discovery_requires_v3_initialization_and_cannot_be_enabled_by_clients() -> Test {
    timeout(Duration::from_secs(5), async {
        for enabled in [false, true] {
            let server = if enabled {
                lifecycle::enabled()?
            } else {
                Server::new()?
            };
            let (wire, _inbox) = serve(&server);
            checked(&wire, OFFER, offer(V1), "not_initialized").await;
            wire.request(
                "initialize",
                json!({"protocol_version":3, "saved_discovery":1}),
            )
            .await?;
            for method in [OFFER, QUERY, "saved.discovery.next", "saved.discovery.read"] {
                checked(
                    &wire,
                    method,
                    json!({}),
                    if enabled {
                        "invalid_params"
                    } else {
                        "unknown_method"
                    },
                )
                .await;
            }
            checked(&wire, "saved.discovery.create", json!({}), "unknown_method").await;
            if enabled {
                checked(
                    &wire,
                    OFFER,
                    json!({"saved_discovery":1,"history_version":3}),
                    "incompatible_version",
                )
                .await;
                for _ in 0..16 {
                    Negotiation::confirm(V1, wire.request(OFFER, offer(V1)).await?)?;
                }
                checked(&wire, OFFER, offer(V1), "discovery_busy").await;
            }
            assert_eq!(
                wire.request("config.get", Value::Null).await?["revision"],
                0
            );
            server.shutdown();
        }
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn operator_match_precedes_worker_admission_and_consumes_even_denied_agreements() -> Test {
    timeout(Duration::from_secs(10), async {
        let config = binding("all", V1).await?;
        let operator = json!({
            "command":config.command, "namespace":"fixture",
            "options":{"z":[{"b":u64::MAX,"a":i64::MIN}, 1, 0.0], "a":"λ"}
        });
        // Present the pin in a different order, including nested keys,
        // escaped strings and another spelling of positive floating zero.
        let input = format!(
            r#"{{"options":{{"z":[{{"b":18446744073709551615,"a":-9223372036854775808}},1,0e0],"a":"\u03bb"}},"namespace":"fixture","command":{}}}"#,
            serde_json::to_string(&operator["command"])?
        );
        let server = Server::with_components(None, Some(input.as_bytes()))?;
        let state = &server.discovery().ok_or("disabled")?.state;
        // An exact match reaches worker admission, not an actual launch.
        let all = state.workers.slots.clone().try_acquire_many_owned(2)?;
        let (wire, _inbox) = connect(&server).await?;
        let (other, _second) = connect(&server).await?;
        for (path, replacement) in [
            ("/options/z/2", json!(-0.0)),
            ("/options/z/1", json!(1.0)),
            ("/options/z/0/b", json!(u64::MAX - 1)),
            ("/options/z/0/a", json!(i64::MIN + 1)),
            ("/options/a", json!("Λ")),
            ("/command/env/STORE_EXPLICIT", json!("Fixture")),
            ("/command/args/1", json!("-s")),
            ("/namespace", json!("Fixture")),
        ] {
            let ack = wire.request(OFFER, offer(V1)).await?;
            let exact = Negotiation::confirm(V1, ack)?
                .encode(serde_json::from_value(operator.clone())?, list())?;
            let mut changed = exact.clone();
            *changed["binding"].pointer_mut(path).ok_or("fixture")? = replacement;
            checked(&other, QUERY, exact.clone(), "invalid_params").await;
            checked(&wire, QUERY, changed, "discovery_denied").await;
            checked(&wire, QUERY, exact, "invalid_params").await;
        }
        for history in [V1, V2] {
            let ack = wire.request(OFFER, offer(history)).await?;
            let exact = Negotiation::confirm(history, ack)?
                .encode(serde_json::from_value(operator.clone())?, list())?;
            checked(&wire, QUERY, exact, "discovery_busy").await;
        }
        assert!(state.sweep().is_empty());
        drop(all);
        server.shutdown();
        assert!(server.discovery().ok_or("disabled")?.settled().await);
        Test::Ok(())
    })
    .await?
}

#[tokio::test]
async fn disconnect_interrupts_a_pinned_store_read_but_not_other_clients() -> Test {
    timeout(Duration::from_secs(20), async {
        let gate = TcpListener::bind("127.0.0.1:0").await?;
        let mut config = binding("read_gate", V2).await?;
        config
            .command
            .args
            .push(gate.local_addr()?.port().to_string());
        let selected = Binding {
            command: config.command,
            namespace: config.namespace,
            options: config.options,
        };
        let server = Server::with_components(None, Some(&serde_json::to_vec(&selected)?))?;
        let (wire, inbox) = connect(&server).await?;
        let (observer, _inbox) = connect(&server).await?;
        let ack = wire.request(OFFER, offer(V2)).await?;
        let query = Negotiation::confirm(V2, ack)?.encode(
            selected,
            Query::Inspect {
                session_id: SessionId::new(),
            },
        )?;
        let mut pending = Box::pin(wire.request(QUERY, query));
        let mut held = tokio::select! {
            _ = &mut pending => return Err("read completed before gate".into()),
            socket = child::ready(&gate) => socket?,
        };
        assert_eq!(
            wire.request("config.get", Value::Null).await?["revision"],
            0
        );
        drop(inbox);
        gate::child_stopped(&mut held).await?;
        assert!(pending.await.is_err());
        let host = server.discovery().ok_or("disabled")?;
        let _both = host
            .state
            .workers
            .slots
            .clone()
            .acquire_many_owned(2)
            .await?;
        Negotiation::confirm(V2, observer.request(OFFER, offer(V2)).await?)?;
        server.shutdown();
        assert!(host.settled().await);
        Test::Ok(())
    })
    .await?
}

#[test]
fn worker_faults_have_distinct_redacted_client_codes() {
    use Fault::Store;
    use moly_protocol::{ProtocolError, store::Code};
    use moly_store_client::Error::{Rejected, Timeout};

    for (fault, code) in [
        (Fault::Unconfirmed, "discovery_unconfirmed"),
        (Fault::Busy, "discovery_busy"),
        (Fault::Timeout, "discovery_timeout"),
        (Store(Timeout), "discovery_timeout"),
        (Store(Rejected(Code::Unavailable)), "discovery_unavailable"),
        (Store(Rejected(Code::Denied)), "discovery_denied"),
        (Store(Rejected(Code::Corrupt)), "discovery_corrupt"),
        (Store(Rejected(Code::Unsupported)), "discovery_incompatible"),
        (Store(Rejected(Code::LimitExceeded)), "discovery_limit"),
    ] {
        let error = ProtocolError::from(Refusal::Worker(fault));
        assert_eq!(error.code, code);
        assert_eq!(error.message, "Saved discovery request failed");
    }
}

#[tokio::test]
async fn invalid_operator_input_fails_closed_before_listening() -> Test {
    let mut invalid = vec![Vec::new(), b"{}".to_vec(), b"private".to_vec()];
    let config = binding("catalog", V1).await?;
    let valid = json!({"command":config.command,"namespace":"fixture","options":{}});
    let mut duplicate = serde_json::to_string(&valid)?;
    duplicate.insert_str(1, r#""\u006fptions":{"private":true},"#);
    invalid.push(duplicate.into_bytes());
    #[cfg(windows)]
    {
        for (field, value) in [
            ("executable", json!(r"C:\private.cmd")),
            ("env", json!({"X":"private","x":"private"})),
        ] {
            let mut bad = valid.clone();
            bad["command"][field] = value;
            invalid.push(serde_json::to_vec(&bad)?);
        }
    }
    for input in invalid {
        let Err(error) = Server::with_components(None, Some(&input)) else {
            return Err("invalid operator binding accepted".into());
        };
        assert_eq!(error.code, "invalid_config");
        assert!(!format!("{error:?}").contains("private"));
    }
    Ok(())
}
