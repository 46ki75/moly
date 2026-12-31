//! Native Agent Client discovery against a scripted v3 peer. No Store.
use super::{TestError, connected};
use crate::{
    Client, Error,
    transport::{Inbox, Incoming, Peer},
};
use moly_protocol::{
    MAX_FRAME_BYTES, ProtocolError, SessionId,
    model::ComponentCommand,
    saved::{Inspection, MAX_CHUNK_BYTES, Transfer, handshake::Binding},
    store::{
        Availability, Code,
        HistoryVersion::{self, V1, V2},
        Revision,
        discovery::{Integrity, Item, Scope, View},
    },
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

#[path = "saved_writes.rs"]
mod saved_writes;

fn binding() -> Binding {
    Binding {
        command: ComponentCommand {
            executable: if cfg!(windows) {
                r"C:\fixture\store.exe"
            } else {
                "/fixture/store"
            }
            .into(),
            args: vec!["read-only".into()],
            env: [("SYNTHETIC".into(), "true".into())].into(),
        },
        namespace: "synthetic".into(),
        options: json!({"example":[u64::MAX,i64::MIN]}),
    }
}

async fn request(inbox: &mut Inbox, expected: &str) -> Result<(u64, Value), TestError> {
    let Some(Incoming::Request { id, method, params }) = inbox.recv().await else {
        return Err("missing request".into());
    };
    assert_eq!(method, expected);
    Ok((id, params))
}

fn ack(history: HistoryVersion) -> Value {
    json!({"role":"server","saved_discovery":1,"history_version":history.number(),
        "read_only":true,"negotiation_id":SessionId::new()})
}

async fn offer(inbox: &mut Inbox, history: HistoryVersion) -> Result<u64, TestError> {
    let (id, params) = request(inbox, "saved.discovery.negotiate").await?;
    assert_eq!(
        params,
        json!({"saved_discovery":1,"history_version":history.number()})
    );
    Ok(id)
}

async fn query(
    peer: &Peer,
    inbox: &mut Inbox,
    history: HistoryVersion,
    expected: Value,
) -> Result<u64, TestError> {
    let id = offer(inbox, history).await?;
    let answer = ack(history);
    peer.respond(id, Ok(answer.clone())).await?;
    let (id, params) = request(inbox, "saved.discovery.query").await?;
    assert!(
        params
            == json!({"negotiation_id":answer["negotiation_id"],"history_version":history.number(),
        "binding":binding(),"query":expected})
    );
    Ok(id)
}

// Also a FIFO barrier: any unexpected fallback or leaked configuration
// queued before the probe must arrive first.
async fn probe(client: &Client, peer: &Peer, inbox: &mut Inbox) -> Result<(), TestError> {
    let (result, reply) = tokio::join!(client.config(), async {
        let (id, _) = request(inbox, "config.get").await?;
        peer.respond(id, Ok(json!({"revision":0,"config":null})))
            .await?;
        Ok::<_, TestError>(())
    });
    reply?;
    assert_eq!(result?.revision, 0);
    Ok(())
}

#[tokio::test]
async fn no_configuration_or_fallback_on_unsupported_discovery() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let mut denied = ack(V2);
        denied["read_only"] = json!(false);
        for response in [
            Err(ProtocolError::new("unknown_method", "unsupported")),
            Ok(json!({"role":"server","protocol_version":3,"server_id":SessionId::new()})),
            Ok(ack(V1)),
            Ok(denied),
            Ok(Value::Null),
        ] {
            let old = response.is_err();
            let (result, reply) =
                tokio::join!(client.list_saved(V2, binding(), Scope::All, 1), async {
                    peer.respond(offer(&mut inbox, V2).await?, response).await?;
                    Ok::<_, TestError>(())
                });
            reply?;
            if old {
                assert!(matches!(result, Err(Error::Remote(e)) if e.code == "unknown_method"));
            } else {
                assert!(matches!(result, Err(Error::Handshake)));
            }
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn all_accessible_problems_and_whole_page_failures_stay_distinct() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let problem = Item::Problem {
            session_id: SessionId::new(),
            code: Code::Denied,
        };
        for denied in [true, false] {
            let (response, reply) =
                tokio::join!(client.list_saved(V2, binding(), Scope::All, 64), async {
                    let expected = json!({"kind":"list","scope":{"kind":"all"},"limit":64});
                    let id = query(&peer, &mut inbox, V2, expected).await?;
                    let result = if denied {
                        Err(ProtocolError::new("denied", "denied"))
                    } else {
                        let mut data = page();
                        data["items"] = json!([problem]);
                        data["unverified_scope"] = json!(false);
                        data["more"] = json!(false);
                        Ok(data)
                    };
                    peer.respond(id, result).await?;
                    Ok::<_, TestError>(())
                });
            reply?;
            if denied {
                assert!(matches!(response, Err(Error::Remote(e)) if e.code == "denied"));
            } else {
                let result = response?;
                assert!(
                    result.items == [problem] && !result.unverified_scope && result.next.is_none()
                );
            }
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

fn scoped() -> Scope {
    Scope::Workspace {
        workspace: "/exact".into(),
    }
}

fn list() -> Value {
    json!({"kind":"list","scope":scoped(),"limit":1})
}

fn page() -> Value {
    json!({"saved_discovery":1,"position":{"listing_id":SessionId::new(),"page":0},
        "items":[],"unverified_scope":true,"more":true})
}

async fn first(
    client: &Client,
    peer: &Peer,
    inbox: &mut Inbox,
    result: Value,
) -> Result<Result<crate::SavedPage, Error>, TestError> {
    let (response, reply) = tokio::join!(client.list_saved(V1, binding(), scoped(), 1), async {
        let id = query(peer, inbox, V1, list()).await?;
        peer.respond(id, Ok(result)).await?;
        Ok::<_, TestError>(())
    });
    reply?;
    Ok(response)
}

#[tokio::test]
async fn empty_nonfinal_page_keeps_scope_and_connection_without_resending_configuration()
-> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let mut result = page();
        let checked = first(&client, &peer, &mut inbox, result.clone()).await??;
        assert!(checked.items.is_empty() && checked.unverified_scope);
        let next: crate::SavedContinuation = checked.next.ok_or("missing continuation")?;
        // Listing is pull-based. An unrelated request must be next.
        probe(&client, &peer, &mut inbox).await?;
        let row = Item::Verified {
            view: view(SessionId::new()),
            availability: Availability::InUse,
        };
        result["items"] = json!([row]);
        result["position"]["page"] = json!(1);
        result["more"] = json!(false);
        result["unverified_scope"] = json!(false);
        let (response, reply) = tokio::join!(next.fetch(), async {
            let (id, params) = request(&mut inbox, "saved.discovery.next").await?;
            assert!(params == result["position"]);
            peer.respond(id, Ok(result)).await?;
            Ok::<_, TestError>(())
        });
        reply?;
        let last = response?;
        assert!(last.items == [row] && !last.unverified_scope && last.next.is_none());
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn malformed_pages_are_not_empty_successes() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let mut invalid = page();
        invalid["next_after"] = json!(SessionId::new());
        assert!(matches!(
            first(&client, &peer, &mut inbox, invalid).await?,
            Err(Error::Frame(_))
        ));
        for field in ["listing_id", "page", "scope", "limit"] {
            let mut result = page();
            let checked = first(&client, &peer, &mut inbox, result.clone()).await??;
            result["position"]["page"] = json!(1);
            match field {
                "listing_id" => result["position"]["listing_id"] = json!(SessionId::new()),
                "page" => result["position"]["page"] = json!(0),
                "scope" => {
                    result["unverified_scope"] = json!(false);
                    result["items"] = json!([Item::Problem {
                        session_id: SessionId::new(),
                        code: Code::Denied
                    }]);
                }
                _ => {
                    result["items"] = json!([Item::Verified {
                        view: view(SessionId::new()),
                        availability: Availability::InUse
                    }])
                }
            }
            let next = checked.next.ok_or("missing continuation")?;
            let (response, reply) = tokio::join!(next.fetch(), async {
                let (id, _) = request(&mut inbox, "saved.discovery.next").await?;
                peer.respond(id, Ok(result)).await?;
                Ok::<_, TestError>(())
            });
            reply?;
            assert!(matches!(response, Err(Error::Frame(_))));
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

// The probe response is ordered after the tested reply on the same reader.
// Do not poll the original operation between those two deliveries or on drop.
#[tokio::test]
async fn delivered_listing_collision_fences_the_previous_handle_even_if_dropped()
-> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let result = page();
        let first_page = first(&client, &peer, &mut inbox, result.clone()).await??;
        let next = first_page.next.ok_or("missing continuation")?;
        {
            let mut config = binding();
            config.namespace = "other".into();
            let mut pending = std::pin::pin!(client.list_saved(V1, config, scoped(), 1));
            let id = tokio::select! {
                _ = &mut pending => return Err("unexpected completion".into()),
                id = offer(&mut inbox, V1) => id?,
            };
            peer.respond(id, Ok(ack(V1))).await?;
            let (id, params) = tokio::select! {
                _ = &mut pending => return Err("unexpected completion".into()),
                request = request(&mut inbox, "saved.discovery.query") => request?,
            };
            assert!(params["binding"]["namespace"] == "other");
            peer.respond(id, Ok(result)).await?;
            probe(&client, &peer, &mut inbox).await?;
        }
        tokio::select! {
            _ = inbox.recv() => return Err("ambiguous listing position sent".into()),
            page = next.fetch() => assert!(matches!(page, Err(Error::Frame(_)))),
        }
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn delivered_agreements_cannot_be_reused_before_the_first_waiter_resumes()
-> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let other = client.clone();
        let answer = ack(V1);
        let mut first = std::pin::pin!(client.list_saved(V1, binding(), scoped(), 1));
        let id = tokio::select! {
            _ = &mut first => return Err("unexpected completion".into()),
            id = offer(&mut inbox, V1) => id?,
        };
        peer.respond(id, Ok(answer.clone())).await?;
        probe(&client, &peer, &mut inbox).await?;
        let mut second = std::pin::pin!(other.inspect_saved(V1, binding(), SessionId::new()));
        let id = tokio::select! {
            _ = &mut second => return Err("unexpected completion".into()),
            id = offer(&mut inbox, V1) => id?,
        };
        peer.respond(id, Ok(answer)).await?;
        tokio::select! {
            _ = inbox.recv() => return Err("binding sent for repeated agreement".into()),
            result = &mut second => assert!(matches!(result, Err(Error::Handshake))),
        }
        tokio::select! {
            _ = inbox.recv() => return Err("binding sent for superseded agreement".into()),
            result = &mut first => assert!(matches!(result, Err(Error::Handshake))),
        }
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn delivered_inspection_id_stays_consumed_after_dropping_the_waiter() -> Result<(), TestError>
{
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let (chunk, _) = Transfer::start(V1, fixture(V1, session, 0))?;
        {
            let mut pending = std::pin::pin!(client.inspect_saved(V1, binding(), session));
            let id = tokio::select! {
                _ = &mut pending => return Err("unexpected completion".into()),
                id = query(&peer, &mut inbox, V1, inspect(session)) => id?,
            };
            peer.respond(id, Ok(chunk.clone())).await?;
            probe(&client, &peer, &mut inbox).await?;
        }
        let (response, reply) = tokio::join!(client.inspect_saved(V1, binding(), session), async {
            let id = query(&peer, &mut inbox, V1, inspect(session)).await?;
            peer.respond(id, Ok(chunk)).await?;
            Ok::<_, TestError>(())
        });
        reply?;
        assert!(matches!(response, Err(Error::Frame(_))));
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn a_reused_listing_id_invalidates_both_continuations() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let result = page();
        let first_page = first(&client, &peer, &mut inbox, result.clone()).await??;
        let next = first_page.next.ok_or("missing continuation")?;
        // A second negotiation can select a different binding. The same
        // page-one request cannot safely identify both scans.
        let second = first(&client.clone(), &peer, &mut inbox, result).await?;
        assert!(matches!(second, Err(Error::Frame(_))));
        assert!(matches!(next.fetch().await, Err(Error::Frame(_))));
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn a_colliding_listing_fails_an_outstanding_fetch_without_waiting_for_a_reply()
-> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let result = page();
        let first_page = first(&client, &peer, &mut inbox, result.clone()).await??;
        let next = first_page.next.ok_or("missing continuation")?;
        let fetch = tokio::spawn(next.fetch());
        let (id, position) = request(&mut inbox, "saved.discovery.next").await?;
        let second = first(&client, &peer, &mut inbox, result.clone()).await?;
        assert!(matches!(second, Err(Error::Frame(_))));
        assert!(matches!(fetch.await?, Err(Error::Frame(_))));
        let mut late = result;
        late["position"] = position;
        peer.respond(id, Ok(late)).await?;
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn a_reused_inspection_id_cannot_start_another_transfer() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        let (chunk, _) = Transfer::start(V1, fixture(V1, session, 0))?;
        for replay in [false, true] {
            let (response, reply) =
                tokio::join!(client.inspect_saved(V1, binding(), session), async {
                    let id = query(&peer, &mut inbox, V1, inspect(session)).await?;
                    peer.respond(id, Ok(chunk.clone())).await?;
                    Ok::<_, TestError>(())
                });
            reply?;
            if replay {
                assert!(matches!(response, Err(Error::Frame(_))));
            } else {
                response?;
            }
        }
        probe(&client, &peer, &mut inbox).await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn a_continuation_does_not_keep_the_client_alive() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let page = first(&client, &peer, &mut inbox, page()).await??;
        let next = page.next.ok_or("missing continuation")?;
        drop(client);
        peer.closed().await;
        assert!(matches!(next.fetch().await, Err(Error::Closed)));
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn invalid_and_oversized_queries_do_not_disclose_bindings_or_free_agreements()
-> Result<(), TestError> {
    timeout(Duration::from_secs(10), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        for oversized in [false, true] {
            let mut config = binding();
            if oversized {
                config.options = json!({"large":"x".repeat(MAX_FRAME_BYTES)});
            } else {
                config.namespace.clear();
            }
            let answer = ack(V1);
            let (response, reply) =
                tokio::join!(client.list_saved(V1, config, scoped(), 1), async {
                    peer.respond(offer(&mut inbox, V1).await?, Ok(answer.clone()))
                        .await?;
                    Ok::<_, TestError>(())
                });
            reply?;
            assert!(matches!(response, Err(Error::Frame(_))));
            let other = client.clone();
            let (response, reply) = tokio::join!(
                other.inspect_saved(V1, binding(), SessionId::new()),
                async {
                    peer.respond(offer(&mut inbox, V1).await?, Ok(answer))
                        .await?;
                    Ok::<_, TestError>(())
                }
            );
            reply?;
            assert!(matches!(response, Err(Error::Handshake)));
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

fn view(session_id: SessionId) -> View {
    View {
        session_id,
        revision: Revision(2),
        count: 0,
        head: None,
        integrity: Integrity::LaterWritesMayBeLost {
            verified_bytes: 997,
        },
    }
}

fn inspect(session_id: SessionId) -> Value {
    json!({"kind":"inspect","session_id":session_id})
}

fn fixture(history: HistoryVersion, session_id: SessionId, padding: usize) -> Inspection {
    let header = json!({"type":"session","session_id":session_id,"format_version":history.number(),
        "created_at_ms":1,"scope":"full_tree","workspace":null,"name":null,"forked_from":null});
    let selection = json!({"type":"selection","revision":2,"head":null});
    let tabs = "\t".repeat(padding);
    Inspection {
        view: view(session_id),
        availability: Availability::InUse,
        snapshot: format!("{header}{tabs}\n{selection}\n"),
    }
}

#[tokio::test]
async fn only_a_complete_validated_inspection_preserves_the_warned_bytes() -> Result<(), TestError>
{
    timeout(Duration::from_secs(20), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        for (history, padding) in [(V1, 0), (V2, 2 * MAX_CHUNK_BYTES)] {
            let data = fixture(history, session, padding);
            let expected = data.snapshot.clone();
            let (chunk, mut next) = Transfer::start(history, data)?;
            let (response, reply) =
                tokio::join!(client.inspect_saved(history, binding(), session), async {
                    let id = query(&peer, &mut inbox, history, inspect(session)).await?;
                    peer.respond(id, Ok(chunk)).await?;
                    let mut count = 1;
                    while let Some(transfer) = next {
                        let (id, params) = request(&mut inbox, "saved.discovery.read").await?;
                        let (chunk, rest) = transfer.read(params)?;
                        peer.respond(id, Ok(chunk)).await?;
                        next = rest;
                        count += 1;
                    }
                    assert_eq!(count, if padding == 0 { 1 } else { 3 });
                    Ok::<_, TestError>(())
                });
            reply?;
            let data = response?;
            assert!(
                data.snapshot == expected
                    && data.view == view(session)
                    && data.availability == Availability::InUse
            );
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn reject_a_wrong_inspection_identity_history_warning_or_final_tree() -> Result<(), TestError>
{
    timeout(Duration::from_secs(20), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        for fault in ["session", "version", "warning", "selection", "refusal"] {
            let actual = if fault == "session" {
                SessionId::new()
            } else {
                session
            };
            let history = if fault == "version" { V1 } else { V2 };
            let data = fixture(history, actual, MAX_CHUNK_BYTES);
            let (chunk, next) = Transfer::start(history, data)?;
            let (response, reply) =
                tokio::join!(client.inspect_saved(V2, binding(), session), async {
                    let id = query(&peer, &mut inbox, V2, inspect(session)).await?;
                    peer.respond(id, Ok(chunk)).await?;
                    if !matches!(fault, "session" | "version") {
                        let (id, params) = request(&mut inbox, "saved.discovery.read").await?;
                        let (mut chunk, rest) = next.ok_or("missing transfer")?.read(params)?;
                        assert!(rest.is_none());
                        let result = match fault {
                            "warning" => {
                                chunk["position"]["view"]["integrity"] = json!(Integrity::Intact);
                                Ok(chunk)
                            }
                            "selection" => {
                                let text = chunk["text"].as_str().ok_or("missing text")?;
                                let wrong = text.replace("\"revision\":2", "\"revision\":1");
                                assert!(text != wrong && text.len() == wrong.len());
                                chunk["text"] = json!(wrong);
                                Ok(chunk)
                            }
                            _ => Err(ProtocolError::new("expired", "expired")),
                        };
                        peer.respond(id, result).await?;
                    }
                    Ok::<_, TestError>(())
                });
            reply?;
            if fault == "refusal" {
                assert!(matches!(response, Err(Error::Remote(e)) if e.code == "expired"));
            } else {
                assert!(matches!(response, Err(Error::Frame(_))));
            }
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn dropping_inspection_at_each_exchange_cannot_continue_from_late_replies()
-> Result<(), TestError> {
    timeout(Duration::from_secs(20), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        let session = SessionId::new();
        for step in ["offer", "query", "read"] {
            let task = tokio::spawn({
                let other = client.clone();
                async move { other.inspect_saved(V2, binding(), session).await }
            });
            let (id, result) = if step == "offer" {
                (offer(&mut inbox, V2).await?, ack(V2))
            } else {
                let id = query(&peer, &mut inbox, V2, inspect(session)).await?;
                let (chunk, next) = Transfer::start(V2, fixture(V2, session, 2 * MAX_CHUNK_BYTES))?;
                if step == "read" {
                    peer.respond(id, Ok(chunk)).await?;
                    let (id, params) = request(&mut inbox, "saved.discovery.read").await?;
                    let (chunk, rest) = next.ok_or("missing transfer")?.read(params)?;
                    assert!(rest.is_some());
                    (id, chunk)
                } else {
                    (id, chunk)
                }
            };
            assert!(matches!(
                client.inspect_saved(V2, binding(), session).await,
                Err(Error::Busy)
            ));
            probe(&client, &peer, &mut inbox).await?;
            task.abort();
            assert!(task.await.is_err_and(|error| error.is_cancelled()));
            peer.respond(id, Ok(result)).await?;
            probe(&client, &peer, &mut inbox).await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[test]
fn cancelled_validation_stays_charged_until_its_worker_finishes() -> Result<(), TestError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    runtime.block_on(async {
        timeout(Duration::from_secs(10), async {
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let (chunk, _) = Transfer::start(V2, fixture(V2, session, 0))?;
            // No validation can finish while this one blocking worker is occupied.
            let (release, hold) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || hold.blocking_recv());
            {
                let mut pending = std::pin::pin!(client.inspect_saved(V2, binding(), session));
                let id = tokio::select! {
                    _ = &mut pending => return Err("premature completion".into()),
                    id = query(&peer, &mut inbox, V2, inspect(session)) => id?,
                };
                peer.respond(id, Ok(chunk)).await?;
                // The ordered transport must deliver the inspection reply
                // before this second reply. Poll once to queue validation.
                probe(&client, &peer, &mut inbox).await?;
                std::future::poll_fn(|cx| {
                    assert!(pending.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
            }
            assert!(matches!(
                client.inspect_saved(V2, binding(), session).await,
                Err(Error::Busy)
            ));
            release.send(()).map_err(|_| "missing worker")?;
            worker.await??;
            tokio::task::spawn_blocking(|| {}).await?;
            let (response, reply) =
                tokio::join!(client.inspect_saved(V2, binding(), session), async {
                    peer.respond(offer(&mut inbox, V2).await?, Ok(Value::Null))
                        .await?;
                    Ok::<_, TestError>(())
                });
            reply?;
            assert!(matches!(response, Err(Error::Handshake)));
            Ok::<_, TestError>(())
        })
        .await?
    })
}

#[tokio::test]
async fn raw_requests_cannot_bypass_discovery_negotiation() -> Result<(), TestError> {
    timeout(Duration::from_secs(5), async {
        let (client, _events, peer, mut inbox) = connected().await?;
        for method in [
            "saved.discovery.query",
            "saved.discovery.negotiate",
            "saved.discovery.next",
            "saved.discovery.read",
        ] {
            let params = json!({"binding":{"namespace":"synthetic"}});
            tokio::select! {
                biased;
                _ = inbox.recv() => return Err("raw discovery reached an unnegotiated peer".into()),
                result = client.request::<Value>(method, params) => assert!(matches!(result, Err(Error::Frame(_)))),
            }
        }
        let extension = "saved.discovery.query.extra";
        let (response, reply) = tokio::join!(client.request::<Value>(extension, ()), async {
            let (id, _) = request(&mut inbox, extension).await?;
            peer.respond(id, Ok(Value::Null)).await?;
            Ok::<_, TestError>(())
        });
        reply?;
        assert!(response?.is_null());
        Ok::<_, TestError>(())
    })
    .await?
}
