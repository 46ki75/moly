//! Trusted host callbacks here are fixtures, not Client-supplied permissions.
use super::super::{Fault, tests::binding};
use super::{Discovery, Refusal, Reply};
use crate::{core::Connection, tests::Test};
use moly_protocol::{
    SessionId,
    saved::{
        Assembly, Progress,
        catalog::Pages,
        handshake::{Binding, Negotiation, Query, offer},
    },
    store::{
        HistoryVersion::{self, V1, V2},
        discovery::{Integrity, Item, Scope},
    },
};
use moly_store_client::discovery::Config;
use serde_json::{Value, json};
use std::time::Duration;

#[path = "discovery_delivery.rs"]
mod delivery;
#[path = "discovery_lifecycle.rs"]
mod lifecycle;
#[path = "discovery_routing.rs"]
mod routing;

// These registry tests model immediate local flush. The delivery suite
// drives the same staged operations through the connection writer.
fn flush(mut reply: Reply) -> Value {
    let result = reply.result.take();
    reply.flushed();
    result
}

impl Discovery {
    fn negotiate(&self, peer: &Connection, params: Value) -> Result<Value, Refusal> {
        self.stage_offer(peer, params).map(flush)
    }

    async fn query(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        self.stage_query(peer, params, allow).await.map(flush)
    }

    async fn next(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        self.stage_next(peer, params, allow).await.map(flush)
    }

    async fn read(
        &self,
        peer: &Connection,
        params: Value,
        allow: impl Fn(&[u8]) -> bool,
    ) -> Result<Value, Refusal> {
        self.stage_read(peer, params, allow).await.map(flush)
    }
}

fn list() -> Query {
    Query::List {
        scope: Scope::All,
        limit: 1,
    }
}

fn prepare(
    server: &Discovery,
    peer: &Connection,
    config: Config,
    query: Query,
) -> Test<(Vec<u8>, Value)> {
    let ack = server.negotiate(peer, offer(config.history))?;
    let selection = Binding {
        command: config.command,
        namespace: config.namespace,
        options: config.options,
    };
    let key = serde_json::to_vec(&selection)?;
    let params = Negotiation::confirm(config.history, ack)?.encode(selection, query)?;
    Ok((key, params))
}

#[tokio::test]
async fn one_agreement_only_on_its_connection_even_on_refusal() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (other, _) = Connection::new();
    let (key, params) = prepare(&server, &peer, binding("all", V2).await?, list())?;
    let allow = |bytes: &[u8]| bytes == key;
    assert_eq!(
        server.query(&other, params.clone(), allow).await,
        Err(Refusal::Invalid)
    );
    let (a, b) = tokio::join!(
        server.query(&peer, params.clone(), allow),
        server.query(&peer, params.clone(), allow)
    );
    let result = match (a, b) {
        (Ok(v), Err(Refusal::Invalid)) | (Err(Refusal::Invalid), Ok(v)) => v,
        _ => return Err("expected exactly one accepted query".into()),
    };
    let page = Pages::start(Scope::All, 1, result)?;
    assert!(matches!(page.items[..], [Item::Problem { .. }]) && page.next.is_none());
    assert_eq!(
        server.query(&peer, params, allow).await,
        Err(Refusal::Invalid)
    );
    for mode in ["version", "extra", "denied"] {
        let (_, params) = prepare(&server, &peer, binding("all", V2).await?, list())?;
        let mut changed = params.clone();
        let expected = match mode {
            "version" => {
                changed["history_version"] = json!(1);
                Refusal::Invalid
            }
            "extra" => {
                changed["extra"] = json!(null);
                Refusal::Invalid
            }
            _ => Refusal::Denied,
        };
        assert_eq!(server.query(&peer, changed, |_| false).await, Err(expected));
        assert_eq!(
            server.query(&peer, params, allow).await,
            Err(Refusal::Invalid)
        );
    }
    server.shutdown().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn negotiations_expire_without_eviction_or_a_running_reaper() -> Test {
    let server = Discovery::new();
    let peers: Vec<_> = (0..5).map(|_| Connection::new().0).collect();
    let dir = tempfile::tempdir()?;
    let mut first = None;
    for peer in &peers[..4] {
        for _ in 0..16 {
            let ack = server.negotiate(peer, offer(V1))?;
            first.get_or_insert(ack);
        }
        assert_eq!(server.negotiate(peer, offer(V1)), Err(Refusal::Full));
    }
    assert_eq!(server.negotiate(&peers[4], offer(V2)), Err(Refusal::Full));
    peers[1].close();
    assert_eq!(server.negotiate(&peers[1], offer(V2)), Err(Refusal::Closed));
    let other = server.negotiate(&peers[4], offer(V2))?;
    assert_ne!(first.as_ref(), Some(&other));
    tokio::time::advance(Duration::from_secs(29)).await;
    assert_eq!(server.negotiate(&peers[0], offer(V1)), Err(Refusal::Full));
    tokio::time::advance(Duration::from_secs(1)).await;
    // Consume the exact ID with otherwise valid parameters to distinguish
    // expiry from rejecting a malformed query.
    let agreement = Negotiation::confirm(V1, first.ok_or("missing ack")?)?;
    let params = agreement.encode(
        Binding {
            command: moly_protocol::model::ComponentCommand {
                executable: dir
                    .path()
                    .join("absent.exe")
                    .to_str()
                    .ok_or("non-UTF-8 path")?
                    .into(),
                args: vec![],
                env: Default::default(),
            },
            namespace: "test".into(),
            options: json!({}),
        },
        list(),
    )?;
    assert_eq!(
        server.query(&peers[0], params, |_| false).await,
        Err(Refusal::Invalid)
    );
    server.negotiate(&peers[0], offer(V1))?;
    assert_eq!(server.sweep().len(), 1);
    server.shutdown().await?;
    assert_eq!(server.negotiate(&peers[0], offer(V1)), Err(Refusal::Closed));
    Ok(())
}

#[tokio::test]
async fn the_host_checks_the_entire_binding_before_any_launch() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    for field in ["executable", "args", "env", "namespace", "options"] {
        let (key, mut params) = prepare(&server, &peer, binding("all", V2).await?, list())?;
        let selected = &mut params["binding"];
        match field {
            "executable" => {
                selected["command"][field] = json!(format!(
                    "{}.absent.exe",
                    selected["command"][field].as_str().ok_or("path")?
                ))
            }
            "args" => selected["command"][field]
                .as_array_mut()
                .ok_or("args")?
                .push(json!("extra")),
            "env" => selected["command"][field]["EXTRA"] = json!("value"),
            "namespace" => selected[field] = json!("other"),
            _ => selected[field]["extra"] = json!(u64::MAX),
        }
        assert_eq!(
            server.query(&peer, params, |b| b == key).await,
            Err(Refusal::Denied)
        );
    }
    assert_eq!(server.listings.available_permits(), 16);
    server.shutdown().await?;
    Ok(())
}

fn scope() -> Scope {
    Scope::Workspace {
        workspace: "A".into(),
    }
}

async fn open_list(
    server: &Discovery,
    peer: &Connection,
    scenario: &str,
    version: HistoryVersion,
) -> Test<(Vec<u8>, Pages)> {
    let (key, params) = prepare(
        server,
        peer,
        binding(scenario, version).await?,
        Query::List {
            scope: scope(),
            limit: 1,
        },
    )?;
    let result = server.query(peer, params, |b| b == key).await?;
    assert!(
        !result
            .to_string()
            .contains("00000000-0000-0000-0000-000000000001")
    );
    let page = Pages::start(scope(), 1, result)?;
    assert!(page.items.is_empty() && page.unverified_scope);
    Ok((key, page.next.ok_or("no listing")?))
}

#[tokio::test]
async fn filtered_cursors_stay_on_the_original_connection_and_binding() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (other, _) = Connection::new();
    for version in [V1, V2] {
        let (key, pages) = open_list(&server, &peer, "catalog", version).await?;
        let allow = |b: &[u8]| b == key;
        let params = pages.request();
        assert_eq!(
            server.next(&other, params.clone(), allow).await,
            Err(Refusal::Invalid)
        );
        let second = pages.push(server.next(&peer, params, allow).await?)?;
        assert!(!second.unverified_scope && second.items.is_empty());
        let pages = second.next.ok_or("lost page")?;
        let params = pages.request();
        let third = pages.push(server.next(&peer, params.clone(), allow).await?)?;
        assert!(third.next.is_none() && third.items.is_empty() && !third.unverified_scope);
        assert_eq!(
            server.next(&peer, params, allow).await,
            Err(Refusal::Invalid)
        );
    }
    assert_eq!(server.listings.available_permits(), 16);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn malformed_denied_or_failed_next_consumes_the_listing() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    for mode in ["skip", "redirect", "denied", "replay", "broken_next"] {
        let scenario = if mode == "broken_next" {
            mode
        } else {
            "catalog"
        };
        let (key, pages) = open_list(&server, &peer, scenario, V2).await?;
        let allow = |b: &[u8]| b == key;
        let mut params = pages.request();
        let expected = match mode {
            "skip" => {
                params["page"] = json!(2);
                Refusal::Invalid
            }
            "redirect" => {
                params["binding"] = json!({});
                Refusal::Invalid
            }
            "denied" => Refusal::Denied,
            "replay" => {
                server.next(&peer, params.clone(), allow).await?;
                Refusal::Invalid
            }
            _ => Refusal::Worker(Fault::Store(moly_store_client::Error::Rejected(
                moly_protocol::store::Code::Unavailable,
            ))),
        };
        assert_eq!(
            server
                .next(&peer, params, |b| mode != "denied" && allow(b))
                .await,
            Err(expected)
        );
        assert_eq!(
            server.next(&peer, pages.request(), allow).await,
            Err(Refusal::Invalid)
        );
        assert_eq!(server.listings.available_permits(), 16);
    }
    server.shutdown().await?;
    Ok(())
}

async fn inspect(
    server: &Discovery,
    peer: &Connection,
    history: HistoryVersion,
) -> Test<(Vec<u8>, Assembly)> {
    let session_id = SessionId::new();
    let (key, params) = prepare(
        server,
        peer,
        binding("split", history).await?,
        Query::Inspect { session_id },
    )?;
    let first = server.query(peer, params, |b| b == key).await?;
    let Progress::More(assembly) = Assembly::start(history, session_id, first)? else {
        return Err("no transfer".into());
    };
    Ok((key, assembly))
}

#[tokio::test]
async fn reads_need_the_same_authority_but_never_a_new_store() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (other, _) = Connection::new();
    let (key, assembly) = inspect(&server, &peer, V1).await?;
    let (second, other_assembly) = inspect(&server, &other, V2).await?;
    let allow = |b: &[u8]| b == key;
    let params = assembly.request();
    assert_eq!(
        server.read(&other, params.clone(), allow).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(
        server.read(&other, other_assembly.request(), allow).await,
        Err(Refusal::Denied)
    );
    assert_eq!(
        server
            .read(&other, other_assembly.request(), |b| b == second)
            .await,
        Err(Refusal::Invalid)
    );
    let _all = server.workers.slots.clone().try_acquire_many_owned(2)?;
    let Progress::Complete(data) =
        assembly.push(server.read(&peer, params.clone(), allow).await?)?
    else {
        return Err("missing tail".into());
    };
    assert!(data.snapshot.starts_with(&"\t".repeat(400_000)));
    assert!(matches!(
        data.view.integrity,
        Integrity::LaterWritesMayBeLost {
            verified_bytes: 909
        }
    ));
    assert_eq!(
        server.read(&peer, params, allow).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(server.inspections.available_permits(), 2);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_bad_position_discards_the_entire_transfer() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (key, assembly) = inspect(&server, &peer, V2).await?;
    let allow = |b: &[u8]| b == key;
    let mut wrong = assembly.request();
    wrong["offset"] = json!(0);
    assert_eq!(
        server.read(&peer, wrong, allow).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(
        server.read(&peer, assembly.request(), allow).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(server.inspections.available_permits(), 2);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn a_pending_next_is_charged_and_interrupted_at_the_original_expiry() -> Test {
    use crate::tests::{child, gate};
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut config = binding("next_gate", V2).await?;
    config
        .command
        .args
        .push(listener.local_addr()?.port().to_string());
    let (key, params) = prepare(
        &server,
        &peer,
        config,
        Query::List {
            scope: scope(),
            limit: 1,
        },
    )?;
    let allow = |b: &[u8]| b == key;
    let result = server.query(&peer, params, allow).await?;
    let pages = Pages::start(scope(), 1, result)?
        .next
        .ok_or("missing page")?;
    // Leave less than one worker budget on the listing.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(230)).await;
    tokio::time::resume();
    let request = pages.request();
    let second = pages
        .push(server.next(&peer, request, allow).await?)?
        .next
        .ok_or("missing second")?;
    let mut job = Box::pin(server.next(&peer, second.request(), allow));
    let mut socket = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut job => Err("unexpected next completion".into()),
            ready = child::ready(&listener) => ready,
        }
    })
    .await??;
    assert_eq!(server.listings.available_permits(), 15);
    assert_eq!(
        server.next(&peer, second.request(), allow).await,
        Err(Refusal::Invalid)
    );
    tokio::time::pause();
    let result = tokio::time::timeout(Duration::from_secs(71), &mut job)
        .await
        .map_err(|_| "extended the original transfer deadline")?;
    assert_eq!(result, Err(Refusal::Worker(Fault::Timeout)));
    tokio::time::resume();
    gate::child_stopped(&mut socket).await?;
    assert_eq!(server.listings.available_permits(), 16);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn failed_workers_and_full_pools_never_leave_retryable_agreements() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let listings = server.listings.clone().try_acquire_many_owned(16)?;
    let (key, params) = prepare(&server, &peer, binding("all", V1).await?, list())?;
    let allow = |b: &[u8]| b == key;
    assert_eq!(
        server.query(&peer, params.clone(), allow).await,
        Err(Refusal::Full)
    );
    drop(listings);
    assert_eq!(
        server.query(&peer, params, allow).await,
        Err(Refusal::Invalid)
    );

    let workers = server.workers.slots.clone().try_acquire_many_owned(2)?;
    let (key, params) = prepare(&server, &peer, binding("all", V1).await?, list())?;
    let allow = |b: &[u8]| b == key;
    assert_eq!(
        server.query(&peer, params.clone(), allow).await,
        Err(Refusal::Worker(Fault::Busy))
    );
    drop(workers);
    assert_eq!(
        server.query(&peer, params, allow).await,
        Err(Refusal::Invalid)
    );

    let (key, params) = prepare(&server, &peer, binding("legacy", V1).await?, list())?;
    let allow = |b: &[u8]| b == key;
    assert_eq!(
        server.query(&peer, params.clone(), allow).await,
        Err(Refusal::Worker(Fault::Store(
            moly_store_client::Error::Incompatible
        )))
    );
    assert_eq!(
        server.query(&peer, params, allow).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(server.listings.available_permits(), 16);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn retained_and_in_flight_inspections_share_one_global_budget() -> Test {
    use crate::tests::{child, gate};
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (other, _) = Connection::new();
    let (third, _) = Connection::new();
    let _retained = inspect(&server, &peer, V1).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut config = binding("read_gate", V2).await?;
    config
        .command
        .args
        .push(listener.local_addr()?.port().to_string());
    let query = || Query::Inspect {
        session_id: SessionId::new(),
    };
    let (key, params) = prepare(&server, &other, config, query())?;
    let (third_key, extra) = prepare(&server, &third, binding("split", V1).await?, query())?;
    let mut job = Box::pin(server.query(&other, params.clone(), |b| b == key));
    let mut socket = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut job => Err("early inspection completion".into()),
            ready = child::ready(&listener) => ready,
        }
    })
    .await??;
    assert_eq!(server.inspections.available_permits(), 0);
    assert_eq!(
        server
            .query(&third, extra.clone(), |b| b == third_key)
            .await,
        Err(Refusal::Full)
    );
    // Unrelated work on the same connection can still complete.
    let (k, list) = prepare(&server, &other, binding("all", V2).await?, list())?;
    server.query(&other, list, |b| b == k).await?;
    drop(job);
    gate::child_stopped(&mut socket).await?;
    assert_eq!(
        server.query(&other, params, |b| b == key).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(
        server.query(&third, extra, |b| b == third_key).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(server.inspections.available_permits(), 1);
    server.shutdown().await?;
    assert_eq!(server.inspections.available_permits(), 2);
    Ok(())
}

fn once(key: &[u8]) -> impl Fn(&[u8]) -> bool {
    let seen = std::cell::Cell::new(false);
    move |bytes| bytes == key && !seen.replace(true)
}

#[tokio::test]
async fn revoked_authority_blocks_publication_and_releases_each_kind_of_state() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (key, params) = prepare(
        &server,
        &peer,
        binding("split", V1).await?,
        Query::Inspect {
            session_id: SessionId::new(),
        },
    )?;
    assert_eq!(
        server.query(&peer, params, once(&key)).await,
        Err(Refusal::Denied)
    );
    let (key, assembly) = inspect(&server, &peer, V2).await?;
    assert_eq!(
        server.read(&peer, assembly.request(), once(&key)).await,
        Err(Refusal::Denied)
    );
    let (key, pages) = open_list(&server, &peer, "catalog", V1).await?;
    assert_eq!(
        server.next(&peer, pages.request(), once(&key)).await,
        Err(Refusal::Denied)
    );
    assert!(server.sweep().is_empty());
    assert_eq!(server.listings.available_permits(), 16);
    assert_eq!(server.inspections.available_permits(), 2);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn expiry_and_disconnect_release_idle_positions_without_more_requests() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let (other, _) = Connection::new();
    let (key, assembly) = inspect(&server, &peer, V1).await?;
    let (list_key, pages) = open_list(&server, &other, "catalog", V2).await?;
    server.negotiate(&peer, offer(V2))?;
    assert_eq!(server.sweep().len(), 3);
    tokio::time::pause();
    let mut running = std::pin::pin!(server.maintain());
    other.close();
    for (delay, count) in [(2, 2), (30, 1), (270, 0)] {
        tokio::select! {
            biased;
            () = &mut running => return Err("maintenance stopped".into()),
            () = tokio::time::sleep(Duration::from_secs(delay)) => (),
        }
        assert_eq!(server.pending.lock().expect("test lock").len(), count);
    }
    assert_eq!(server.inspections.available_permits(), 2);
    assert_eq!(server.listings.available_permits(), 16);
    assert_eq!(
        server.read(&peer, assembly.request(), |b| b == key).await,
        Err(Refusal::Invalid)
    );
    assert_eq!(
        server
            .next(&other, pages.request(), |b| b == list_key)
            .await,
        Err(Refusal::Closed)
    );
    // A real worker may still hold its tracker token just after sending
    // the result. Do not auto-advance the drain timer past its teardown.
    tokio::time::resume();
    server.shutdown().await?;
    tokio::time::timeout(Duration::from_secs(1), running).await?;
    Ok(())
}

#[tokio::test]
async fn compact_binding_size_is_limited_before_launch() -> Test {
    let server = Discovery::new();
    let (peer, _) = Connection::new();
    let mut config = binding("all", V1).await?;
    config.options = json!({"oversized":"x".repeat(moly_protocol::MAX_FRAME_BYTES)});
    let (_, params) = prepare(&server, &peer, config, list())?;
    assert_eq!(
        server.query(&peer, params, |_| false).await,
        Err(Refusal::Full)
    );
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn later_inspection_chunks_keep_the_original_pin_and_deadline() -> Test {
    let server = Discovery::new();
    for mode in ["expire", "finish", "close"] {
        let (peer, _) = Connection::new();
        let session_id = SessionId::new();
        let (key, params) = prepare(
            &server,
            &peer,
            binding("long", V2).await?,
            Query::Inspect { session_id },
        )?;
        let allow = |b: &[u8]| b == key;
        let first = server.query(&peer, params, allow).await?;
        let Progress::More(assembly) = Assembly::start(V2, session_id, first)? else {
            return Err("missing first".into());
        };
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(240)).await;
        let chunk = server.read(&peer, assembly.request(), allow).await?;
        let Progress::More(assembly) = assembly.push(chunk)? else {
            return Err("missing second".into());
        };
        assert_eq!(server.inspections.available_permits(), 1);
        let request = assembly.request();
        match mode {
            "expire" => {
                tokio::time::advance(Duration::from_secs(61)).await;
                assert_eq!(
                    server.read(&peer, request, allow).await,
                    Err(Refusal::Invalid)
                );
            }
            "close" => {
                let result = server
                    .read(&peer, request, |b| {
                        peer.close();
                        allow(b)
                    })
                    .await;
                assert_eq!(result, Err(Refusal::Closed));
            }
            _ => {
                let Progress::Complete(data) =
                    assembly.push(server.read(&peer, request, allow).await?)?
                else {
                    return Err("missing final".into());
                };
                assert!(data.snapshot.starts_with(&"\t".repeat(800_000)));
            }
        }
        assert_eq!(server.inspections.available_permits(), 2);
        tokio::time::resume();
    }
    server.shutdown().await?;
    Ok(())
}
