//! Real host boundary against the volatile Python peer and scripted acquisition faults.
use moly_protocol::{
    SessionId,
    model::ComponentCommand,
    store::{Code, Command, Durability, HistoryVersion, OperationId, Protocol, Reply, Revision},
};
use moly_store_client::{Config, Error, StoreClient};
use serde_json::json;

type Test = Result<(), Box<dyn std::error::Error + Send + Sync>>;

fn volatile(command: &ComponentCommand) -> Config {
    Config {
        command: command.clone(),
        namespace: "fixture".into(),
        options: json!({}),
        durability: Durability::Volatile,
    }
}

#[tokio::test]
async fn bound_channel_preserves_history_across_reacquisition_and_rejects_redirection() -> Test {
    let command = super::client::fixture("peer.py").await?;
    let mut config = volatile(&command);
    config.durability = Durability::ProcessCrash;
    assert!(matches!(
        StoreClient::launch(config, None).await,
        Err(Error::Incompatible)
    ));

    // The v1-only configuration would accept a silent downgrade.
    let mut legacy = volatile(&command);
    legacy.command.args.push("--v1-only".into());
    assert!(matches!(
        StoreClient::launch_with_history(legacy, None, HistoryVersion::V2).await,
        Err(Error::Incompatible)
    ));
    StoreClient::launch_with_history(volatile(&command), None, HistoryVersion::V2)
        .await?
        .close()
        .await?;
    let mut client = StoreClient::launch(volatile(&command), None).await?;
    let session_id = SessionId::new();
    let header = json!({"type":"session","format_version":1,"session_id":session_id,
        "scope":"full_tree","created_at_ms":u64::MAX})
    .to_string();
    let create = Command::Create {
        session_id,
        operation_id: OperationId(SessionId::new().0),
        header,
    };
    client.request(create.clone()).await?;
    let Reply::Acquired { claim, .. } = client.request(Command::Acquire { session_id }).await?
    else {
        return Err("missing claim".into());
    };
    let op = OperationId(SessionId::new().0);
    let entry = json!({"type":"entry","id":SessionId::new(),"parent_id":null,"sequence":u64::MAX,
        "timestamp_ms":0,"data":{"kind":"user","text":"test".repeat(50000)}})
    .to_string();
    let append = |claim| Command::Commit {
        session_id,
        claim,
        operation_id: op,
        base_revision: Revision(0),
        revision: Revision(u64::MAX),
        head: None,
        entries: vec![entry.clone()],
    };
    client.request(append(claim)).await?;
    for bad in [
        Command::Initialize {
            protocol_version: 1,
            history_version: 1,
        },
        Command::Configure {
            namespace: "other".into(),
            options: json!({}),
            credential: None,
        },
        Command::List {
            after: None,
            limit: 0,
        },
    ] {
        assert!(matches!(
            client.request(bad).await,
            Err(Error::InvalidRequest)
        ));
    }
    assert!(matches!(
        client.request(Command::Acquire { session_id }).await,
        Err(Error::Rejected(Code::InUse))
    ));
    client
        .request(Command::Release { session_id, claim })
        .await?;
    let Reply::Acquired {
        claim: fresh,
        summary,
        ..
    } = client.request(Command::Acquire { session_id }).await?
    else {
        return Err("missing new claim".into());
    };
    assert!(fresh != claim && summary.count == 1 && summary.revision == Revision(u64::MAX));
    client.request(append(fresh)).await?;
    client.request(create).await?;
    let page = client
        .request(Command::Read {
            session_id,
            revision: summary.revision,
            offset: 0,
            limit: 64,
        })
        .await?;
    assert!(matches!(page,Reply::Page{entries,count:1,next_offset:None,..} if entries==[entry]));
    client
        .request(Command::Release {
            session_id,
            claim: fresh,
        })
        .await?;
    client.close().await?;
    Ok(())
}

#[tokio::test]
async fn mssp_v2_requires_an_exact_offer_and_returns_capacity_with_either_history() -> Test {
    let command = super::client::fixture("peer.py").await?;
    let mut legacy = volatile(&command);
    legacy.command.args.push("--v1-only".into());
    assert!(matches!(
        StoreClient::launch_with_protocol(legacy, None, Protocol::V2(HistoryVersion::V1)).await,
        Err(Error::Incompatible)
    ));

    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        let mut client =
            StoreClient::launch_with_protocol(volatile(&command), None, Protocol::V2(history))
                .await?;
        let session_id = SessionId::new();
        let header = json!({"type":"session","format_version":history.number(),
            "session_id":session_id,"scope":"full_tree","created_at_ms":0})
        .to_string();
        client
            .request(Command::Create {
                session_id,
                operation_id: OperationId(SessionId::new().0),
                header: header.clone(),
            })
            .await?;
        let grant = client.acquire_with_capacity(session_id).await?;
        assert!(grant.header == header && grant.summary.session_id == session_id);
        assert_eq!(grant.guaranteed_commits, 100_000);
        assert!(matches!(
            client.acquire_with_capacity(session_id).await,
            Err(Error::Rejected(Code::InUse))
        ));
        let claim = grant.claim;
        let commit = Command::Commit {
            session_id,
            claim,
            operation_id: OperationId(SessionId::new().0),
            base_revision: Revision(0),
            revision: Revision(7),
            head: None,
            entries: vec![],
        };
        client.request(commit.clone()).await?;
        client.request(commit).await?;
        client
            .request(Command::Release { session_id, claim })
            .await?;
        let fresh = client.acquire_with_capacity(session_id).await?;
        assert!(fresh.claim != claim && fresh.summary.revision == Revision(7));
        assert_eq!(fresh.guaranteed_commits, 99_999);
        client
            .request(Command::Release {
                session_id,
                claim: fresh.claim,
            })
            .await?;
        client.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn crossed_acquire_apis_are_local_errors_but_invalid_grants_retire_the_channel() -> Test {
    let command = super::client::fixture("fault.py").await?;
    let history = HistoryVersion::V1;
    for (scenario, protocol) in [
        ("unexpected_capacity", Protocol::V1(history)),
        ("missing_capacity", Protocol::V2(history)),
        ("invalid_capacity", Protocol::V2(history)),
    ] {
        let mut binding = volatile(&command);
        binding.command.args.extend([
            "literal $STORE_EXPLICIT %STORE_EXPLICIT% ; &".to_owned(),
            scenario.to_owned(),
        ]);
        binding.options = json!({"synthetic": true});
        let mut client = StoreClient::launch_with_protocol(
            binding,
            Some("synthetic-store-credential".into()),
            protocol,
        )
        .await?;
        let session_id = SessionId::new();
        let acquire = Command::Acquire { session_id };
        let wrong_api = match protocol {
            Protocol::V1(_) => client.acquire_with_capacity(session_id).await.err(),
            Protocol::V2(_) => client.request(acquire.clone()).await.err(),
        };
        assert_eq!(wrong_api, Some(Error::InvalidRequest));
        // The peer requires this to be the first data request, with ID 3.
        let list = Command::List {
            after: None,
            limit: 1,
        };
        client.request(list.clone()).await?;
        let invalid = match protocol {
            Protocol::V1(_) => client.request(acquire).await.err(),
            Protocol::V2(_) => client.acquire_with_capacity(session_id).await.err(),
        };
        assert_eq!(invalid, Some(Error::Protocol));
        assert!(client.is_closed());
        assert!(matches!(client.request(list).await, Err(Error::Closed)));
    }
    Ok(())
}
