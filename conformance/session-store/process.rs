//! Real host boundary against the same volatile Python implementation as the codec suite.
use moly_protocol::{
    SessionId,
    store::{Code, Command, Durability, HistoryVersion, OperationId, Reply, Revision},
};
use moly_store_client::{Error, StoreClient};
use serde_json::json;

#[tokio::test]
async fn bound_channel_preserves_history_across_reacquisition_and_rejects_redirection()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let command = super::client::fixture("peer.py").await?;
    let binding = |durability| moly_store_client::Config {
        command: command.clone(),
        namespace: "fixture".into(),
        options: json!({}),
        durability,
    };
    let config = binding(Durability::ProcessCrash);
    assert!(matches!(
        StoreClient::launch(config, None).await,
        Err(Error::Incompatible)
    ));

    // The v1-only configuration would accept a silent downgrade.
    let mut legacy = binding(Durability::Volatile);
    legacy.command.args.push("--v1-only".into());
    assert!(matches!(
        StoreClient::launch_with_history(legacy, None, HistoryVersion::V2).await,
        Err(Error::Incompatible)
    ));
    StoreClient::launch_with_history(binding(Durability::Volatile), None, HistoryVersion::V2)
        .await?
        .close()
        .await?;
    let mut client = StoreClient::launch(binding(Durability::Volatile), None).await?;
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
