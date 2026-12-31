//! Read-only StoreClient contract, isolated synthetic processes only.
use super::{Test, bounded, cancel, fixture, gate};
use moly_protocol::{
    SessionId,
    model::ComponentCommand,
    store::{
        Availability, Code, HistoryVersion, Revision,
        discovery::{Integrity, Item, Scope},
    },
};
use moly_store_client::{
    Error,
    discovery::{Config, Failure},
};
use serde_json::json;
use tokio::net::TcpListener;

fn config(command: &ComponentCommand, scenario: &str, history: HistoryVersion) -> Config {
    let mut command = command.clone();
    command
        .args
        .extend([scenario.into(), history.number().to_string()]);
    Config {
        command,
        history,
        namespace: "fixture".into(),
        options: json!({"synthetic": true}),
    }
}

async fn missing_executable() -> Test<(tempfile::TempDir, ComponentCommand)> {
    let dir = tempfile::tempdir()?;
    let mut peer = fixture("discovery_peer.py").await?;
    peer.executable = dir
        .path()
        .join("absent.exe")
        .to_str()
        .ok_or("test path")?
        .into();
    Ok((dir, peer))
}

#[tokio::test]
async fn validate_discovery_before_spawning_a_child() -> Test {
    let (_dir, peer) = missing_executable().await?;
    let binding = || config(&peer, "unused", HistoryVersion::V2);
    let mut bad = binding();
    bad.namespace = "../invalid".into();
    assert_eq!(
        bad.inspect(SessionId::new()).await.err(),
        Some(Error::InvalidConfig)
    );
    let mut oversized = binding();
    oversized.options = json!({"value":"\0".repeat(700_000)});
    assert_eq!(
        oversized.list(Scope::All, None, 1).await.err(),
        Some(Error::InvalidConfig)
    );
    let empty = Scope::Workspace {
        workspace: String::new(),
    };
    for (scope, limit) in [(Scope::All, 65), (empty, 1)] {
        let error = binding().list(scope, None, limit).await.err();
        assert_eq!(error, Some(Error::InvalidRequest));
    }
    assert_eq!(
        binding().list(Scope::All, None, 1).await.err(),
        Some(Error::Unavailable)
    );
    Ok(())
}

fn workspace() -> Scope {
    Scope::Workspace {
        workspace: "A".into(),
    }
}

#[tokio::test]
async fn only_affirmative_negotiation_and_binding_allow_discovery() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        for (scenario, expected) in [
            ("legacy", Error::Incompatible),
            ("writer", Error::Incompatible),
            ("other_history", Error::Incompatible),
            ("redirect", Error::Protocol),
            ("denied", Error::Rejected(Code::Denied)),
            ("missing", Error::Rejected(Code::NotFound)),
        ] {
            let binding = config(&peer, scenario, HistoryVersion::V2);
            let result = binding.inspect(SessionId::new()).await;
            assert_eq!(result.err(), Some(expected), "{scenario}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn filtered_progress_stays_distinct_from_results_and_problems() -> Test {
    let one = SessionId("00000000-0000-0000-0000-000000000001".parse()?);
    let two = SessionId("00000000-0000-0000-0000-000000000002".parse()?);
    let peer = fixture("discovery_peer.py").await?;
    let binding = |s| config(&peer, s, HistoryVersion::V1);
    let page = binding("filtered").list(workspace(), Some(one), 2).await?;
    assert!(page.items.is_empty() && page.unverified_scope && page.next_after == Some(two));
    let exposed = binding("exposed").list(workspace(), Some(one), 2).await;
    assert_eq!(exposed.err(), Some(Error::Protocol));
    let all = binding("all").list(Scope::All, None, 1).await?;
    assert!(
        all.items
            == [Item::Problem {
                session_id: one,
                code: Code::Unavailable
            }]
    );
    assert!(!all.unverified_scope && all.next_after.is_none());
    Ok(())
}

#[tokio::test]
async fn inspect_preserves_original_records_and_warning_across_pages() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        for history in [HistoryVersion::V1, HistoryVersion::V2] {
            for scenario in ["intact", "warned", "empty"] {
                let id = SessionId::new();
                let result = config(&peer, scenario, history).inspect(id).await?;
                let pin = result.view;
                let integrity = if scenario == "intact" {
                    Integrity::Intact
                } else {
                    Integrity::LaterWritesMayBeLost {
                        verified_bytes: 909,
                    }
                };
                assert!(
                    pin.integrity == integrity
                        && pin.session_id == id
                        && pin.revision == Revision(4)
                );
                assert!(result.availability == Availability::InUse);
                let lines: Vec<_> = result.snapshot.lines().collect();
                assert!(result.snapshot.ends_with('\n'));
                assert!(lines[0].starts_with('\t') && lines[0].ends_with(' '));
                let last = lines.last().ok_or("selection")?;
                assert!(
                    serde_json::from_str::<serde_json::Value>(last)?
                        == json!({"type":"selection","revision":4,"head":pin.head})
                );
                if scenario == "empty" {
                    assert!(lines.len() == 2 && pin.count == 0 && pin.head.is_none());
                } else {
                    assert!(lines.len() == 4 && pin.count == 2 && pin.head.is_some());
                    assert!(
                        lines[1..3]
                            .iter()
                            .all(|line| line.starts_with(' ') && line.ends_with('\t'))
                    );
                }
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reject_inconsistent_pages_and_invalid_assembled_trees() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        for (scenario, history) in [
            ("lost_warning", HistoryVersion::V2),
            ("wrong_offset", HistoryVersion::V1),
            ("wrong_id", HistoryVersion::V2),
            ("orphan", HistoryVersion::V1),
            ("duplicate", HistoryVersion::V1),
            ("absent_head", HistoryVersion::V1),
            ("reverse", HistoryVersion::V1),
            ("transition", HistoryVersion::V2),
        ] {
            let result = config(&peer, scenario, history)
                .inspect(SessionId::new())
                .await;
            assert_eq!(result.err(), Some(Error::Protocol), "{scenario}");
        }
        for scenario in ["expired", "empty_expired"] {
            let expired = config(&peer, scenario, HistoryVersion::V2)
                .inspect(SessionId::new())
                .await;
            assert_eq!(
                expired.err(),
                Some(Error::Rejected(Code::RevisionConflict)),
                "{scenario}"
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancellation_before_launch_wins_over_a_missing_executable() -> Test {
    let (_dir, peer) = missing_executable().await?;
    let binding = || config(&peer, "unused", HistoryVersion::V1);
    let result = binding().list_until(Scope::All, None, 1, async {}).await;
    assert_eq!(result.err(), Some(Failure::Cancelled));
    let result = binding().inspect_until(SessionId::new(), async {}).await;
    assert_eq!(result.err(), Some(Failure::Cancelled));
    let result = binding()
        .inspect_until(SessionId::new(), std::future::pending())
        .await;
    // A failure from the process builder is not proof that no child
    // started. The same error can follow OS launch during pipe setup.
    assert_eq!(result.err(), Some(Failure::LaunchUnconfirmed));
    let mut invalid = binding();
    invalid.command.executable.clear();
    let result = invalid
        .list_until(Scope::All, None, 1, std::future::pending())
        .await;
    assert_eq!(result.err(), Some(Failure::Operation(Error::InvalidConfig)));
    Ok(())
}

#[tokio::test]
async fn an_interruptible_observation_still_requires_a_validated_result() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        let binding = |scenario| config(&peer, scenario, HistoryVersion::V1);
        let session = SessionId::new();
        let stop = std::future::pending::<()>;
        let page = binding("all")
            .list_until(Scope::All, None, 1, stop())
            .await?;
        assert!(matches!(
            page.items.as_slice(),
            [Item::Problem {
                code: Code::Unavailable,
                ..
            }]
        ));
        let data = binding("warned").inspect_until(session, stop()).await?;
        assert!(
            data.view.session_id == session
                && data.view.integrity
                    == Integrity::LaterWritesMayBeLost {
                        verified_bytes: 909
                    }
        );
        for (scenario, error) in [
            ("other_history", Error::Incompatible),
            ("denied", Error::Rejected(Code::Denied)),
            ("expired", Error::Rejected(Code::RevisionConflict)),
            ("duplicate", Error::Protocol),
        ] {
            assert_eq!(
                binding(scenario).inspect_until(session, stop()).await.err(),
                Some(Failure::Operation(error)),
                "{scenario}"
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn interruption_settles_the_direct_child_at_each_exchange() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        let one = SessionId("00000000-0000-0000-0000-000000000001".parse()?);
        for scenario in GATES {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let binding = gated(&peer, scenario, &listener)?;
            let (cancel, wait) = tokio::sync::oneshot::channel();
            let mut running = std::pin::pin!(async {
                let stop = async {
                    let _ = wait.await;
                };
                if scenario == "list_gate" {
                    binding
                        .list_until(workspace(), Some(one), 2, stop)
                        .await
                        .map(drop)
                } else {
                    binding
                        .inspect_until(SessionId::new(), stop)
                        .await
                        .map(drop)
                }
            });
            let mut child = tokio::select! {
                _ = &mut running => return Err("operation ended before interruption".into()),
                child = super::ready(&listener) => child?,
            };
            cancel.send(()).map_err(|_| "lost stop receiver")?;
            assert_eq!(running.await, Err(Failure::Cancelled), "{scenario}");
            gate::child_stopped(&mut child).await?;
        }
        Ok(())
    })
    .await
}

const GATES: [&str; 5] = [
    "negotiate_gate",
    "bind_gate",
    "list_gate",
    "inspect_gate",
    "read_gate",
];

fn gated(peer: &ComponentCommand, scenario: &str, listener: &TcpListener) -> Test<Config> {
    let mut binding = config(peer, scenario, HistoryVersion::V2);
    binding
        .command
        .args
        .push(listener.local_addr()?.port().to_string());
    Ok(binding)
}

#[tokio::test]
async fn cancelling_at_each_discovery_exchange_retires_its_child() -> Test {
    bounded(async {
        let peer = fixture("discovery_peer.py").await?;
        let one = SessionId("00000000-0000-0000-0000-000000000001".parse()?);
        for scenario in GATES {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let binding = gated(&peer, scenario, &listener)?;
            let mut child = if scenario == "list_gate" {
                cancel(binding.list(workspace(), Some(one), 2), &listener).await?
            } else {
                cancel(binding.inspect(SessionId::new()), &listener).await?
            };
            gate::child_stopped(&mut child).await?;
        }
        Ok(())
    })
    .await
}
