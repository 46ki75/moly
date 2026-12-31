//! Isolated, read-only discovery v1. No writer methods or credential slot.
//!
//! Use one trusted local process per explicit list page or complete inspection.
//! All reads of an inspection share that process; no pin crosses channels.
//! The Agent Server must authorize each operation and bound concurrent work,
//! including cleanup and [blocking pipe workers](crate). Poll on a dedicated
//! worker, not a mailbox: encoding, decoding and whole-tree checks are synchronous.
//! To interrupt, signal [Config::list_until] or [Config::inspect_until] and
//! keep polling until settlement. Dropping a pending operation instead
//! requests termination, not confirmed reaping.
use crate::{
    Error, OPERATION,
    process::{Channel, Process},
};
use moly_protocol::{
    SessionId,
    history::{HistoryRecord, MAX_SNAPSHOT_BYTES, Selection},
    model::ComponentCommand,
    store::{
        HistoryVersion, MAX_ITEMS,
        discovery::{Command, DISCOVERY_VERSION, Item, Reply, Request, Scope, View},
    },
};
use serde_json::Value;
use std::{future::pending, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::Instant,
};

// Do not multiply the per-exchange deadline by up to 100,000 one-entry pages.
const READ_BUDGET: Duration = Duration::from_secs(120);

/// Check native command syntax and environment key uniqueness without
/// launching a Store. This checks neither availability nor authorization.
pub fn check_command(command: &ComponentCommand) -> Result<(), Error> {
    Process::prepare(command).map(drop)
}

/// An explicitly resolved, trusted local binding. Construction does no I/O.
/// No secrets in options, arguments or environment. Never accept launch
/// authority from stored data.
pub struct Config {
    /// Absolute executable, literal arguments and complete explicit environment.
    pub command: ComponentCommand,
    /// Exact portable history version; no downgrade or format inference.
    pub history: HistoryVersion,
    /// Existing namespace. Discovery must never create it.
    pub namespace: String,
    /// Implementation-specific nonsecret options.
    pub options: Value,
}

/// One catalog observation. Not a snapshot across pages or an ownership grant.
pub struct Page {
    /// Ordered matches or explicit all-scope problems.
    pub items: Vec<Item>,
    /// Some candidates could not be safely matched to the requested workspace.
    pub unverified_scope: bool,
    /// Private scan position, possibly identifying a nonmatch. Never forward
    /// to a Client. Only `None` means final, even when there are no items.
    pub next_after: Option<SessionId>,
}

pub use moly_protocol::saved::Inspection;

/// Redacted outcome of an interruptible discovery operation. Do not
/// recycle child capacity on [Failure::LaunchUnconfirmed], [Failure::Cleanup]
/// or a lost worker.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    /// Stopped before launch or after reaping the direct child.
    #[error("Session Store discovery cancelled")]
    Cancelled,
    /// Refusal or failure with no outstanding direct child.
    #[error(transparent)]
    Operation(#[from] Error),
    /// The process builder failed. Even a missing executable and a failure
    /// attaching pipes to an already running child can look the same here.
    #[error("Session Store discovery launch unconfirmed")]
    LaunchUnconfirmed,
    /// Cannot confirm direct-child cleanup, regardless of the RPC outcome.
    #[error("Session Store discovery cleanup unconfirmed")]
    Cleanup {
        /// Original failure if an exchange failed before cleanup.
        operation: Option<Error>,
        /// Failure from terminating and waiting for the child.
        cleanup: Error,
    },
}

impl Failure {
    // Existing non-interruptible callers see the original operation error
    // first, even if the subsequent cleanup also failed.
    fn original(self) -> Error {
        match self {
            Self::Operation(error) => error,
            Self::LaunchUnconfirmed => Error::Unavailable,
            Self::Cleanup { operation, cleanup } => operation.unwrap_or(cleanup),
            Self::Cancelled => Error::Closed,
        }
    }
}

enum Observation {
    Listed(Page),
    Inspected(Inspection),
}

impl Config {
    /// Launch for one explicitly scoped page. The caller must bind any
    /// continuation to the original authorization, configuration and scope.
    pub async fn list(
        self,
        scope: Scope,
        after: Option<SessionId>,
        limit: u32,
    ) -> Result<Page, Error> {
        self.list_until(scope, after, limit, pending())
            .await
            .map_err(Failure::original)
    }

    /// Like [Self::list], but stop on a signal and still await direct-child
    /// cleanup. Retain and poll this operation even if its caller disconnects.
    /// Interruption is cooperative, not a preemptive limit on spawn or CPU work.
    pub async fn list_until(
        self,
        scope: Scope,
        after: Option<SessionId>,
        limit: u32,
        stop: impl Future<Output = ()>,
    ) -> Result<Page, Failure> {
        let Observation::Listed(page) = self
            .run(
                Command::List {
                    scope,
                    after,
                    limit,
                },
                stop,
            )
            .await?
        else {
            return Err(Error::Protocol.into());
        };
        Ok(page)
    }

    /// Launch for one authorized identity, independently of earlier listings.
    /// Fetch all pinned pages, including an empty history's final page, and
    /// validate the complete tree before exposing any content.
    pub async fn inspect(self, session_id: SessionId) -> Result<Inspection, Error> {
        self.inspect_until(session_id, pending())
            .await
            .map_err(Failure::original)
    }

    /// Like [Self::inspect], with the [Self::list_until] settlement rules.
    /// No partial results. Recheck authorization before publishing a result:
    /// a stop racing synchronous validation cannot interrupt it.
    pub async fn inspect_until(
        self,
        session_id: SessionId,
        stop: impl Future<Output = ()>,
    ) -> Result<Inspection, Failure> {
        let history = self.history;
        let Observation::Inspected(result) =
            self.run(Command::Inspect { session_id }, stop).await?
        else {
            return Err(Error::Protocol.into());
        };
        result.validate(history).map_err(|_| Error::Protocol)?;
        Ok(result)
    }

    async fn run(
        self,
        operation: Command,
        stop: impl Future<Output = ()>,
    ) -> Result<Observation, Failure> {
        let history = self.history;
        let offer = Request::new_for(
            history,
            1,
            Command::Negotiate {
                discovery_version: DISCOVERY_VERSION,
                history_version: history.number(),
            },
        )
        .map_err(|_| Error::InvalidConfig)?;
        let bind = Request::new_for(
            history,
            2,
            Command::Bind {
                namespace: self.namespace,
                options: self.options,
            },
        )
        .map_err(|_| Error::InvalidConfig)?;
        let setup = bind.encode().map_err(|_| Error::InvalidConfig)?;
        let call = Request::new_for(history, 3, operation).map_err(|_| Error::InvalidRequest)?;
        let bytes = call.encode().map_err(|_| Error::InvalidRequest)?;
        tokio::pin!(stop);
        let child = tokio::select! {
            biased;
            () = &mut stop => return Err(Failure::Cancelled),
            // Only explicit command validation is known to precede spawn.
            // Tokio can fail after OS launch but before installing kill-on-drop.
            child = async { Process::spawn(&self.command) } => match child {
                Ok(child) => child,
                Err(Error::InvalidConfig) => return Err(Error::InvalidConfig.into()),
                Err(_) => return Err(Failure::LaunchUnconfirmed),
            },
        };
        let exchange = async |child: &mut Process| {
            child.bind_discovery(&offer, &bind, setup).await?;
            let reply = child
                .query(&call, bytes, Instant::now() + OPERATION)
                .await?;
            match reply {
                Reply::Listed {
                    items,
                    unverified_scope,
                    next_after,
                } => Ok(Observation::Listed(Page {
                    items,
                    unverified_scope,
                    next_after,
                })),
                Reply::Inspected {
                    view,
                    availability,
                    header,
                } => {
                    let snapshot = read(child, history, view, header).await?;
                    Ok(Observation::Inspected(Inspection {
                        view,
                        availability,
                        snapshot,
                    }))
                }
                _ => Err(Error::Protocol),
            }
        };
        settle(child, exchange, Process::stop, stop).await
    }
}

// Keep exchange selection and settlement together. In particular, an
// interrupted exchange releases its borrow, not ownership of the child.
async fn settle<C, T>(
    mut child: C,
    exchange: impl AsyncFnOnce(&mut C) -> Result<T, Error>,
    cleanup: impl AsyncFnOnce(C) -> Result<(), Error>,
    stop: impl Future<Output = ()>,
) -> Result<T, Failure> {
    tokio::pin!(stop);
    let result = tokio::select! {
        biased;
        () = &mut stop => None,
        result = exchange(&mut child) => Some(result),
    };
    // Never race cleanup itself against the original stop signal.
    if let Err(cleanup) = cleanup(child).await {
        return Err(Failure::Cleanup {
            operation: result.and_then(Result::err),
            cleanup,
        });
    }
    // None means the stop future already completed. Never poll it twice.
    let observation = result.ok_or(Failure::Cancelled)??;
    tokio::select! {
        biased;
        () = stop => Err(Failure::Cancelled),
        () = std::future::ready(()) => Ok(observation),
    }
}

async fn read(
    child: &mut Channel<impl AsyncWrite + Unpin, impl AsyncRead + Unpin>,
    history: HistoryVersion,
    view: View,
    mut snapshot: String,
) -> Result<String, Error> {
    let expires = Instant::now() + READ_BUDGET;
    let tail = serde_json::to_string(&HistoryRecord::Selection(Selection {
        revision: view.revision.0,
        head: view.head,
    }))
    .map_err(|_| Error::Protocol)?;
    snapshot.push('\n');
    let mut remaining = MAX_SNAPSHOT_BYTES
        .checked_sub(snapshot.len() + tail.len() + 1)
        .ok_or(Error::Protocol)?;
    let mut offset = 0;
    loop {
        // The codec checks the complete view, offset and forward progress.
        // Offsets are bounded by MAX_ENTRIES, so IDs strictly increase.
        let call = Request::new_for(
            history,
            4 + offset,
            Command::Read {
                view,
                offset,
                limit: MAX_ITEMS as u32,
            },
        )
        .map_err(|_| Error::Protocol)?;
        let bytes = call.encode().map_err(|_| Error::Protocol)?;
        let deadline = expires.min(Instant::now() + OPERATION);
        let Reply::Page {
            entries,
            next_offset,
            ..
        } = child.query(&call, bytes, deadline).await?
        else {
            return Err(Error::Protocol);
        };
        for record in entries {
            remaining = remaining
                .checked_sub(record.len() + 1)
                .ok_or(Error::Protocol)?;
            snapshot.push_str(&record);
            snapshot.push('\n');
        }
        let Some(next) = next_offset else { break };
        offset = next;
    }
    snapshot.push_str(&tail);
    snapshot.push('\n');
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use moly_protocol::store::{Revision, discovery::Integrity};
    use serde_json::json;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn failed_cleanup_overrides_every_exchange_outcome() {
        for (exchange, expected) in [
            (None, None),
            (Some(Ok(())), None),
            (Some(Err(Error::Protocol)), Some(Error::Protocol)),
        ] {
            let interrupt = exchange.is_none();
            let failure = settle(
                (),
                async |_| exchange.expect("stop takes precedence"),
                async |_| Err(Error::Timeout),
                async {
                    if !interrupt {
                        pending::<()>().await;
                    }
                },
            )
            .await;
            assert_eq!(
                failure,
                Err(Failure::Cleanup {
                    operation: expected,
                    cleanup: Error::Timeout
                })
            );
        }
        for (operation, original) in [
            (None, Error::Unavailable),
            (Some(Error::Protocol), Error::Protocol),
        ] {
            let failure = Failure::Cleanup {
                operation,
                cleanup: Error::Unavailable,
            };
            assert_eq!(failure.original(), original);
        }
    }

    #[tokio::test]
    async fn interruption_never_shortcuts_cleanup_or_repolls_a_completed_stop()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::sync::oneshot;

        for exchange in [None, Some(Ok(())), Some(Err(Error::Protocol))] {
            let failed = matches!(exchange, Some(Err(_)));
            let (interrupt, wait) = oneshot::channel();
            let (release, gate) = oneshot::channel();
            let mut work = std::pin::pin!(settle(
                (),
                async |_| match exchange {
                    None => pending().await,
                    Some(result) => result,
                },
                async |_| gate.await.map_err(|_| Error::Unavailable),
                async {
                    let _ = wait.await;
                },
            ));
            // Interrupt pending I/O, or signal during cleanup of an already
            // finished exchange. Neither may bypass the cleanup gate.
            for signal in [None, Some(interrupt)] {
                if let Some(signal) = signal {
                    signal.send(()).map_err(|_| "lost stop receiver")?;
                }
                tokio::select! {
                    biased;
                    _ = &mut work => return Err("returned before reaping".into()),
                    () = std::future::ready(()) => (),
                }
            }
            release.send(()).map_err(|_| "lost cleanup")?;
            let expected = if failed {
                Failure::Operation(Error::Protocol)
            } else {
                Failure::Cancelled
            };
            assert_eq!(work.await, Err(expected));
        }
        Ok(())
    }

    fn entry(sequence: u32) -> String {
        json!({"type":"entry","id":SessionId::new(),"parent_id":null,
            "sequence":sequence,"timestamp_ms":0,"data":{"kind":"user","text":"fixture"}})
        .to_string()
    }

    // Each poll emits one request before we advance the clock and reply.
    async fn pages(
        view: View,
        prefix: String,
        entries: &[String],
        delay: Duration,
    ) -> Result<Result<String, Error>, Box<dyn std::error::Error>> {
        let mut sent = Vec::new();
        let (receiver, mut sender) = tokio::io::simplex(4096);
        let mut channel = Channel::scripted(&mut sent, receiver);
        let mut pending = Box::pin(read(&mut channel, HistoryVersion::V1, view, prefix));
        for (offset, record) in entries.iter().enumerate() {
            tokio::select! {
                biased;
                _ = &mut pending => return Err("premature completion".into()),
                _ = std::future::ready(()) => (),
            }
            let reply = json!({"version":1,"type":"response","id":4+offset,
                "result":{"view":view,"offset":offset,"entries":[record],
                "next_offset":(offset+1<view.count as usize).then_some(offset+1)}});
            tokio::time::advance(delay).await;
            sender.write_all(format!("{reply}\n").as_bytes()).await?;
        }
        let result = pending.await;
        assert_eq!(
            sent.iter().filter(|&&byte| byte == b'\n').count(),
            entries.len()
        );
        Ok(result)
    }

    #[tokio::test(start_paused = true)]
    async fn snapshot_overflow_stops_before_requesting_another_page()
    -> Result<(), Box<dyn std::error::Error>> {
        let entries = [entry(1), entry(2)];
        let selection = json!({"type":"selection","revision":3,"head":null});
        let suffix = format!("\n{}\n{}\n{selection}\n", entries[0], entries[1]);
        for overflow in [false, true] {
            // Simulate the accumulated bytes with one prefix rather than
            // transferring 64 MiB through the in-memory pipe.
            let mut bytes = Vec::with_capacity(MAX_SNAPSHOT_BYTES + 1);
            bytes.resize(
                MAX_SNAPSHOT_BYTES - suffix.len() + usize::from(overflow),
                b' ',
            );
            let prefix = String::from_utf8(bytes)?;
            let view = View {
                session_id: SessionId::new(),
                revision: Revision(3),
                count: if overflow { 3 } else { 2 },
                head: None,
                integrity: Integrity::Intact,
            };
            let result = pages(view, prefix, &entries, Duration::ZERO).await?;
            if overflow {
                assert!(matches!(result, Err(Error::Protocol)));
            } else {
                let snapshot = result?;
                assert_eq!(snapshot.len(), MAX_SNAPSHOT_BYTES);
                assert!(snapshot.ends_with('\n'));
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_pinned_read_has_both_per_page_and_aggregate_deadlines()
    -> Result<(), Box<dyn std::error::Error>> {
        // One late page, then fourteen individually timely pages whose sum is late.
        for (count, delay) in [(1, 11), (14, 9)] {
            let view = View {
                session_id: SessionId::new(),
                revision: Revision(u64::from(count)),
                count,
                head: None,
                integrity: Integrity::Intact,
            };
            let entries: Vec<_> = (1..=count).map(entry).collect();
            let result = pages(view, String::new(), &entries, Duration::from_secs(delay)).await?;
            assert!(matches!(result, Err(Error::Timeout)));
        }
        Ok(())
    }
}
