//! Create an empty conversation, never resume one. No user input, activation
//! or authority to run a model or tool.
use super::{Failure, Writer, probe, worker};
use crate::core::Server;
use moly_protocol::{
    ServerId, SessionId,
    history::{
        EntryId, ExportScope, SessionHeader,
        v2::{FORMAT_VERSION, HistoryRecord},
    },
    store::{Command, OperationId, Revision, discovery::MAX_WORKSPACE_BYTES},
};
use moly_store_client::{Config, Error, StoreClient};
use std::{sync::Arc, task::Waker};
use tokio::task::JoinHandle;

#[path = "../../../../../../conformance/session-store/creation.rs"]
mod tests;

#[derive(Debug, thiserror::Error)]
pub(in crate::core) enum CreateError {
    #[error("creation not dispatched: {0}")]
    NotSent(Failure),
    #[error("creation unconfirmed: {0}")]
    Unconfirmed(Failure),
    #[error("session created but fresh writer unavailable: {0}")]
    Created(Failure),
    #[error("creation already settled")]
    Settled,
}

enum Phase {
    Creating(JoinHandle<Result<StoreClient, Failure>>),
    Acquiring(JoinHandle<Result<Box<Writer>, Failure>>),
    Settled,
}

/// One Server configuration observed before saving. The host supplies a
/// trusted, lossless workspace lookup, never a Client filter or stored hint.
pub(in crate::core) struct Association {
    server: ServerId,
    revision: u64,
    execution: String,
    workspace: String,
}

impl Association {
    pub(in crate::core) fn prepare(
        server: &Server,
        resolve: impl FnOnce(&str) -> Option<String>,
    ) -> Result<Self, Failure> {
        let (revision, execution) = {
            let current = server.0.config.lock().map_err(|_| Failure::Workspace)?;
            let config = current.config.as_ref().ok_or(Failure::Workspace)?;
            (current.revision, config.workspace.clone())
        };
        // A failed lookup must not create an unassociated or unfilterable session.
        let workspace = resolve(&execution)
            .filter(|key| (1..=MAX_WORKSPACE_BYTES).contains(&key.len()))
            .ok_or(Failure::Workspace)?;
        Ok(Self {
            server: server.id(),
            revision,
            execution,
            workspace,
        })
    }

    /// Exact configured directory for the pre-save notice, not the grouping key.
    pub(in crate::core) fn execution(&self) -> &str {
        &self.execution
    }

    fn admit(self, server: &Server) -> Result<String, Failure> {
        let current = server
            .0
            .config
            .lock()
            .map_err(|_| Failure::StaleWorkspace)?;
        // Admission fixes the association. A later apply, even before the
        // durable receipt, cannot redirect this creation or authorize a run.
        if server.id() != self.server
            || current.revision != self.revision
            || current
                .config
                .as_ref()
                .is_none_or(|c| c.workspace != self.execution())
            || server.0.shutdown.is_cancelled()
        {
            return Err(Failure::StaleWorkspace);
        }
        Ok(self.workspace)
    }
}

/// The host retains this outside Client tasks, including through shutdown
/// and uncertainty. Keep the exact intent, not the Store credential. Even
/// an exact creation retry could publish a new session; never retry here.
#[must_use]
pub(in crate::core) struct Creation {
    binding: Arc<Config>,
    command: Command,
    phase: Phase,
    handoff: Waker,
}

impl Creation {
    pub(in crate::core) fn begin(
        server: &Server,
        association: Association,
        binding: Config,
        credential: Option<String>,
        created_at_ms: u64,
    ) -> Result<Self, Failure> {
        let workspace = association.admit(server)?;
        let session_id = SessionId::new();
        let header = HistoryRecord::Session(SessionHeader {
            session_id,
            format_version: FORMAT_VERSION,
            scope: ExportScope::FullTree,
            created_at_ms,
            workspace: Some(workspace),
            name: None,
            forked_from: None,
        });
        let command = Command::Create {
            session_id,
            operation_id: OperationId(EntryId::new().0),
            header: serde_json::to_string(&header).map_err(|_| Failure::Inconsistent)?,
        };
        let binding = Arc::new(binding);
        let config = binding.clone();
        let request = command.clone();
        let phase = Phase::Creating(worker(move || async move {
            let mut client = Writer::launch(&config, credential).await?;
            // StoreClient checks operation, identity, revision zero and durable_through.
            client.request(request).await?;
            Ok(client)
        }));
        Ok(Self {
            binding,
            command,
            phase,
            handoff: Waker::noop().clone(),
        })
    }

    /// Dropping the wait never drops the exchange. A confirmed creation is
    /// permanent even if acquisition, paging or the second worker fails.
    pub(in crate::core) async fn finish(&mut self) -> Result<Box<Writer>, CreateError> {
        use CreateError::{Created, NotSent, Settled, Unconfirmed};
        if let Phase::Creating(job) = &mut self.phase {
            let result = job.await;
            self.phase = Phase::Settled;
            let mut client = match result {
                Ok(Ok(client)) => client,
                Ok(Err(e @ Failure::Store(Error::Unconfirmed(_) | Error::Uncertain))) => {
                    return Err(Unconfirmed(e));
                }
                Ok(Err(e)) => return Err(NotSent(e)),
                Err(_) => return Err(Unconfirmed(Failure::WorkerLost)),
            };
            let Command::Create {
                session_id, header, ..
            } = self.command.clone()
            else {
                return Err(Created(Failure::Inconsistent));
            };
            let binding = self.binding.clone();
            let waker = self.handoff.clone();
            self.phase = Phase::Acquiring(worker(move || async move {
                let grant = client.acquire_with_capacity(session_id).await?;
                if grant.header != header {
                    return Err(Failure::Inconsistent);
                }
                // Another owner can commit and release between calls. Even
                // a head-only change to the empty root advances revision.
                let pin = &grant.summary;
                if pin.revision != Revision(0) || pin.head.is_some() || pin.count != 0 {
                    return Err(Failure::Advanced);
                }
                let mut writer = Box::new(Writer::load(binding, client, grant).await?);
                probe(&mut writer, &waker);
                Ok(writer)
            }));
        }
        let Phase::Acquiring(job) = &mut self.phase else {
            return Err(Settled);
        };
        let result = job.await;
        self.phase = Phase::Settled;
        let mut writer = result
            .map_err(|_| Created(Failure::WorkerLost))?
            .map_err(Created)?;
        probe(&mut writer, Waker::noop());
        if writer.is_fenced() {
            return Err(Created(Failure::Fenced));
        }
        Ok(writer)
    }
}
