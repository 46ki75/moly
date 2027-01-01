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
    #[error("creation still pending")]
    Pending,
    #[error("creation result already taken")]
    Taken,
}

enum Phase {
    Creating(JoinHandle<Result<StoreClient, Failure>>),
    Acquiring(JoinHandle<Result<Box<Writer>, Failure>>),
    Complete(Option<Result<Box<Writer>, CreateError>>),
}

impl Phase {
    fn failed(error: CreateError) -> Self {
        Self::Complete(Some(Err(error)))
    }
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

    /// A parent future may buffer even a completed wait and then be dropped.
    /// Keep both the exchange and its result here until explicit handoff.
    pub(in crate::core) async fn wait(&mut self) {
        use CreateError::{Created, NotSent, Unconfirmed};
        if let Phase::Creating(job) = &mut self.phase {
            self.phase = match job.await {
                Ok(Ok(client)) => self.acquire(client),
                Ok(Err(e @ Failure::Store(Error::Unconfirmed(_) | Error::Uncertain))) => {
                    Phase::failed(Unconfirmed(e))
                }
                Ok(Err(e)) => Phase::failed(NotSent(e)),
                Err(_) => Phase::failed(Unconfirmed(Failure::WorkerLost)),
            };
        }
        if let Phase::Acquiring(job) = &mut self.phase {
            let result = job
                .await
                .unwrap_or(Err(Failure::WorkerLost))
                .map_err(Created)
                .and_then(|writer| Self::checked(writer, &self.handoff));
            self.phase = Phase::Complete(Some(result));
        }
    }

    // A confirmed creation remains confirmed even if acquisition fails.
    fn acquire(&self, mut client: StoreClient) -> Phase {
        let Command::Create {
            session_id, header, ..
        } = self.command.clone()
        else {
            return Phase::failed(CreateError::Created(Failure::Inconsistent));
        };
        let binding = self.binding.clone();
        let waker = self.handoff.clone();
        Phase::Acquiring(worker(move || async move {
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
        }))
    }

    /// Transfer the outcome once, directly into host ownership. Never
    /// infer current Store ownership from an earlier completed wait.
    pub(in crate::core) fn take_result(&mut self) -> Result<Box<Writer>, CreateError> {
        let Phase::Complete(result) = &mut self.phase else {
            return Err(CreateError::Pending);
        };
        let writer = result.take().ok_or(CreateError::Taken)??;
        Self::checked(writer, Waker::noop())
    }

    fn checked(mut writer: Box<Writer>, waker: &Waker) -> Result<Box<Writer>, CreateError> {
        probe(&mut writer, waker);
        if writer.is_fenced() {
            return Err(CreateError::Created(Failure::Fenced));
        }
        Ok(writer)
    }
}
