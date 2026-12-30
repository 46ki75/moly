//! Session-owned capabilities. A run snapshots authority, not live routes.
use super::*;

#[derive(Default)]
pub(super) struct Registry {
    pub(super) entries: HashMap<String, Registered>,
}

pub(super) struct Registered {
    definition: ToolDefinition,
    pub(super) authority: Authority,
    pub(super) route: Route,
}

#[derive(Clone, Copy)]
pub(super) struct Authority {
    pub(super) executor_id: ExecutorId,
    pub(super) output: OutputPolicy,
}

// A trusted local limit is not a Client's guarded registration. In
// particular it cannot admit a mixed v3 mutation batch.
#[derive(Clone, Copy)]
pub(super) enum OutputPolicy {
    Ordinary,
    Guarded(guarded::Contract),
    Bundled(usize),
}

impl OutputPolicy {
    pub(super) fn bound(self) -> Option<usize> {
        match self {
            Self::Ordinary => None,
            Self::Guarded(contract) => Some(contract.max_output_bytes),
            Self::Bundled(limit) => Some(limit),
        }
    }

    pub(super) fn check(self, output: &Value) -> Result<(), ProtocolError> {
        if self
            .bound()
            .is_some_and(|limit| output.to_string().len() > limit)
        {
            let message = if matches!(self, Self::Bundled(_)) {
                "bundled tool exceeded its output bound"
            } else {
                "guarded tool exceeded its output bound; outcome uncertain"
            };
            return Err(error("result_contract", message));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(super) enum Route {
    InProcess {
        executor: Arc<LocalExecutor>,
        position: usize,
    },
    Client(Connection),
}

impl Registry {
    pub(super) fn new(local: Option<&Arc<LocalExecutor>>) -> Self {
        let mut registry = Self::default();
        if let Some(executor) = local {
            for (position, (definition, limit)) in executor.capabilities().enumerate() {
                let route = Route::InProcess {
                    executor: executor.clone(),
                    position,
                };
                registry.insert(
                    definition,
                    executor.id(),
                    OutputPolicy::Bundled(limit),
                    route,
                );
            }
        }
        registry
    }

    fn insert(
        &mut self,
        definition: ToolDefinition,
        executor_id: ExecutorId,
        output: OutputPolicy,
        route: Route,
    ) {
        self.entries.insert(
            definition.name.clone(),
            Registered {
                definition,
                authority: Authority {
                    executor_id,
                    output,
                },
                route,
            },
        );
    }

    pub(super) fn remove_client(&mut self, id: ConnectionId) {
        self.entries.retain(|_, tool| !tool.route.owned_by(id));
    }

    pub(super) fn register(
        &mut self,
        connection: Connection,
        params: Value,
        guarded: bool,
    ) -> Result<ExecutorId, ProtocolError> {
        self.prune_disconnected();
        let tools = guarded::registrations(params, guarded)?;
        if tools.len() > 32 {
            return Err(error("limit", "too many tools"));
        }
        let mut names = HashSet::new();
        for (tool, _) in &tools {
            if tool.name.is_empty()
                || tool.name.len() > 64
                || !tool
                    .name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                || !tool.input_schema.is_object()
                || !names.insert(&tool.name)
                || self
                    .entries
                    .get(&tool.name)
                    .is_some_and(|existing| !existing.route.owned_by(connection.id))
            {
                return Err(error(
                    "invalid_tool",
                    "invalid, reserved, or occupied tool name/schema",
                ));
            }
        }
        self.remove_client(connection.id);
        // A delayed assignment must not authorize a replacement callback on the same connection.
        let executor_id = ExecutorId::new();
        for (definition, contract) in tools {
            self.insert(
                definition,
                executor_id,
                contract.map_or(OutputPolicy::Ordinary, OutputPolicy::Guarded),
                Route::Client(connection.clone()),
            );
        }
        Ok(executor_id)
    }

    fn prune_disconnected(&mut self) {
        self.entries.retain(|_, tool| !tool.route.is_closed());
    }

    pub(super) fn snapshot(&mut self) -> (Vec<ToolDefinition>, HashMap<String, Authority>) {
        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        enum Order<'a> {
            InProcess(usize),
            Client(&'a str),
        }
        self.prune_disconnected();
        let mut tools: Vec<_> = self.entries.values().collect();
        tools.sort_unstable_by_key(|tool| match tool.route {
            Route::InProcess { position, .. } => Order::InProcess(position),
            Route::Client(_) => Order::Client(&tool.definition.name),
        });
        tools
            .into_iter()
            .map(|tool| {
                let authority = (tool.definition.name.clone(), tool.authority);
                (tool.definition.clone(), authority)
            })
            .unzip()
    }

    pub(super) fn route(&self, name: &str, executor_id: ExecutorId) -> Option<&Route> {
        self.entries
            .get(name)
            .filter(|tool| tool.authority.executor_id == executor_id)
            .map(|tool| &tool.route)
    }
}

impl Route {
    fn owned_by(&self, id: ConnectionId) -> bool {
        matches!(self, Self::Client(connection) if connection.id == id)
    }

    pub(super) fn is_closed(&self) -> bool {
        matches!(self, Self::Client(connection) if connection.closed.is_cancelled())
    }

    pub(super) async fn execute(
        self,
        workspace: &str,
        request: ToolExecute,
        cancel: &CancellationToken,
    ) -> Result<ToolResult, ProtocolError> {
        match self {
            Self::InProcess { executor, .. } => executor.execute(workspace, request).await,
            Self::Client(connection) => {
                let (reply, rx) = oneshot::channel();
                connection.emit(Output::Tool {
                    request,
                    cancel: cancel.clone(),
                    reply,
                })?;
                tokio::select! {
                    biased;
                    _ = connection.closed() => Err(error("executor_lost", "tool executor disconnected")),
                    result = rx => result.unwrap_or_else(|_| Err(error("executor_lost", "tool executor disconnected"))),
                }
            }
        }
    }
}

#[test]
fn only_bundled_routes_inherit_the_local_output_limits() -> Result<(), ProtocolError> {
    use moly_protocol::workspace::{MAX_OBSERVATION_BYTES, MAX_READ_OUTPUT_BYTES};

    let read = MAX_READ_OUTPUT_BYTES as usize;
    for executor in [LocalExecutor::new(), LocalExecutor::with_discovery()] {
        let local = Arc::new(executor);
        let mut registry = Registry::new(Some(&local));
        let (definitions, snapshot) = registry.snapshot();
        for tool in &definitions {
            let policy = snapshot[&tool.name].output;
            let expected = match tool.name.as_str() {
                "read_file" => read,
                "list_directory" | "read_lines" | "search_text" => MAX_OBSERVATION_BYTES,
                _ => panic!("unexpected bundled tool"),
            };
            assert!(matches!(policy, OutputPolicy::Bundled(n) if n == expected));
            assert!(expected <= history::v2::MAX_OUTPUT_BYTES);
        }
        // Identical schemas and names from a different Executor carry no such authority.
        let mut replacement = Registry::new(None);
        let session = SessionId::new();
        let (client, _rx) = Connection::new();
        let params = json!({"session_id":session, "tools":definitions});
        let first = replacement.register(client.clone(), params.clone(), false)?;
        let (_, ordinary) = replacement.snapshot();
        assert_eq!(ordinary.len(), definitions.len());
        assert!(ordinary.values().all(|a| a.output.bound().is_none()));
        let guarded = json!({"session_id":session,"tools":[{
            "definition":workspace::read_file(), "effect":"read_only", "max_output_bytes":17
        }]});
        let second = replacement.register(client.clone(), guarded, true)?;
        let (_, declared) = replacement.snapshot();
        assert_ne!(first, second);
        assert_eq!(declared["read_file"].output.bound(), Some(17));
        replacement.register(client, params, false)?;
        assert_eq!(replacement.snapshot().1["read_file"].output.bound(), None);
        assert_eq!(declared["read_file"].output.bound(), Some(17));
        assert_eq!(snapshot["read_file"].output.bound(), Some(read));
    }
    Ok(())
}

#[test]
fn snapshot_keeps_executor_order_then_sorted_client_names() -> Result<(), ProtocolError> {
    let local = Arc::new(LocalExecutor::with_discovery());
    let mut registry = Registry::new(Some(&local));
    let (client, _output) = Connection::new();
    let tools = ["zeta", "alpha"]
        .map(|name| json!({"name":name,"description":"fixture","input_schema":{}}));
    let params = json!({"session_id":SessionId::new(),"tools":tools});
    let hosted = registry.register(client, params, false)?;
    let (definitions, authorities) = registry.snapshot();
    let mut expected: Vec<_> = local.capabilities().map(|(tool, _)| tool.name).collect();
    expected.extend(["alpha".into(), "zeta".into()]);
    assert!(definitions.into_iter().map(|tool| tool.name).eq(expected));
    assert_eq!(authorities["read_file"].executor_id, local.id());
    assert_eq!(authorities["alpha"].executor_id, hosted);
    assert!(
        authorities
            .values()
            .all(|tool| !matches!(tool.output, OutputPolicy::Guarded(_)))
    );
    Ok(())
}
