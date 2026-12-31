use super::*;

impl View {
    pub(crate) fn valid(&self) -> bool {
        !self.session_id.0.is_nil()
            && validation::selection(self.head, self.count, self.revision)
            && !matches!(
                self.integrity,
                Integrity::LaterWritesMayBeLost { verified_bytes: 0 }
            )
    }
}

impl Command {
    pub(super) fn validate(&self, history: HistoryVersion) -> Result<(), Code> {
        let valid = match self {
            Self::Negotiate {
                discovery_version,
                history_version,
            } => {
                if *discovery_version != DISCOVERY_VERSION || *history_version != history.number() {
                    return Err(Code::IncompatibleVersion);
                }
                true
            }
            Self::Bind { namespace, options } => validation::binding(namespace, options),
            Self::List {
                scope,
                after,
                limit,
            } => scope.valid(*limit) && after.is_none_or(|id| !id.0.is_nil()),
            Self::Inspect { session_id } => !session_id.0.is_nil(),
            Self::Read {
                view,
                offset,
                limit,
            } => view.valid() && *offset <= view.count && validation::limit(*limit),
        };
        valid.then_some(()).ok_or(Code::InvalidParams)
    }

    pub(super) fn accepts(&self, code: Code) -> bool {
        match code {
            Code::AlreadyInitialized | Code::IncompatibleVersion => {
                matches!(self, Self::Negotiate { .. })
            }
            Code::NotInitialized => !matches!(self, Self::Negotiate { .. }),
            Code::AlreadyConfigured => matches!(self, Self::Bind { .. }),
            Code::NotConfigured => matches!(
                self,
                Self::List { .. } | Self::Inspect { .. } | Self::Read { .. }
            ),
            Code::NotFound => matches!(
                self,
                Self::Bind { .. } | Self::Inspect { .. } | Self::Read { .. }
            ),
            Code::RevisionConflict => matches!(self, Self::Read { .. }),
            Code::UnknownMethod
            | Code::InvalidParams
            | Code::LimitExceeded
            | Code::Unavailable
            | Code::Corrupt
            | Code::Denied
            | Code::Unsupported => true,
            Code::InUse
            | Code::AlreadyExists
            | Code::OperationConflict
            | Code::StaleOwner
            | Code::Uncertain => false,
        }
    }
}

impl Scope {
    pub(crate) fn valid(&self, limit: u32) -> bool {
        validation::limit(limit)
            && match self {
                Self::All => true,
                Self::Workspace { workspace } => {
                    (1..=MAX_WORKSPACE_BYTES).contains(&workspace.len())
                }
            }
    }

    // The Agent Client can check visible order against a lower bound, but
    // only the Store host knows the actual last examined identity.
    pub(crate) fn rows(&self, lower: u128, limit: u32, items: &[Item], gap: bool) -> Option<u128> {
        let all = matches!(self, Self::All);
        if (all && gap) || items.len() + usize::from(gap) > limit as usize {
            return None;
        }
        let mut last = lower;
        for item in items {
            let id = match item {
                Item::Verified { view, .. } if view.valid() => view.session_id,
                Item::Problem {
                    session_id,
                    code:
                        Code::Denied
                        | Code::Unavailable
                        | Code::Unsupported
                        | Code::Corrupt
                        | Code::LimitExceeded,
                } if all => *session_id,
                _ => return None,
            };
            if id.0.as_u128() <= last {
                return None;
            }
            last = id.0.as_u128();
        }
        Some(last)
    }

    pub(crate) fn page(
        &self,
        after: Option<SessionId>,
        limit: u32,
        items: &[Item],
        gap: bool,
        next: Option<SessionId>,
    ) -> bool {
        let all = matches!(self, Self::All);
        let lower = after.map_or(0, |id| id.0.as_u128());
        let Some(last) = self.rows(lower, limit, items, gap) else {
            return false;
        };
        // An omitted cursor candidate can itself explain a scope gap. If the
        // cursor is a returned row, a gap requires a separate examined ID.
        let mut omitted = gap;
        if let Some(id) = next {
            let cursor = id.0.as_u128();
            if cursor <= lower || cursor == u128::MAX || cursor < last || (all && cursor != last) {
                return false;
            }
            omitted |= cursor > last;
        }
        let required = items.len() + usize::from(omitted);
        required <= limit as usize
            && required as u128 <= next.map_or(u128::MAX, |id| id.0.as_u128()) - lower
    }
}

impl Request {
    pub(super) fn check(&self, reply: &Reply) -> Result<(), Error> {
        let valid = match (&self.command, reply) {
            (
                Command::Negotiate { .. },
                Reply::Negotiated {
                    role,
                    discovery_version,
                    history_version,
                    read_only: true,
                },
            ) => {
                role == "session_store"
                    && *discovery_version == DISCOVERY_VERSION
                    && *history_version == self.history.number()
            }
            (
                Command::Bind { namespace, .. },
                Reply::Bound {
                    namespace: actual,
                    read_only: true,
                },
            ) => namespace == actual,
            (
                Command::List {
                    scope,
                    after,
                    limit,
                },
                Reply::Listed {
                    items,
                    unverified_scope,
                    next_after,
                },
            ) => scope.page(*after, *limit, items, *unverified_scope, *next_after),
            (Command::Inspect { session_id }, Reply::Inspected { view, header, .. }) => {
                view.session_id == *session_id
                    && view.valid()
                    && self.history.header(header, *session_id)
            }
            (
                Command::Read {
                    view,
                    offset,
                    limit,
                },
                Reply::Page {
                    view: actual,
                    offset: start,
                    entries,
                    next_offset,
                },
            ) => {
                view == actual
                    && start == offset
                    && self.history.page(
                        view.revision,
                        view.count,
                        *offset,
                        *limit,
                        entries,
                        *next_offset,
                    )
            }
            _ => false,
        };
        valid.then_some(()).ok_or(Error::InvalidFrame)
    }
}
