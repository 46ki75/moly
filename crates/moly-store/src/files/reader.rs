//! One immutable binding and at most one frozen inspection. No writer backend.
use super::{catalog::Catalog, root_path};
use crate::{Outbound, tree::entry_page};
use moly_protocol::store::{
    Code, Error, HistoryVersion, Phase,
    discovery::{Command, Reply, Request, View},
};

pub(crate) fn channel() -> impl FnMut(&[u8], u32) -> Result<Outbound, Error> {
    let mut reader = Reader::New;
    move |line, previous| reader.exchange(line, previous)
}

enum Reader {
    New,
    Initialized(HistoryVersion),
    Bound {
        catalog: Catalog,
        installed: Option<(View, Vec<String>)>,
    },
}

impl Reader {
    fn exchange(&mut self, line: &[u8], previous: u32) -> Result<Outbound, Error> {
        let decoded = match self {
            Self::New => Request::decode_offer(line, previous),
            Self::Initialized(history) => {
                Request::decode_for(*history, line, Phase::Initialized, previous)
            }
            Self::Bound { catalog, .. } => {
                Request::decode_for(catalog.history, line, Phase::Configured, previous)
            }
        };
        // Even a malformed inspect must not leave an earlier snapshot installed.
        // Parameter errors do not identify the method; expire conservatively.
        if let (
            Self::Bound { installed, .. },
            Err(Error::Rejected {
                code: Code::InvalidParams,
                ..
            }),
        ) = (&mut *self, &decoded)
        {
            *installed = None;
        }
        let call = decoded?;
        let id = call.id();
        let reply = self
            .execute(&call)
            .map_err(|code| Error::Rejected { id, code })?;
        Ok(Outbound {
            id,
            frame: call.encode_reply(&reply),
        })
    }

    fn execute(&mut self, call: &Request) -> Result<Reply, Code> {
        match call.command() {
            Command::Negotiate {
                discovery_version,
                history_version,
            } => {
                *self = Self::Initialized(call.history_version());
                Ok(Reply::Negotiated {
                    role: "session_store".into(),
                    discovery_version: *discovery_version,
                    history_version: *history_version,
                    read_only: true,
                })
            }
            Command::Bind { namespace, options } => {
                let catalog =
                    Catalog::open(root_path(options)?, namespace, call.history_version())?;
                *self = Self::Bound {
                    catalog,
                    installed: None,
                };
                Ok(Reply::Bound {
                    namespace: namespace.clone(),
                    read_only: true,
                })
            }
            Command::List {
                scope,
                after,
                limit,
            } => {
                let Self::Bound { catalog, .. } = self else {
                    return Err(Code::NotConfigured);
                };
                let page = catalog.page(scope, *after, *limit)?;
                Ok(Reply::Listed {
                    items: page.rows,
                    unverified_scope: page.unverified_scope,
                    next_after: page.next_after,
                })
            }
            Command::Inspect { session_id } => {
                let Self::Bound { catalog, installed } = self else {
                    return Err(Code::NotConfigured);
                };
                *installed = None;
                let checked = catalog.inspect(*session_id)?;
                *installed = Some((checked.view, checked.entries));
                Ok(Reply::Inspected {
                    view: checked.view,
                    availability: checked.availability,
                    header: checked.header,
                })
            }
            Command::Read {
                view,
                offset,
                limit,
            } => {
                let Self::Bound {
                    installed: Some((pin, records)),
                    ..
                } = self
                else {
                    return Err(Code::RevisionConflict);
                };
                if pin != view {
                    return Err(Code::RevisionConflict);
                }
                let (entries, next_offset) = entry_page(records, *offset, *limit)?;
                Ok(Reply::Page {
                    view: *pin,
                    offset: *offset,
                    entries,
                    next_offset,
                })
            }
        }
    }
}
