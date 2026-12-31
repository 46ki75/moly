//! Bundled MSSP v1/v2 Stores and a separate Linux discovery channel. Mode selection is explicit; no fallback.
use moly_protocol::store::{
    Code, Command, Durability, Error, HistoryVersion, MAX_FRAME_BYTES, Phase, Protocol, Reply,
    Request, Response, encode_error,
};
use std::{
    env,
    io::{self, BufRead, Read, Write},
    process::ExitCode,
};

#[cfg(target_os = "linux")]
mod files;
#[cfg(target_os = "linux")]
mod journal;
mod memory;
mod tree;

enum Backend {
    Memory(Option<memory::Memory>),
    Jsonl {
        #[cfg(target_os = "linux")]
        store: Option<files::Files>,
    },
}

impl Backend {
    fn durability(&self) -> Durability {
        match self {
            Self::Memory(_) => Durability::Volatile,
            Self::Jsonl { .. } => Durability::ProcessCrash,
        }
    }

    fn configure(
        &mut self,
        history: HistoryVersion,
        namespace: &str,
        options: &serde_json::Value,
    ) -> Result<(), Code> {
        let params = options.as_object().ok_or(Code::InvalidParams)?;
        match self {
            Self::Memory(store) if params.is_empty() => {
                *store = Some(memory::Memory::new(history));
                Ok(())
            }
            Self::Memory(_) => Err(Code::InvalidParams),
            #[cfg(target_os = "linux")]
            Self::Jsonl { store } => {
                *store = Some(files::Files::bind(
                    files::root_path(options)?,
                    namespace,
                    history,
                )?);
                Ok(())
            }
            #[cfg(not(target_os = "linux"))]
            Self::Jsonl { .. } => {
                let _ = namespace;
                Err(Code::Unsupported)
            }
        }
    }
}

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let mut backend = match (args.next().as_deref().and_then(|s| s.to_str()), args.next()) {
        (Some("--memory"), None) => Backend::Memory(None),
        (Some("--jsonl"), None) => {
            // This dedicated process creates only private directories and
            // files. An inherited owner mask could strand a read-only lock.
            #[cfg(target_os = "linux")]
            rustix::process::umask(rustix::fs::Mode::RWXG | rustix::fs::Mode::RWXO);
            Backend::Jsonl {
                #[cfg(target_os = "linux")]
                store: None,
            }
        }
        #[cfg(target_os = "linux")]
        (Some("--jsonl-discovery"), None) => return serve(files::discovery_channel()),
        _ => {
            #[cfg(target_os = "linux")]
            eprintln!("Usage: moly-store --memory | --jsonl | --jsonl-discovery");
            #[cfg(not(target_os = "linux"))]
            eprintln!("Usage: moly-store --memory | --jsonl");
            return ExitCode::FAILURE;
        }
    };
    let mut negotiated: Option<(Protocol, Phase)> = None;
    serve(|line, previous| {
        let call = match negotiated {
            None => Request::decode_offer(line, previous),
            Some((protocol, phase)) => protocol.decode(line, phase, previous),
        }?;
        let reply = dispatch(&mut backend, &call).map_err(|code| Error::Rejected {
            id: call.id(),
            code,
        })?;
        match reply {
            Response::Standard(Reply::Initialized { .. }) => {
                negotiated = Some((call.protocol(), Phase::Initialized))
            }
            Response::Standard(Reply::Configured { .. }) => {
                negotiated = Some((call.protocol(), Phase::Configured))
            }
            _ => {}
        }
        Ok(Outbound {
            id: call.id(),
            frame: call.encode_response(&reply, Some(backend.durability())),
        })
    })
}

// A local encoding failure is a process error, not malformed input or a refusal.
struct Outbound {
    id: u32,
    frame: Result<Vec<u8>, Error>,
}

fn serve(exchange: impl FnMut(&[u8], u32) -> Result<Outbound, Error>) -> ExitCode {
    match frames(exchange, io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(()) => ExitCode::FAILURE,
    }
}

// Share only the framed, correlated exchange loop, never dispatch or binding.
fn frames(
    mut exchange: impl FnMut(&[u8], u32) -> Result<Outbound, Error>,
    mut input: impl BufRead,
    mut output: impl Write,
) -> Result<(), ()> {
    let mut previous = 0;
    let mut line = Vec::new();
    loop {
        line.clear();
        input
            .by_ref()
            .take(MAX_FRAME_BYTES as u64 + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| ())?;
        if line.pop() != Some(b'\n') {
            return Ok(());
        }
        let (id, mut frame) = match exchange(&line, previous) {
            Ok(Outbound { id, frame }) => (id, frame.map_err(|_| ())?),
            Err(Error::Rejected { id, code }) => (id, encode_error(id, code).map_err(|_| ())?),
            Err(Error::InvalidFrame | Error::TooLarge) => return Ok(()),
        };
        previous = id;
        frame.push(b'\n');
        output
            .write_all(&frame)
            .and_then(|()| output.flush())
            .map_err(|_| ())?;
    }
}

#[cfg(all(test, not(target_os = "linux")))]
#[test]
fn jsonl_cannot_bind_on_unsupported_platforms() {
    let request = Command::Configure {
        namespace: "fixture".into(),
        options: serde_json::json!({"root":"/fixture"}),
        credential: None,
    };
    for history in [HistoryVersion::V1, HistoryVersion::V2] {
        let call = Request::new_for(history, 2, request.clone()).expect("valid configure");
        assert!(matches!(
            dispatch(&mut Backend::Jsonl {}, &call),
            Err(Code::Unsupported)
        ));
    }
}

fn dispatch(backend: &mut Backend, call: &Request) -> Result<Response, Code> {
    let command = call.command();
    match command {
        Command::Initialize {
            protocol_version,
            history_version,
        } => Ok(Response::Standard(Reply::Initialized {
            role: "session_store".into(),
            protocol_version: *protocol_version,
            history_version: *history_version,
        })),
        Command::Configure {
            namespace,
            options,
            credential,
        } => {
            if credential.is_some() {
                return Err(Code::InvalidParams);
            }
            backend.configure(call.history_version(), namespace, options)?;
            Ok(Response::Standard(Reply::Configured {
                namespace: namespace.clone(),
                durability: backend.durability(),
            }))
        }
        _ => {
            let response = match backend {
                Backend::Memory(Some(memory)) => memory.execute(command),
                #[cfg(target_os = "linux")]
                Backend::Jsonl { store: Some(files) } => files.execute(command),
                Backend::Memory(None) | Backend::Jsonl { .. } => Err(Code::NotConfigured),
            }?;
            // Both protocols share the exact same acquisition and quota domain.
            match (call.protocol(), response) {
                (Protocol::V1(_), Response::Granted(grant)) => {
                    Ok(Response::Standard(Reply::Acquired {
                        summary: grant.summary,
                        header: grant.header,
                        claim: grant.claim,
                    }))
                }
                (_, response) => Ok(response),
            }
        }
    }
}
