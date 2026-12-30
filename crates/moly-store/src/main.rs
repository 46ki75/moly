//! Bundled MSSP v1 Stores. Mode selection is explicit; no fallback.
use moly_protocol::store::{
    Code, Command, Durability, Error, MAX_FRAME_BYTES, Phase, Reply, Request, encode_error,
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
    Memory(memory::Memory),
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

    fn configure(&mut self, namespace: &str, options: &serde_json::Value) -> Result<(), Code> {
        let params = options.as_object().ok_or(Code::InvalidParams)?;
        match self {
            Self::Memory(_) if params.is_empty() => Ok(()),
            Self::Memory(_) => Err(Code::InvalidParams),
            #[cfg(target_os = "linux")]
            Self::Jsonl { store } => {
                let root = options["root"]
                    .as_str()
                    .filter(|s| params.len() == 1 && !s.contains('\0'))
                    .ok_or(Code::InvalidParams)?;
                *store = Some(files::Files::bind(root.as_ref(), namespace)?);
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
    let backend = match (args.next().as_deref().and_then(|s| s.to_str()), args.next()) {
        (Some("--memory"), None) => Backend::Memory(memory::Memory::default()),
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
        _ => {
            eprintln!("Usage: moly-store --memory | --jsonl");
            return ExitCode::FAILURE;
        }
    };
    match serve(backend, io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(()) => ExitCode::FAILURE,
    }
}

fn serve(mut backend: Backend, mut input: impl BufRead, mut output: impl Write) -> Result<(), ()> {
    // The process and channel have the same lifetime: one binding, one
    // namespace, no child processes, background work or inherited sessions.
    let mut phase = Phase::New;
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
        let (id, reply) = match Request::decode_in(&line, phase, previous) {
            Ok(call) => {
                let result = dispatch(&mut backend, call.command());
                if let Ok(reply) = &result {
                    match reply {
                        Reply::Initialized { .. } => phase = Phase::Initialized,
                        Reply::Configured { .. } => phase = Phase::Configured,
                        _ => {}
                    }
                }
                let bytes = match result {
                    Ok(reply) => call.encode_reply(&reply, Some(backend.durability())),
                    Err(code) => encode_error(call.id(), code),
                };
                (call.id(), bytes)
            }
            Err(Error::Rejected { id, code }) => (id, encode_error(id, code)),
            Err(Error::InvalidFrame | Error::TooLarge) => return Ok(()),
        };
        previous = id;
        let mut frame = reply.map_err(|_| ())?;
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
    assert!(matches!(
        dispatch(&mut Backend::Jsonl {}, &request),
        Err(Code::Unsupported)
    ));
}

fn dispatch(backend: &mut Backend, command: &Command) -> Result<Reply, Code> {
    match command {
        Command::Initialize {
            protocol_version,
            history_version,
        } => Ok(Reply::Initialized {
            role: "session_store".into(),
            protocol_version: *protocol_version,
            history_version: *history_version,
        }),
        Command::Configure {
            namespace,
            options,
            credential,
        } => {
            if credential.is_some() {
                return Err(Code::InvalidParams);
            }
            backend.configure(namespace, options)?;
            Ok(Reply::Configured {
                namespace: namespace.clone(),
                durability: backend.durability(),
            })
        }
        _ => match backend {
            Backend::Memory(memory) => memory.execute(command),
            #[cfg(target_os = "linux")]
            Backend::Jsonl { store: Some(files) } => files.execute(command),
            Backend::Jsonl { .. } => Err(Code::NotConfigured),
        },
    }
}
