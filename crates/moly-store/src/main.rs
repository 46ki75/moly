//! Bundled volatile reference implementation of MSSP v1.
use moly_protocol::store::{
    Code, Command, Durability, Error, MAX_FRAME_BYTES, Phase, Reply, Request, encode_error,
};
use std::{
    env,
    io::{self, BufRead, Read, Write},
    process::ExitCode,
};

mod memory;
use memory::Memory;

fn main() -> ExitCode {
    if !env::args_os().skip(1).eq(["--memory"]) {
        eprintln!("Usage: moly-store --memory");
        return ExitCode::FAILURE;
    }
    match serve(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(()) => ExitCode::FAILURE,
    }
}

fn serve(mut input: impl BufRead, mut output: impl Write) -> Result<(), ()> {
    // The process and channel have the same lifetime: one binding, one
    // namespace, no child processes, background work or inherited sessions.
    let mut memory = Memory::default();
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
                let result = dispatch(&mut memory, call.command());
                if let Ok(reply) = &result {
                    match reply {
                        Reply::Initialized { .. } => phase = Phase::Initialized,
                        Reply::Configured { .. } => phase = Phase::Configured,
                        _ => {}
                    }
                }
                let bytes = match result {
                    Ok(reply) => call.encode_reply(&reply, Some(Durability::Volatile)),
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

fn dispatch(memory: &mut Memory, command: &Command) -> Result<Reply, Code> {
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
            if credential.is_some() || !options.as_object().is_some_and(|m| m.is_empty()) {
                return Err(Code::InvalidParams);
            }
            Ok(Reply::Configured {
                namespace: namespace.clone(),
                durability: Durability::Volatile,
            })
        }
        _ => memory.execute(command),
    }
}
