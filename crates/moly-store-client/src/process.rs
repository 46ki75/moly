//! One child, one stdin writer, one bounded stdout reader. Stderr is untrusted.
use super::{Error, HANDSHAKE, OPERATION};
use moly_protocol::{
    model::ComponentCommand,
    store::{
        Code, Durability, Error as WireError, MAX_FRAME_BYTES, Reply, Request, Response, discovery,
    },
};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    },
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{Instant, timeout},
};

pub(super) type Process = Channel<ChildStdin, ChildStdout>;

enum Supervisor {
    Child(Box<Child>),
    #[cfg(test)]
    InMemory,
}

impl Supervisor {
    fn check(&mut self) -> Result<(), Error> {
        match self {
            Self::Child(child) => match child.try_wait() {
                Ok(None) => Ok(()),
                _ => Err(Error::Unavailable),
            },
            #[cfg(test)]
            Self::InMemory => Ok(()),
        }
    }

    async fn lost(&mut self) {
        match self {
            Self::Child(child) => {
                let _ = child.wait().await;
            }
            #[cfg(test)]
            Self::InMemory => std::future::pending().await,
        }
    }
}

pub(super) struct Channel<W, R> {
    supervisor: Supervisor,
    input: W,
    output: BufReader<R>,
}

#[cfg(test)]
impl<W, R: AsyncRead> Channel<W, R> {
    pub(super) fn scripted(input: W, output: R) -> Self {
        Self {
            supervisor: Supervisor::InMemory,
            input,
            output: BufReader::new(output),
        }
    }
}

impl Process {
    pub(super) fn prepare(command: &ComponentCommand) -> Result<Command, Error> {
        if !command.is_valid() {
            return Err(Error::InvalidConfig);
        }
        // Windows may run .bat and .cmd through cmd.exe even without an
        // explicit shell. Accept only a trusted native executable path.
        #[cfg(windows)]
        if !command.executable.to_ascii_lowercase().ends_with(".exe") {
            return Err(Error::InvalidConfig);
        }
        let mut launch = Command::new(&command.executable);
        launch.args(&command.args).env_clear().envs(&command.env);
        // Let the native builder apply the platform's key equivalence
        // (case-insensitive on Windows). Never silently merge two settings.
        if launch.as_std().get_envs().count() != command.env.len() {
            return Err(Error::InvalidConfig);
        }
        Ok(launch)
    }

    pub(super) fn spawn(command: &ComponentCommand) -> Result<Self, Error> {
        let mut child = Self::prepare(command)?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| Error::Unavailable)?;
        let input = child.stdin.take().ok_or(Error::Unavailable)?;
        let output = BufReader::new(child.stdout.take().ok_or(Error::Unavailable)?);
        Ok(Self {
            supervisor: Supervisor::Child(Box::new(child)),
            input,
            output,
        })
    }

    pub(super) async fn wait_for_loss(&mut self) -> Error {
        tokio::select! {
            _ = self.supervisor.lost() => Error::Unavailable,
            input = self.output.fill_buf() => match input {
                Ok(bytes) if !bytes.is_empty() => Error::Protocol,
                _ => Error::Unavailable,
            }
        }
    }

    pub(super) async fn stop(self) -> Result<(), Error> {
        drop(self.input);
        drop(self.output);
        match self.supervisor {
            Supervisor::Child(mut child) => timeout(HANDSHAKE, child.kill())
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Unavailable),
            #[cfg(test)]
            Supervisor::InMemory => Ok(()),
        }
    }
}

impl<W: AsyncWrite + Unpin, R: AsyncRead + Unpin> Channel<W, R> {
    pub(super) async fn bind(
        &mut self,
        init: &Request,
        configure: &Request,
        setup: Vec<u8>,
        durability: Durability,
    ) -> Result<(), Error> {
        self.exchange(
            init,
            init.encode().map_err(|_| Error::InvalidConfig)?,
            None,
            HANDSHAKE,
        )
        .await
        .map_err(negotiation_error)?;
        let reply = self.exchange(configure, setup, None, OPERATION).await?;
        if !matches!(
            reply,
            Response::Standard(Reply::Configured { durability: actual, .. }) if actual == durability
        ) {
            return Err(Error::Incompatible);
        }

        Ok(())
    }

    pub(super) async fn exchange(
        &mut self,
        request: &Request,
        bytes: Vec<u8>,
        durability: Option<Durability>,
        deadline: Duration,
    ) -> Result<Response, Error> {
        let (dispatched, result) = self
            .frame(bytes, Instant::now() + deadline, |line| {
                request.decode_response(line, durability)
            })
            .await;
        // Pending is not proof of an empty OS pipe. An error carries only
        // the predictable RPC ID, not the operation or claim. Never infer
        // nonpublication or continued ownership from such a frame.
        use moly_protocol::store::Command::{Commit, Create, Release};
        if dispatched
            && matches!(
                request.command(),
                Commit { .. } | Create { .. } | Release { .. }
            )
        {
            match result {
                Err(Error::Rejected(code)) => Err(Error::Unconfirmed(code)),
                Err(_) => Err(Error::Uncertain),
                ok => ok,
            }
        } else {
            result
        }
    }

    pub(super) async fn bind_discovery(
        &mut self,
        offer: &discovery::Request,
        bind: &discovery::Request,
        setup: Vec<u8>,
    ) -> Result<(), Error> {
        self.query(
            offer,
            offer.encode().map_err(|_| Error::InvalidConfig)?,
            Instant::now() + HANDSHAKE,
        )
        .await
        .map_err(negotiation_error)?;
        self.query(bind, setup, Instant::now() + OPERATION).await?;
        Ok(())
    }

    pub(super) async fn query(
        &mut self,
        request: &discovery::Request,
        bytes: Vec<u8>,
        expires: Instant,
    ) -> Result<discovery::Reply, Error> {
        let (_, result) = self
            .frame(bytes, expires, |line| request.decode_reply(line))
            .await;
        result
    }

    // Both profiles use the same framing, deadline and direct-child fencing.
    // Only the writer profile needs to know whether dispatch may have begun.
    async fn frame<T>(
        &mut self,
        mut bytes: Vec<u8>,
        expires: Instant,
        decode: impl FnOnce(&[u8]) -> Result<T, WireError>,
    ) -> (bool, Result<T, Error>) {
        // Pipe EOF need not follow child exit (e.g., inherited handles).
        // Check the direct child at both boundaries and monitor it throughout.
        if let Err(error) = self.supervisor.check() {
            return (false, Err(error));
        }
        let mut dispatched = false;
        let exchange = async {
            // Check already-readable bytes, not just BufReader's cache.
            // No reply is valid before the complete request has been sent.
            bytes.push(b'\n');
            tokio::select! {
                biased;
                input=self.output.fill_buf()=>return Err(match input {
                    Ok(bytes) if !bytes.is_empty()=>Error::Protocol,
                    _=>Error::Unavailable,
                }),
                sent=async {
                    dispatched=true;
                    self.input.write_all(&bytes).await
                }=>sent.map_err(|_|Error::Unavailable)?,
            }
            self.input.flush().await.map_err(|_| Error::Unavailable)?;
            drop(bytes);
            let line = read_frame(&mut self.output).await?;
            if tokio::time::Instant::now() >= expires {
                return Err(Error::Timeout);
            }
            if !self.output.buffer().is_empty() {
                return Err(Error::Protocol);
            }
            decode(&line).map_err(|error| match error {
                WireError::Rejected {
                    code: Code::Uncertain,
                    ..
                } => Error::Uncertain,
                WireError::Rejected { code, .. } => Error::Rejected(code),
                _ => Error::Protocol,
            })
        };
        let result = tokio::select! {
            biased;
            // timeout() polls the inner future first. A queued receipt must
            // not win if both it and the deadline are ready on the same poll.
            _ = tokio::time::sleep_until(expires)=>Err(Error::Timeout),
            _ = self.supervisor.lost()=>Err(Error::Unavailable),
            result=exchange=>result,
        };
        (dispatched, self.supervisor.check().and(result))
    }
}

fn negotiation_error(error: Error) -> Error {
    match error {
        Error::Protocol | Error::Rejected(Code::IncompatibleVersion | Code::UnknownMethod) => {
            Error::Incompatible
        }
        other => other,
    }
}

async fn read_frame(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    let n = reader
        .take(MAX_FRAME_BYTES as u64 + 1)
        .read_until(b'\n', &mut bytes)
        .await
        .map_err(|_| Error::Unavailable)?;
    if n == 0 {
        return Err(Error::Unavailable);
    }
    if bytes.pop() != Some(b'\n') {
        return Err(Error::Protocol);
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "../../../conformance/session-store/interpreter.rs"]
mod interpreter;

#[cfg(test)]
mod tests {
    use super::*;
    use moly_protocol::store::{Command as Call, HistoryVersion, Protocol, encode_error};
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn discovery_never_discloses_binding_before_read_only_acknowledgment()
    -> Result<(), Box<dyn std::error::Error>> {
        use discovery::{Command, Request};
        let history = HistoryVersion::V2;
        let offer = Request::new_for(
            history,
            1,
            Command::Negotiate {
                discovery_version: 1,
                history_version: 2,
            },
        )?;
        let bind = Request::new_for(
            history,
            2,
            Command::Bind {
                namespace: "fixture".into(),
                options: json!({"synthetic":true}),
            },
        )?;
        let mut expected = offer.encode()?;
        expected.push(b'\n');
        let valid = json!({"version":1, "id":1, "type":"response",
            "result":{"role":"session_store","discovery_version":1,"history_version":2,"read_only":true}});
        let mut replies = vec![format!("{valid}\n{{")];
        for (key, value) in [
            ("role", json!("agent_server")),
            ("discovery_version", json!(2)),
            ("history_version", json!(1)),
            ("read_only", json!(false)),
        ] {
            let mut wrong = valid.clone();
            wrong["result"][key] = value;
            replies.push(format!("{wrong}\n"));
        }
        for raw in replies {
            let (receiver, mut sender) = tokio::io::simplex(4096);
            let mut channel = Channel::scripted(Vec::new(), receiver);
            let (result, sent) = tokio::join!(
                biased;
                channel.bind_discovery(&offer, &bind, bind.encode()?),
                sender.write_all(raw.as_bytes())
            );
            sent?;
            assert_eq!(result, Err(Error::Incompatible));
            assert!(
                channel.input == expected,
                "binding leaked before discovery negotiation"
            );
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn recording_writer_receives_only_initialize_on_handshake_failure()
    -> Result<(), WireError> {
        for history in [HistoryVersion::V1, HistoryVersion::V2] {
            check_failed_handshakes(Protocol::V1(history)).await?;
            check_failed_handshakes(Protocol::V2(history)).await?;
        }
        Ok(())
    }

    async fn check_failed_handshakes(protocol: Protocol) -> Result<(), WireError> {
        let history = protocol.history().number();
        let init = protocol.request(
            1,
            Call::Initialize {
                protocol_version: protocol.number(),
                history_version: history,
            },
        )?;
        let configure = protocol.request(
            2,
            Call::Configure {
                namespace: "fixture".into(),
                credential: Some("fixture-only".into()),
                options: json!({}),
            },
        )?;
        let mut expected = init.encode()?;
        expected.push(b'\n');
        let valid = json!({"type":"response","id":1,"version":1,
            "result":{"role":"session_store","protocol_version":protocol.number(),"history_version":history}});
        let mut refusal = encode_error(1, Code::IncompatibleVersion)?;
        refusal.push(b'\n');
        let mut cases = vec![
            format!("{valid}\n{{").into_bytes(),
            format!("{valid}\n{{}}\n").into_bytes(),
            refusal,
        ];
        let other = |version: u16| if version == 1 { 2 } else { 1 };
        for (field, value) in [
            ("role", json!("server")),
            ("protocol_version", json!(other(protocol.number()))),
            ("history_version", json!(other(history))),
        ] {
            let mut bad = valid.clone();
            bad["result"][field] = value;
            cases.push(format!("{bad}\n").into_bytes());
        }
        for raw in cases {
            let (receiver, mut sender) = tokio::io::simplex(4096);
            let mut channel = Channel::scripted(Vec::new(), receiver);
            // Emit the reply only after binding has polled its write.
            let (result, sent) = tokio::join!(
                biased;
                channel.bind(&init,&configure,configure.encode()?,Durability::Volatile),
                sender.write_all(&raw)
            );
            assert!(sent.is_ok());
            assert_eq!(result, Err(Error::Incompatible));
            assert!(
                channel.input == expected,
                "configuration disclosed before negotiation"
            );
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn receipt_validation_cannot_rely_on_eof_or_expiry()
    -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{
            SessionId,
            store::{Claim, OperationId, Revision},
        };
        let session_id = SessionId::new();
        let operation_id = OperationId(SessionId::new().0);
        let call = Request::new(
            3,
            Call::Commit {
                session_id,
                operation_id,
                claim: Claim(SessionId::new().0),
                base_revision: Revision(0),
                revision: Revision(1),
                head: None,
                entries: vec![],
            },
        )?;
        let valid = json!({"version":1,"type":"response","id":3,
            "result":{"session_id":session_id,"operation_id":operation_id,
                "revision":"1","durable_through":"1"}});
        let mut replies = vec![
            b"{".to_vec(),
            vec![b' '; MAX_FRAME_BYTES + 1],
            moly_protocol::store::encode_error(3, Code::AlreadyInitialized)?,
            moly_protocol::store::encode_error(3, Code::Uncertain)?,
        ];
        for (field, value) in [
            ("/id", json!(4)),
            ("/result/operation_id", json!(session_id)),
            ("/result/session_id", json!(operation_id)),
            ("/result/revision", json!("2")),
            ("/result/durable_through", json!(null)),
            ("/result/durable_through", json!("0")),
        ] {
            let mut bad = valid.clone();
            *bad.pointer_mut(field).ok_or("receipt field")? = value;
            replies.push(serde_json::to_vec(&bad)?);
        }
        for mut raw in replies {
            raw.push(b'\n');
            let (reader, mut writer) = tokio::io::simplex(raw.len());
            let mut channel = Channel {
                input: Vec::new(),
                output: BufReader::new(reader),
                supervisor: Supervisor::InMemory,
            };
            let mut pending = Box::pin(channel.exchange(
                &call,
                call.encode()?,
                Some(Durability::ProcessCrash),
                OPERATION,
            ));
            tokio::select! {
                biased;
                _=&mut pending=>return Err("premature reply".into()),
                _=std::future::ready(())=>(),
            }
            writer.write_all(&raw).await?;
            let result = timeout(OPERATION / 2, pending).await?;
            assert!(matches!(result, Err(Error::Uncertain)));
            assert!(channel.input.ends_with(b"\n"));
            drop(writer);
        }
        Ok(())
    }

    #[tokio::test]
    async fn split_at_prior_lf_cannot_hide_an_unsolicited_refusal()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut first=json!({"version":1,"type":"response","id":2,"result":{"namespace":"fixture","durability":"volatile"}}).to_string().into_bytes();
        first.push(b'\n');
        let boundary = first.len();
        first.extend(moly_protocol::store::encode_error(3, Code::InvalidParams)?);
        first.push(b'\n');
        let mut channel = Channel {
            input: Vec::new(),
            supervisor: Supervisor::InMemory,
            output: BufReader::with_capacity(boundary, first.as_slice()),
        };
        read_frame(&mut channel.output).await?;
        assert!(channel.output.buffer().is_empty());
        let call = Request::new(
            3,
            Call::List {
                after: None,
                limit: 1,
            },
        )?;
        assert!(matches!(
            channel
                .exchange(&call, call.encode()?, Some(Durability::Volatile), OPERATION)
                .await,
            Err(Error::Protocol)
        ));
        assert!(channel.input.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn pending_read_does_not_prove_that_the_pipe_was_empty() -> Result<(), WireError> {
        // Model an OS pipe with a queued frame, but delayed read readiness.
        struct Delayed<'a>(bool, &'a [u8]);
        impl AsyncRead for Delayed<'_> {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if std::mem::take(&mut self.0) {
                    cx.waker().wake_by_ref();
                    return std::task::Poll::Pending;
                }
                std::pin::Pin::new(&mut self.1).poll_read(cx, buf)
            }
        }
        use moly_protocol::{
            SessionId,
            store::{Claim, OperationId, Revision},
        };
        let call = Request::new(
            3,
            Call::Commit {
                session_id: SessionId::new(),
                operation_id: OperationId(SessionId::new().0),
                claim: Claim(SessionId::new().0),
                base_revision: Revision(0),
                revision: Revision(1),
                head: None,
                entries: vec![],
            },
        )?;
        let release = Request::new(
            3,
            Call::Release {
                session_id: SessionId::new(),
                claim: Claim(SessionId::new().0),
            },
        )?;
        for call in [call, release] {
            let mut refusal = moly_protocol::store::encode_error(3, Code::InvalidParams)?;
            refusal.push(b'\n');
            let mut channel = Channel {
                input: Vec::new(),
                supervisor: Supervisor::InMemory,
                output: BufReader::new(Delayed(true, &refusal)),
            };
            let result = channel
                .exchange(
                    &call,
                    call.encode()?,
                    Some(Durability::ProcessCrash),
                    OPERATION,
                )
                .await;
            assert!(!channel.input.is_empty());
            assert!(
                matches!(result, Err(Error::Unconfirmed(Code::InvalidParams))),
                "accepted delayed refusal"
            );
        }
        Ok(())
    }

    async fn python(script: &str) -> std::io::Result<Child> {
        interpreter::isolated(interpreter::executable().await?)?
            .args(["-I", "-S", "-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
    }

    #[tokio::test]
    async fn idle_signals_independently_retire_the_channel()
    -> Result<(), Box<dyn std::error::Error>> {
        // Control child exit independently of stdout. Both processes stay
        // blocked on their own stdin until retirement unless scripted to exit.
        let hold = "import sys; sys.stdin.buffer.read()";
        let extra = "import sys; print('extra',flush=True); sys.stdin.buffer.read()";
        for (child_script, writer_script, expected) in [
            ("pass", hold, Error::Unavailable),
            (hold, "pass", Error::Unavailable),
            (hold, extra, Error::Protocol),
        ] {
            let mut child = python(child_script).await?;
            let mut writer = python(writer_script).await?;
            let channel = Channel {
                input: child.stdin.take().ok_or("stdin")?,
                output: BufReader::new(writer.stdout.take().ok_or("stdout")?),
                supervisor: Supervisor::Child(Box::new(child)),
            };
            let mut client = crate::StoreClient {
                process: Some(channel),
                last_id: 2,
                protocol: Protocol::V1(HistoryVersion::V1),
                durability: Durability::Volatile,
            };
            let result = timeout(HANDSHAKE, client.wait_for_loss()).await;
            // Close the helper's stdin and reap it even on timeout.
            assert!(timeout(HANDSHAKE, writer.wait()).await??.success());
            assert_eq!(result?, expected);
            assert!(client.is_closed());
            assert_eq!(client.wait_for_loss().await, Error::Closed);
        }
        Ok(())
    }

    #[test]
    fn replacement_progress_with_capacity_for_retired_pipe_work()
    -> Result<(), Box<dyn std::error::Error>> {
        // Account for both channels, even though only one is usable. In
        // particular, Tokio's Windows pipe reads use the blocking pool.
        let check = async {
            let mut holder = python("import sys; sys.stdin.buffer.read()").await?;
            let mut child = python("import sys; sys.stdin.buffer.read(1)").await?;
            let mut old = Channel {
                input: child.stdin.take().ok_or("stdin")?,
                output: BufReader::new(holder.stdout.take().ok_or("stdout")?),
                supervisor: Supervisor::Child(Box::new(child)),
            };
            // Start the read while the direct child is definitely alive.
            tokio::select! {
                biased;
                _=old.wait_for_loss()=>return Err("unexpected idle loss".into()),
                _=std::future::ready(())=>(),
            }
            old.input.write_all(b"!").await?;
            old.input.flush().await?;
            assert_eq!(
                timeout(HANDSHAKE, old.wait_for_loss()).await?,
                Error::Unavailable
            );
            drop(old);
            let mut peer = python(
                r#"
import sys
sys.stdout.reconfigure(newline="\r\n")  # Exercise Windows text mode everywhere.
sys.stdin.buffer.readline()
sys.stdout.buffer.write(b'{"version":1,"type":"response","id":3,"result":{"sessions":[],"next_after":null}}\n')
sys.stdout.buffer.flush()
sys.stdin.buffer.read()
"#,
            ).await?;
            let mut next = Channel {
                input: peer.stdin.take().ok_or("stdin")?,
                output: BufReader::new(peer.stdout.take().ok_or("stdout")?),
                supervisor: Supervisor::Child(Box::new(peer)),
            };
            let call = Request::new(
                3,
                Call::List {
                    after: None,
                    limit: 1,
                },
            )?;
            let result = next
                .exchange(&call, call.encode()?, Some(Durability::Volatile), HANDSHAKE)
                .await;
            assert!(holder.try_wait()?.is_none());
            assert!(timeout(HANDSHAKE, holder.wait()).await??.success());
            assert!(matches!(
                result,
                Ok(Response::Standard(Reply::Listed { .. }))
            ));
            next.stop().await?;
            Ok(())
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(4)
            .build()?
            .block_on(check)
    }

    #[tokio::test]
    async fn inherited_pipes_cannot_replace_a_supervised_child()
    -> Result<(), Box<dyn std::error::Error>> {
        // Keep a second real process on the pipes, like a descendant. Owning
        // it separately lets this test reap both processes on every platform.
        let mut helper = python(
            r#"
import json, sys
for line in sys.stdin.buffer:
    req=json.loads(line)
    result=dict(sessions=[],next_after=None)
    reply=dict(version=1,id=req['id'],type="response",result=result)
    sys.stdout.buffer.write(json.dumps(reply).encode() + b"\n")
    sys.stdout.buffer.flush()
    sys.exit(1)  # No request should reach the unsupervised process.
"#,
        )
        .await?;
        let mut child = python("pass").await?;
        assert!(timeout(HANDSHAKE, child.wait()).await??.success());
        let channel = Channel {
            supervisor: Supervisor::Child(Box::new(child)),
            input: helper.stdin.take().ok_or("stdin")?,
            output: BufReader::new(helper.stdout.take().ok_or("stdout")?),
        };
        let mut client = crate::StoreClient {
            process: Some(channel),
            last_id: 2,
            protocol: Protocol::V1(HistoryVersion::V1),
            durability: Durability::Volatile,
        };
        let list = Call::List {
            after: None,
            limit: 1,
        };
        let outcome = client.request(list.clone()).await;
        let fenced = client.request(list).await;
        drop(client);
        assert!(timeout(HANDSHAKE, helper.wait()).await??.success());
        assert!(
            matches!(outcome, Err(Error::Unavailable)),
            "accepted reply through inherited pipes"
        );
        assert!(matches!(fenced, Err(Error::Closed)));
        Ok(())
    }

    #[tokio::test]
    async fn readable_surplus_before_first_write_is_a_local_protocol_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{SessionId, store::OperationId};
        let mut peer =
            python("import sys; print('extra',flush=True); sys.stdin.buffer.read()").await?;
        let mut child = Channel {
            input: peer.stdin.take().ok_or("stdin")?,
            output: BufReader::new(peer.stdout.take().ok_or("stdout")?),
            supervisor: Supervisor::Child(Box::new(peer)),
        };
        // Preload unrelated output, so no byte of the create can be sent.
        assert!(
            !timeout(HANDSHAKE, child.output.fill_buf())
                .await??
                .is_empty()
        );
        let mut client = crate::StoreClient {
            process: Some(child),
            last_id: 2,
            protocol: Protocol::V1(HistoryVersion::V1),
            durability: Durability::ProcessCrash,
        };
        let session_id = SessionId::new();
        let create=Call::Create{session_id,operation_id:OperationId(SessionId::new().0),
            header:json!({"type":"session","format_version":1,"session_id":session_id,"created_at_ms":0,"scope":"full_tree"}).to_string()};
        assert!(matches!(
            client.request(create.clone()).await,
            Err(Error::Protocol)
        ));
        assert!(matches!(client.request(create).await, Err(Error::Closed)));
        Ok(())
    }

    #[tokio::test]
    async fn supervised_exit_interrupts_a_write_even_with_both_pipes_open()
    -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{SessionId, store::OperationId};
        let session_id = SessionId::new();
        let call=Request::new(3,Call::Create{session_id,operation_id:OperationId(SessionId::new().0),
            header:json!({"type":"session","format_version":1,"session_id":session_id,"created_at_ms":0,"scope":"full_tree"}).to_string()})?;
        let mut child = python("import sys; sys.stdin.buffer.read(1)").await?;
        let mut release = child.stdin.take().ok_or("stdin")?;
        let (pipe, peer) = tokio::io::duplex(4096);
        let (output, input) = tokio::io::split(pipe);
        let mut channel = Channel {
            input,
            output: BufReader::new(output),
            supervisor: Supervisor::Child(Box::new(child)),
        };
        let mut peer = BufReader::new(peer);
        let bytes = call.encode()?;
        let (result, released) = timeout(HANDSHAKE, async {
            tokio::join!(
                channel.exchange(&call, bytes, Some(Durability::Volatile), OPERATION),
                async {
                    let mut line = vec![];
                    peer.read_until(b'\n', &mut line).await?;
                    assert!(line.ends_with(b"\n"));
                    release.write_all(b"!").await
                }
            )
        })
        .await?;
        released?;
        assert!(matches!(result, Err(Error::Uncertain)));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn expired_deadline_beats_an_already_readable_receipt()
    -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{
            SessionId,
            store::{OperationId, Revision},
        };
        let session_id = SessionId::new();
        let operation_id = OperationId(SessionId::new().0);
        let call=Request::new(3,Call::Create{session_id,operation_id,
            header:json!({"type":"session","format_version":1,"session_id":session_id,"created_at_ms":0,"scope":"full_tree"}).to_string()})?;
        let (output, mut peer) = tokio::io::simplex(4096);
        let mut channel = Channel {
            input: Vec::new(),
            output: BufReader::new(output),
            supervisor: Supervisor::InMemory,
        };
        let mut pending = Box::pin(channel.exchange(
            &call,
            call.encode()?,
            Some(Durability::Volatile),
            OPERATION,
        ));
        tokio::select! {
            biased;
            _=&mut pending=>return Err("premature receipt".into()),
            _=std::future::ready(())=>(),
        }
        tokio::time::advance(OPERATION + Duration::from_secs(1)).await;
        let mut late = call.encode_reply(
            &Reply::Receipt {
                session_id,
                operation_id,
                revision: Revision(0),
                durable_through: None,
            },
            Some(Durability::Volatile),
        )?;
        late.push(b'\n');
        peer.write_all(&late).await?;
        assert!(
            matches!(pending.await, Err(Error::Uncertain)),
            "accepted a late receipt"
        );
        assert!(channel.input.ends_with(b"\n"));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_includes_a_blocked_partial_write() -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{
            SessionId,
            store::{Claim, OperationId, Revision},
        };
        let call = Request::new(
            3,
            Call::Commit {
                session_id: SessionId::new(),
                operation_id: OperationId(SessionId::new().0),
                claim: Claim(SessionId::new().0),
                base_revision: Revision(0),
                revision: Revision(1),
                head: None,
                entries: vec![],
            },
        )?;
        let bytes = call.encode()?;
        let prefix = &bytes[..7];
        // Nothing drains the seven-byte buffer until the exchange returns.
        let (pipe, mut peer) = tokio::io::duplex(prefix.len());
        let (output, input) = tokio::io::split(pipe);
        let mut channel = Channel {
            supervisor: Supervisor::InMemory,
            input,
            output: BufReader::new(output),
        };
        let result = timeout(
            OPERATION * 2,
            channel.exchange(&call, bytes.clone(), Some(Durability::Volatile), OPERATION),
        )
        .await?;
        assert!(matches!(result, Err(Error::Uncertain)));
        drop(channel);
        let mut sent = vec![];
        peer.read_to_end(&mut sent).await?;
        assert!(sent == prefix);
        Ok(())
    }

    #[tokio::test]
    async fn framing_bounds_unterminated_input_and_handles_split_and_coalesced_replies()
    -> Result<(), Error> {
        let mut input = vec![b'x'; MAX_FRAME_BYTES];
        input.extend_from_slice(b"\nnext\npartial");
        let mut reader = BufReader::with_capacity(127, input.as_slice());
        assert_eq!(read_frame(&mut reader).await?.len(), MAX_FRAME_BYTES);
        assert!(read_frame(&mut reader).await? == b"next");
        assert!(matches!(
            read_frame(&mut reader).await,
            Err(Error::Protocol)
        ));
        let oversized = vec![b'x'; MAX_FRAME_BYTES + 2];
        let mut raw = oversized.as_slice();
        assert!(matches!(read_frame(&mut raw).await, Err(Error::Protocol)));
        assert_eq!(raw.len(), 1);
        Ok(())
    }
}
