//! One child, one stdin writer, one bounded stdout reader. Stderr is untrusted.
use super::{Error, HANDSHAKE, OPERATION};
use moly_protocol::{
    model::ComponentCommand,
    store::{Code, Durability, Error as WireError, MAX_FRAME_BYTES, Reply, Request},
};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    },
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};

pub(super) struct Process {
    child: Child,
    pub(super) channel: Channel<ChildStdin, ChildStdout>,
}

pub(super) struct Channel<W, R> {
    input: W,
    output: BufReader<R>,
}

impl Process {
    pub(super) fn spawn(command: &ComponentCommand) -> Result<Self, Error> {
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
        let mut child = launch
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| Error::Unavailable)?;
        let input = child.stdin.take().ok_or(Error::Unavailable)?;
        let output = BufReader::new(child.stdout.take().ok_or(Error::Unavailable)?);
        Ok(Self {
            child,
            channel: Channel { input, output },
        })
    }

    pub(super) async fn wait_for_loss(&mut self) -> Error {
        tokio::select! {
            _ = self.child.wait() => Error::Unavailable,
            input = self.channel.output.fill_buf() => match input {
                Ok(bytes) if !bytes.is_empty() => Error::Protocol,
                _ => Error::Unavailable,
            }
        }
    }

    pub(super) async fn stop(mut self) -> Result<(), Error> {
        drop(self.channel);
        timeout(super::HANDSHAKE, self.child.kill())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Unavailable)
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
        .map_err(|error| match error {
            Error::Protocol | Error::Rejected(Code::IncompatibleVersion | Code::UnknownMethod) => {
                Error::Incompatible
            }
            other => other,
        })?;
        let reply = self.exchange(configure, setup, None, OPERATION).await?;
        if !matches!(reply, Reply::Configured{durability:actual,..} if actual==durability) {
            return Err(Error::Incompatible);
        }

        Ok(())
    }

    pub(super) async fn exchange(
        &mut self,
        request: &Request,
        mut bytes: Vec<u8>,
        durability: Option<Durability>,
        deadline: Duration,
    ) -> Result<Reply, Error> {
        let mut dispatched = false;
        let result = timeout(deadline, async {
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
            if !self.output.buffer().is_empty() {
                return Err(Error::Protocol);
            }
            request
                .decode_reply(&line, durability)
                .map_err(|error| match error {
                    WireError::Rejected {
                        code: Code::Uncertain,
                        ..
                    } => Error::Uncertain,
                    WireError::Rejected { code, .. } => Error::Rejected(code),
                    _ => Error::Protocol,
                })
        })
        .await
        .unwrap_or(Err(Error::Timeout));
        // Pending is not proof of an empty OS pipe. An error carries only
        // the predictable RPC ID, never the operation ID of a successful
        // receipt. Don't infer nonpublication from such a frame.
        use moly_protocol::store::Command::{Commit, Create};
        if dispatched && matches!(request.command(), Commit { .. } | Create { .. }) {
            match result {
                Err(Error::Rejected(code)) => Err(Error::Unconfirmed(code)),
                Err(_) => Err(Error::Uncertain),
                ok => ok,
            }
        } else {
            result
        }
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
mod tests {
    use super::*;
    use moly_protocol::store::Command as Call;
    use serde_json::json;

    #[tokio::test]
    async fn recording_writer_receives_only_initialize_on_handshake_failure()
    -> Result<(), WireError> {
        let init = Request::new(
            1,
            Call::Initialize {
                protocol_version: 1,
                history_version: 1,
            },
        )?;
        let configure = Request::new(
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
            "result":{"role":"session_store","protocol_version":1,"history_version":1}});
        let mut cases = vec![format!("{valid}\n{{"), format!("{valid}\n{{}}\n")];
        for field in ["role", "protocol_version", "history_version"] {
            let mut bad = valid.clone();
            bad["result"][field] = if field == "role" {
                json!("server")
            } else {
                json!(2)
            };
            cases.push(format!("{bad}\n"));
        }
        for raw in cases {
            let (receiver, mut sender) = tokio::io::simplex(4096);
            let mut channel = Channel {
                input: Vec::new(),
                output: BufReader::new(receiver),
            };
            // Emit the reply only after binding has polled its write.
            let (result, sent) = tokio::join!(
                biased;
                channel.bind(&init,&configure,configure.encode()?,Durability::Volatile),
                sender.write_all(raw.as_bytes())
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
        let mut refusal = moly_protocol::store::encode_error(3, Code::InvalidParams)?;
        refusal.push(b'\n');
        let mut channel = Channel {
            input: Vec::new(),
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
        Ok(())
    }

    #[tokio::test]
    async fn readable_surplus_before_first_write_is_a_local_protocol_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        use moly_protocol::{SessionId, store::OperationId};
        let command = ComponentCommand {
            executable: std::env::current_exe()?
                .into_os_string()
                .into_string()
                .map_err(|_| "test path")?,
            args: vec!["--list".into()],
            env: [
                #[cfg(windows)]
                ("SystemRoot".into(), std::env::var("SystemRoot")?),
            ]
            .into(),
        };
        let mut child = Process::spawn(&command)?;
        // Preload unrelated output, so no byte of the create can be sent.
        assert!(
            !timeout(HANDSHAKE, child.channel.output.fill_buf())
                .await??
                .is_empty()
        );
        let mut client = crate::StoreClient {
            process: Some(child),
            last_id: 2,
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
