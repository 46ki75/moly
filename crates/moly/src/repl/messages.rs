//! Explicit Agent Server commands and ownership of their live deliveries.
use crate::{
    Error,
    backend::{check_provider, rpc},
};
use moly_client::{
    Client,
    protocol::{
        MessageId, MessageMode, MessageReceipt, MessageSend, MessageState, RunId, SessionId,
    },
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command<'a> {
    Steer(&'a str),
    FollowUp(&'a str),
    Pending,
    Discard(MessageId),
    Invalid,
}

pub(super) fn parse(line: &str) -> Option<Command<'_>> {
    let (name, arg) = line
        .split_once(char::is_whitespace)
        .map_or((line, ""), |(name, arg)| (name, arg.trim_start()));
    Some(match name {
        "/steer" if !arg.is_empty() => Command::Steer(arg),
        "/followup" if !arg.is_empty() => Command::FollowUp(arg),
        "/pending" if arg.is_empty() => Command::Pending,
        "/discard" => arg
            .parse()
            .map_or(Command::Invalid, |id| Command::Discard(MessageId(id))),
        "/steer" | "/followup" | "/pending" => Command::Invalid,
        _ => return None,
    })
}

impl Command<'_> {
    // An edit-mode follow-up can authorize a new run. Perform the usual
    // Provider executable check *before* entering the send/acknowledgment phase.
    pub(super) async fn preflight(
        &self,
        client: &Client,
        edit_path: Option<&str>,
    ) -> Result<bool, Error> {
        // Don't turn oversized text into a transport failure during a run.
        if matches!(self, Self::Steer(text) | Self::FollowUp(text) if text.len() > 64 * 1024) {
            eprintln!("Message command rejected: invalid_params (maximum 65536 bytes)");
            return Ok(false);
        }
        if let (Self::FollowUp(_), Some(path)) = (self, edit_path) {
            return outcome(
                async {
                    let snapshot = rpc(client.config()).await?;
                    check_provider(path, &snapshot).await
                }
                .await,
            );
        }
        Ok(true)
    }
}

// A correlated rejection is local to this command. Never return to the
// idle prompt while our run is still live. Malformed replies are fatal.
fn outcome(result: Result<(), Error>) -> Result<bool, Error> {
    match result {
        Ok(()) => Ok(true),
        Err(Error::Client(moly_client::Error::Remote(error))) => {
            eprintln!("Message command rejected: {}", error.code);
            Ok(false)
        }
        Err(Error::Client(_)) => Err(Error::Disconnected),
        Err(error) => Err(error),
    }
}

pub(super) struct Runs {
    session: SessionId,
    pub(super) active: Option<RunId>,
    // Only IDs returned to this CLI, never text or entries from /pending.
    // A targeted message can report progress but cannot start a new run.
    pending: Vec<(MessageId, Option<RunId>)>,
}

impl Runs {
    pub(super) fn new(session: SessionId) -> Self {
        Self {
            session,
            active: None,
            pending: Vec::new(),
        }
    }

    pub(super) fn outstanding(&self) -> bool {
        self.active.is_some() || !self.pending.is_empty()
    }

    pub(super) async fn command(
        &mut self,
        client: &Client,
        command: Command<'_>,
    ) -> Result<(), Error> {
        outcome(self.execute(client, command).await).map(|_| ())
    }

    async fn execute(&mut self, client: &Client, command: Command<'_>) -> Result<(), Error> {
        let session_id = self.session;
        let (mode, message, expected_run_id) = match command {
            Command::Invalid => {
                eprintln!("Use /steer TEXT, /followup TEXT, /pending or /discard ID.");
                return Ok(());
            }
            Command::Pending => {
                let list = rpc(client.list_pending(session_id)).await?;
                eprintln!("Pending messages: {}", list.pending.len());
                for item in list.pending {
                    let mode = match item.mode {
                        MessageMode::Steer => "steer",
                        MessageMode::FollowUp => "followup",
                    };
                    let state = if item.held { "held" } else { "queued" };
                    eprintln!("{} {mode} {state}", item.message_id);
                }
                return Ok(());
            }
            Command::Discard(id) => {
                rpc(client.cancel_message(session_id, id)).await?;
                // Only success proves it cannot have won the race to delivery.
                self.pending.retain(|(ours, _)| *ours != id);
                eprintln!("Discarded message {id}.");
                return Ok(());
            }
            Command::Steer(text) => {
                let Some(run) = self.active else {
                    eprintln!("/steer requires an active run from this CLI.");
                    return Ok(());
                };
                (MessageMode::Steer, text, Some(run))
            }
            Command::FollowUp(text) => (MessageMode::FollowUp, text, None),
        };
        // Leave the FIFO untouched during the RPC: even a delivery that beats
        // the reply will be correlated by ID before we read its run events.
        let receipt = rpc(client.send_message(MessageSend {
            session_id,
            message: message.into(),
            mode,
            expected_run_id,
        }))
        .await?;
        let idle = !self.outstanding();
        let id = receipt.message_id;
        self.pending.push((id, expected_run_id));
        if matches!(receipt.state, MessageState::Queued) {
            eprintln!("Queued message {id}.");
        } else if idle {
            self.receipt(receipt)?;
        }
        // Otherwise use the live receipt in FIFO order: the previous run's
        // terminal event may still be in the stream ahead of this delivery.
        Ok(())
    }

    pub(super) fn receipt(&mut self, receipt: MessageReceipt) -> Result<(), Error> {
        if receipt.session_id != self.session || matches!(receipt.state, MessageState::Queued) {
            return Ok(());
        }
        let id = receipt.message_id;
        let Some(index) = self.pending.iter().position(|(ours, _)| *ours == id) else {
            return Ok(());
        };
        let (_, target) = self.pending.swap_remove(index);
        match receipt.state {
            MessageState::Delivered { run_id } => {
                if target.is_none() {
                    if self.active.is_some() {
                        return Err(Error::Disconnected);
                    }
                    self.active = Some(run_id);
                } else if target != Some(run_id) {
                    return Err(Error::Disconnected);
                }
                eprintln!("Delivered message {id} to run {run_id}.");
            }
            MessageState::TargetEnded { run_id } => {
                if target != Some(run_id) {
                    return Err(Error::Disconnected);
                }
                eprintln!("Message {id} held: target run ended. Use /discard ID to remove it.")
            }
            MessageState::Held => {
                eprintln!("Message {id} held. Use /discard ID and resend explicitly.")
            }
            MessageState::Canceled => eprintln!("Message {id} canceled."),
            MessageState::Queued => unreachable!(),
        }
        Ok(())
    }
}
