//! Test-only display policy for fresh plans.
use super::Plan;
use std::io::Write;

#[path = "../../../../conformance/session-store/cli_notice.rs"]
mod tests;

/// Effective, nonsecret display information from the trusted host. Never
/// stringify a Store binding or infer its format from a name.
#[derive(PartialEq, Eq)]
enum Destination {
    Jsonl(String),
    Other(String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Workspace<'a> {
    directory: &'a str,
    group: &'a str,
}

struct Locations<'a> {
    client: Workspace<'a>,
    server: Workspace<'a>,
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("missing session storage or workspace information")]
    Missing,
    #[error("could not display session storage information")]
    Output,
}

/// Keep one per CLI invocation. This remembers disclosure, not consent,
/// authorization to save or proof that a person saw the text.
#[derive(Default)]
struct Notice {
    last: Option<Destination>,
}

impl Notice {
    fn show<'a, T>(
        &mut self,
        plan: &Plan<T>,
        describe: impl FnOnce(&T) -> Option<Destination>,
        locations: impl FnOnce() -> Option<Locations<'a>>,
        out: &mut impl Write,
    ) -> Result<(), Failure> {
        let destination = match plan {
            Plan::Direct | Plan::Volatile => return Ok(()),
            Plan::Bundled(path) => Destination::Jsonl(path.clone()),
            Plan::Configured(binding) => describe(binding).ok_or(Failure::Missing)?,
        };
        let (label, warning) = match &destination {
            Destination::Jsonl(label) => (
                label,
                " Local JSONL stores prompts, source code, tool data and replay metadata in plaintext; these may contain secrets.",
            ),
            Destination::Other(label) => (label, ""),
        };
        let Locations { client, server } = locations().ok_or(Failure::Missing)?;
        if label.trim().is_empty()
            || [client, server]
                .iter()
                .any(|w| w.directory.is_empty() || w.group.is_empty())
        {
            return Err(Failure::Missing);
        }

        let changed = self.last.as_ref() != Some(&destination);
        if !changed && client == server {
            return Ok(());
        }

        // Even partial output can leave the previous notice misleading.
        self.last = None;
        if changed {
            writeln!(
                out,
                "Saving sessions to \"{}\" until explicit deletion.{warning} \
                 The workspace group and exact Agent Server execution directory are retained as sensitive metadata. \
                 Use --no-session to opt out where host policy allows.",
                label.escape_default(),
            )
            .map_err(|_| Failure::Output)?;
        }
        if client != server {
            writeln!(
                out,
                "Workspace mismatch: CLI \"{}\" (group \"{}\"); saving for Agent Server \"{}\" (group \"{}\").",
                client.directory.escape_default(),
                client.group.escape_default(),
                server.directory.escape_default(),
                server.group.escape_default(),
            )
            .map_err(|_| Failure::Output)?;
        }
        out.flush().map_err(|_| Failure::Output)?;
        self.last = Some(destination);
        Ok(())
    }
}
