//! The Store design experiment must project to real, independently valid v1 snapshots.
use super::*;
use std::process::Command;

fn experiment(mode: &str) -> Result<Vec<u8>, Error> {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store/journal.py");
    let mut child = Command::new(if cfg!(windows) { "python" } else { "python3" });
    // Keep the test host's interpreter search path. Otherwise execvp can
    // silently substitute a system Python for the configured environment.
    child.env_clear().env(
        "PATH",
        std::env::var_os("PATH").ok_or("Python 3 required on PATH")?,
    );
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        child.env("SystemRoot", root);
    }
    let output = child.arg("-I").arg(script).arg(mode).output()?;
    assert!(output.status.success(), "journal experiment failed: {mode}");
    Ok(output.stdout)
}

#[test]
fn committed_prefixes_restore_branches_and_explicit_head_changes() -> Result<(), Error> {
    let projections: Vec<String> = serde_json::from_slice(&experiment("projections")?)?;
    let golden = ConversationHistory::from_jsonl(BRANCHED)?;
    let mut expected_history = golden.clone();
    expected_history.entries.sort_by_key(|e| e.sequence);
    let expected: &[(u64, &[u64])] = &[
        (0, &[]),
        (4, &[1, 2, 4]),
        (9, &[1, 2, 4, 7, 9]),
        (14, &[1, 2, 4, 7, 10, 14]),
        (20, &[1, 2, 4, 7, 9, 12, 16, 18, 20]),
        (25, &[25]),
        (26, &[]),
        (31, &[1, 2, 4, 7, 9, 12, 16, 18, 20]),
    ];
    assert_eq!(projections.len(), expected.len());
    for (snapshot, &(revision, path)) in projections.iter().zip(expected) {
        let history = ConversationHistory::from_jsonl(snapshot)?;
        assert_eq!(history.header.session_id, golden.header.session_id);
        assert_eq!(history.selection.revision, revision);
        assert_eq!(path_sequences(&history)?, path);
        let mut prefix = expected_history.clone();
        prefix.entries.retain(|e| e.sequence <= revision);
        prefix.selection = history.selection.clone();
        assert!(
            history.to_jsonl()? == prefix.to_jsonl()?,
            "committed history changed"
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn writer_death_and_contention_preserve_the_last_complete_commit() -> Result<(), Error> {
    assert_eq!(experiment("filesystem")?, b"ok\n");
    Ok(())
}
