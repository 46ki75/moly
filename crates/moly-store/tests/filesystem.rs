//! Linux black-box tests against the bundled JSONL Store executable.
#![cfg(target_os = "linux")]

use std::{path::Path, process::Command};

#[test]
fn filesystem_ownership_and_crash_recovery() -> std::io::Result<()> {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/session-store/filesystem.py");
    let root = tempfile::tempdir()?;
    let status = Command::new("python3")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").expect("Python 3 on PATH"))
        .args(["-I", "-S"])
        .arg(script)
        .arg(env!("CARGO_BIN_EXE_moly-store"))
        .arg(root.path())
        .status()?;
    assert!(status.success(), "filesystem Store conformance failed");
    Ok(())
}
