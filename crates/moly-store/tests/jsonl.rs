//! Run the shared MSSP v1/v2 cases against isolated filesystem Stores.
#![cfg(target_os = "linux")]

#[path = "../../../conformance/session-store/interop.rs"]
mod interop;

fn peer() -> interop::Fixture<tempfile::TempDir> {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("private Store root");
    let path = root.path().canonicalize().expect("absolute Store root");
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_moly-store"));
    command.env_clear().current_dir(&path).arg("--jsonl");
    interop::Fixture {
        command,
        namespace: "fixture",
        options: serde_json::json!({"root":path}),
        root,
        expected_grant: |spent| 100_000 - spent,
        durability: moly_protocol::store::Durability::ProcessCrash,
    }
}
