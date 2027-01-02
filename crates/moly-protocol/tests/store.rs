//! MSSP v1/v2 conformance against the public, transport-free wire types.
#[path = "../../../conformance/session-store/codec.rs"]
mod codec;
#[path = "../../../conformance/session-store/interop.rs"]
mod interop;
#[path = "../../../conformance/session-store/negotiation.rs"]
mod negotiation;

fn python(script: &str) -> std::process::Command {
    use std::{path::Path, process::Command};
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store")
        .join(script);
    let mut command = Command::new(if cfg!(windows) { "python" } else { "python3" });
    command.env_clear().env(
        "PATH",
        std::env::var_os("PATH").expect("Python 3 required on PATH"),
    );
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command.args(["-I", "-S"]).arg(script);
    command
}

#[test]
fn python_peer_checks_both_snapshot_limits_before_publication() -> std::io::Result<()> {
    let output = python("snapshot.py").output()?;
    assert!(
        output.status.success() && output.stdout == b"ok\n",
        "Python snapshot checks failed"
    );
    Ok(())
}

fn peer() -> interop::Fixture {
    interop::Fixture {
        command: python("peer.py"),
        root: (),
        namespace: "fixture",
        options: serde_json::json!({}),
        expected_grant: |spent| 100_000 - spent,
        durability: moly_protocol::store::Durability::Volatile,
    }
}
