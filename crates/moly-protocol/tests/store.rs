//! MSSP v1/v2 conformance against the public, transport-free wire types.
#[path = "../../../conformance/session-store/codec.rs"]
mod codec;
#[path = "../../../conformance/session-store/interop.rs"]
mod interop;
#[path = "../../../conformance/session-store/negotiation.rs"]
mod negotiation;

fn peer() -> interop::Fixture {
    use std::{path::Path, process::Command};
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/session-store/peer.py");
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
    interop::Fixture {
        command,
        root: (),
        namespace: "fixture",
        options: serde_json::json!({}),
        expected_grant: |spent| 100_000 - spent,
        durability: moly_protocol::store::Durability::Volatile,
    }
}
