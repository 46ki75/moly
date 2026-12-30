//! Run the same MSSP v1/v2 cases as the independent Python fixture.
#[path = "../../../conformance/session-store/interop.rs"]
mod interop;

fn peer() -> interop::Fixture {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_moly-store"));
    command.env_clear().arg("--memory");
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    interop::Fixture {
        command,
        root: (),
        namespace: "fixture",
        options: serde_json::json!({}),
        expected_grant: |_| 0,
        durability: moly_protocol::store::Durability::Volatile,
    }
}
