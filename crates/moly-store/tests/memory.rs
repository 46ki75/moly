//! Run the same MSSP v1 cases as the independent Python fixture.
#[path = "../../../conformance/session-store/interop.rs"]
mod interop;

fn peer() -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_moly-store"));
    command.env_clear().arg("--memory");
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command
}
