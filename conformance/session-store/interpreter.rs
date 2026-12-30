//! Launch the interpreter itself, not a virtual environment redirector
//! that could keep pipes open or outlive the test's supervised child.
use std::{env, ffi::OsStr, io, path::Path, process::Stdio, time::Duration};
use tokio::{process::Command, time::timeout};

pub fn isolated(program: impl AsRef<OsStr>) -> io::Result<Command> {
    let mut process = Command::new(program);
    process
        .kill_on_drop(true)
        .env_clear()
        .env(
            "PATH",
            env::var_os("PATH").ok_or_else(|| io::Error::other("Python required on PATH"))?,
        )
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    process.env(
        "SystemRoot",
        env::var_os("SystemRoot").ok_or_else(|| io::Error::other("SystemRoot required"))?,
    );
    Ok(process)
}

pub async fn executable() -> io::Result<String> {
    let mut discovery = isolated(if cfg!(windows) { "python" } else { "python3" })?;
    discovery.args(["-I","-S","-c",
        "import json, sys; assert sys.flags.no_site; assert sys.version_info >= (3, 9); print(json.dumps(getattr(sys, '_base_executable', None) or sys.executable))"]);
    let output = timeout(Duration::from_secs(10), discovery.output()).await??;
    assert!(output.status.success(), "Python 3.9+ required");
    let path: String = serde_json::from_slice(&output.stdout)?;
    assert!(Path::new(&path).is_absolute() && Path::new(&path).is_file());
    Ok(path)
}
