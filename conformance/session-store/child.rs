//! Shared isolated commands and deterministic cancellation gates for MSSP peers.
use super::{Test, interpreter};
use moly_protocol::model::ComponentCommand;
use std::{future::Future, path::Path};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

pub(crate) async fn fixture(script: &str) -> Test<ComponentCommand> {
    let executable = interpreter::executable().await?;
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/session-store")
        .join(script)
        .canonicalize()?;
    Ok(ComponentCommand {
        executable,
        args: vec![
            "-I".into(),
            "-S".into(),
            script.to_str().ok_or("non-UTF-8 fixture path")?.into(),
        ],
        env: [
            ("STORE_EXPLICIT".into(), "fixture".into()),
            #[cfg(windows)]
            ("SystemRoot".into(), std::env::var("SystemRoot")?),
        ]
        .into(),
    })
}

pub(super) async fn ready(listener: &TcpListener) -> Test<BufReader<TcpStream>> {
    let (mut socket, _) = listener.accept().await?;
    socket.write_all(b"?").await?;
    assert!(socket.read_u8().await? == b'!');
    Ok(BufReader::new(socket))
}

pub(super) async fn cancel<T>(
    operation: impl Future<Output = T>,
    listener: &TcpListener,
) -> Test<BufReader<TcpStream>> {
    let mut operation = Box::pin(operation);
    let child = tokio::select! {
        _ = &mut operation => return Err("operation completed before cancellation gate".into()),
        child = ready(listener) => child?,
    };
    drop(operation);
    Ok(child)
}
