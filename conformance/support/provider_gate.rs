//! Closure checks for the private TCP gates held by Python Provider fixtures.

use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, BufReader},
    net::TcpStream,
};

pub(crate) async fn child_stopped(stream: &mut BufReader<TcpStream>) -> io::Result<()> {
    // Killing the child can reset its socket (notably WSAECONNRESET on
    // Windows) rather than sending a graceful FIN. Neither permits more data.
    match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut [0])).await? {
        Ok(0) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected data on Provider gate during cleanup",
        )),
    }
}
