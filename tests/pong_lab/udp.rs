//! Benchmark-only UDP bind with optional SO_RCVBUF from `/control/rcvbuf`.
//! Copied to `multiplayer-server/src/lab_udp.rs` in the disposable lab checkout.
//!
//! Needed Cargo deps (wired elsewhere; do not edit Cargo here):
//! - `socket2` 0.6 (`SockRef` for getsockopt / setsockopt on the std socket)
//!
//! Returns a blocking `std::net::UdpSocket` for `wtransport` `with_bind_socket`.
//! Does not change the blocking flag (the library sets it).

use std::fs;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::path::Path;

use socket2::SockRef;

const RCVBUF_PATH: &str = "/control/rcvbuf";
const RCVBUF_MAX: usize = 4_194_304; // 1..=4194304 when applying

/// Bind UDP at `addr`, optionally set SO_RCVBUF from [`RCVBUF_PATH`], log once, return socket.
pub fn bind(addr: SocketAddr) -> io::Result<UdpSocket> {
    let socket = UdpSocket::bind(addr)?;
    let sock = SockRef::from(&socket);

    let default = sock.recv_buffer_size()?;
    let requested = read_requested_rcvbuf()?;

    if let Some(bytes) = requested {
        sock.set_recv_buffer_size(bytes)?;
    }

    let effective = sock.recv_buffer_size()?;
    let requested_log = requested.unwrap_or(0);
    eprintln!("LABRCVBUF {default} {requested_log} {effective}");

    Ok(socket)
}

/// `None` = leave SO_RCVBUF unchanged (missing file or explicit 0).
/// `Some(n)` = set to `n` in `1..=RCVBUF_MAX`.
fn read_requested_rcvbuf() -> io::Result<Option<usize>> {
    let path = Path::new(RCVBUF_PATH);
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };

    let s = raw.trim();
    let n: usize = s.parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("malformed {RCVBUF_PATH}: expected decimal bytes"),
        )
    })?;

    if n == 0 {
        return Ok(None);
    }
    if !(1..=RCVBUF_MAX).contains(&n) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("rcvbuf {n} out of range 1..={RCVBUF_MAX}"),
        ));
    }
    Ok(Some(n))
}
