// SPDX-License-Identifier: Apache-2.0
//! The transport of Spark's state protocol: one connected stream socket per task, the framing of
//! `TransformWithStateInPySparkStateServer.scala` (v4.2.0) over it, and the thread that reads it.
//!
//! A request is a version and a length (both big-endian `i32`) and the message; an answer is a length and the
//! message. PySpark's client connects to a path or a port; a sandboxed worker may open neither, so the task's
//! message carries one end of a socket pair and the worker hands that to the client (`stateful.py`).

use std::io::{ErrorKind, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;

use futures::SinkExt;
use futures::channel::{mpsc, oneshot};
use futures::executor::block_on;

/// The largest request the server reads: a value of the user's state has to fit in one.
const MAX_REQUEST: usize = 64 << 20;
/// What is read before more memory is taken: a length alone reserves nothing.
const FIRST_READ: usize = 64 << 10;
/// Spark's server skips a request with this version: no message follows.
const SKIPPED: i32 = -1;

/// One request, and where its answer goes. A dropped `answer` ends the connection.
pub(super) struct Request {
    pub(super) version: i32,
    pub(super) message: Vec<u8>,
    pub(super) answer: oneshot::Sender<Vec<u8>>,
}

/// Both ends of a task's state socket: the server's, and the one the worker is given.
pub(super) fn pair() -> std::io::Result<(UnixStream, OwnedFd)> {
    let (server, worker) = rustix::net::socketpair(
        rustix::net::AddressFamily::UNIX,
        rustix::net::SocketType::STREAM,
        rustix::net::SocketFlags::CLOEXEC,
        None,
    )?;
    Ok((UnixStream::from(server), worker))
}

/// Why [`serve`] stopped before the worker closed its end.
#[derive(Debug)]
pub(super) enum Stopped {
    /// The worker sent bytes that are not a request.
    Malformed(String),
    /// The operator no longer takes requests (the task is over or failed), or the worker is gone.
    Closed,
    /// The socket failed.
    Io(std::io::Error),
}

/// Reads requests off `stream` until the worker closes it, one at a time: the next is read once the answer of
/// the last is written. It blocks, so it runs on a pool thread.
pub(super) fn serve(
    mut stream: impl Read + Write,
    mut requests: mpsc::Sender<Request>,
) -> Result<(), Stopped> {
    loop {
        let Some(version) = read_int(&mut stream, true)? else {
            return Ok(());
        };
        if version == SKIPPED {
            continue;
        }
        let length = read_int(&mut stream, false)?.unwrap_or_default();
        let length = usize::try_from(length)
            .ok()
            .filter(|length| *length <= MAX_REQUEST)
            .ok_or_else(|| Stopped::Malformed(format!("a state request of {length} bytes")))?;
        let message = read_message(&mut stream, length)?;
        let (answer, answered) = oneshot::channel();
        let request = Request {
            version,
            message,
            answer,
        };
        block_on(requests.send(request)).map_err(|_| Stopped::Closed)?;
        let answer = block_on(answered).map_err(|_| Stopped::Closed)?;
        let length = i32::try_from(answer.len())
            .map_err(|_| Stopped::Malformed(format!("a state answer of {} bytes", answer.len())))?;
        stream
            .write_all(&length.to_be_bytes())
            .and_then(|()| stream.write_all(&answer))
            .and_then(|()| stream.flush())
            .map_err(failed)?;
    }
}

/// A big-endian `i32`; `None` when the stream ended before its first byte and `may_end`.
fn read_int(stream: &mut impl Read, may_end: bool) -> Result<Option<i32>, Stopped> {
    let mut bytes = [0_u8; 4];
    let mut read = 0;
    while let Some(rest) = bytes.get_mut(read..).filter(|rest| !rest.is_empty()) {
        match stream.read(rest) {
            Ok(0) if read == 0 && may_end => return Ok(None),
            Ok(0) => return Err(cut_short()),
            Ok(n) => read += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) if e.kind() == ErrorKind::ConnectionReset && read == 0 && may_end => {
                return Ok(None);
            }
            Err(e) => return Err(failed(e)),
        }
    }
    Ok(Some(i32::from_be_bytes(bytes)))
}

fn read_message(stream: &mut impl Read, length: usize) -> Result<Vec<u8>, Stopped> {
    let mut message = Vec::with_capacity(length.min(FIRST_READ));
    let read = stream
        .take(length as u64)
        .read_to_end(&mut message)
        .map_err(failed)?;
    if read == length {
        Ok(message)
    } else {
        Err(cut_short())
    }
}

/// The end for an I/O error: a worker that is gone is not a fault of the socket.
fn failed(e: std::io::Error) -> Stopped {
    match e.kind() {
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => Stopped::Closed,
        _ => Stopped::Io(e),
    }
}

fn cut_short() -> Stopped {
    Stopped::Malformed("a state request that ends early".to_owned())
}

#[cfg(test)]
#[path = "socket_tests.rs"]
mod tests;
