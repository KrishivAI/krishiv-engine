// SPDX-License-Identifier: Apache-2.0
//! Standard output that may be closed early (`krishiv sql ... | head -1`).

use std::io::{self, Write};

/// A writer whose reader may go away. After the first broken pipe it drops
/// what it is given and reports success, so the statements go on running and
/// the command ends as if everything had been read, as Spark's `spark-sql`
/// does (Java's `PrintStream` swallows the error). Every other failure is
/// reported.
pub(crate) struct ClosablePipe<W> {
    inner: W,
    closed: bool,
}

impl<W: Write> ClosablePipe<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            closed: false,
        }
    }

    /// `result`, or `done` if it (or an earlier call) found the pipe broken.
    fn unless_closed<T>(&mut self, result: io::Result<T>, done: T) -> io::Result<T> {
        match result {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => {
                self.closed = true;
                Ok(done)
            }
            other => other,
        }
    }
}

impl<W: Write> Write for ClosablePipe<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.closed {
            return Ok(buf.len());
        }
        let written = self.inner.write(buf);
        self.unless_closed(written, buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        let flushed = self.inner.flush();
        self.unless_closed(flushed, ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails every call with `kind` and counts them.
    struct Failing(io::ErrorKind, usize);

    impl Write for Failing {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            self.1 += 1;
            Err(self.0.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.1 += 1;
            Err(self.0.into())
        }
    }

    #[test]
    fn a_broken_pipe_ends_the_output_quietly() {
        let mut out = ClosablePipe::new(Failing(io::ErrorKind::BrokenPipe, 0));
        out.write_all(b"one row").unwrap();
        out.write_all(b"another").unwrap();
        out.flush().unwrap();
        assert_eq!(out.inner.1, 1, "a closed pipe is not written again");
        let mut out = ClosablePipe::new(Failing(io::ErrorKind::BrokenPipe, 0));
        out.flush().unwrap();
        out.write_all(b"row").unwrap();
        assert_eq!(out.inner.1, 1);
    }

    #[test]
    fn other_failures_are_reported() {
        let mut out = ClosablePipe::new(Failing(io::ErrorKind::StorageFull, 0));
        assert_eq!(
            out.write_all(b"row").unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        assert_eq!(out.flush().unwrap_err().kind(), io::ErrorKind::StorageFull);
    }
}
