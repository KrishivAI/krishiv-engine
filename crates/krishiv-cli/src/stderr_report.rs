// SPDX-License-Identifier: Apache-2.0
//! Operator lines on standard error that never block the caller.

use std::fmt::Display;
use std::io::Write;
use std::sync::mpsc;

/// The most lines that wait for the writer.
const QUEUE: usize = 16;

/// A function that writes each message to `sink` as a `krishiv server:` line, in order, from a
/// thread of its own. It never blocks: while [`QUEUE`] lines wait (the reader of `sink` has
/// stalled), further messages are dropped. A line still waiting when the process exits is lost.
pub(crate) fn nonblocking<T: Display + Send + 'static>(
    mut sink: impl Write + Send + 'static,
) -> std::io::Result<impl Fn(T) + Send + Sync + 'static> {
    let (lines, waiting) = mpsc::sync_channel::<T>(QUEUE);
    std::thread::Builder::new()
        .name("krishiv-report".to_owned())
        .spawn(move || {
            for message in waiting {
                // A closed standard error must not stop the server.
                let _ = writeln!(sink, "krishiv server: {message}");
            }
        })?;
    Ok(move |message| {
        let _ = lines.try_send(message);
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// A sink whose first write reports on `entered`, then waits for `gate`; `ended` closes when the
    /// writer drops it.
    struct Stalled {
        gate: Option<mpsc::Receiver<()>>,
        entered: mpsc::Sender<()>,
        out: Arc<Mutex<Vec<u8>>>,
        _ended: mpsc::Sender<()>,
    }

    impl Write for Stalled {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Some(gate) = self.gate.take() {
                let _ = self.entered.send(());
                let _ = gate.recv();
            }
            self.out
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_stalled_reader_never_blocks_the_caller_and_lines_stay_in_order() {
        let (open, gate) = mpsc::channel();
        let (ended, end) = mpsc::channel();
        let (entered, writing) = mpsc::channel();
        let out = Arc::new(Mutex::new(Vec::new()));
        let report = nonblocking::<usize>(Stalled {
            gate: Some(gate),
            entered,
            out: Arc::clone(&out),
            _ended: ended,
        })
        .unwrap();
        let (sent, all_sent) = mpsc::channel();
        let caller = std::thread::spawn(move || {
            report(0);
            // The writer holds line 0 before the rest are sent, so what the queue takes is fixed.
            writing.recv_timeout(Duration::from_secs(20)).unwrap();
            (1..100).for_each(&report);
            sent.send(()).unwrap();
        });
        let returned = all_sent.recv_timeout(Duration::from_secs(20));
        open.send(()).unwrap();
        returned.expect("the caller waited for the stalled reader");
        caller.join().unwrap();
        // The caller dropped the reporter: the writer drains what waits and ends.
        assert_eq!(
            end.recv_timeout(Duration::from_secs(20)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
        let out = String::from_utf8(out.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        // The line the writer holds, plus the full queue.
        assert_eq!(lines.len(), QUEUE + 1, "{out}");
        for (i, line) in lines.iter().enumerate() {
            assert_eq!(*line, format!("krishiv server: {i}"));
        }
    }
}
