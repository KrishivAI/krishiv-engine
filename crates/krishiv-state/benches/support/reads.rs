// SPDX-License-Identifier: Apache-2.0
//! What the range reads of data files have in common with earlier ones: bytes that another read was still fetching,
//! bytes that had been read before, and whether a commit or a merge wrote the file.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Which reads, in the order of [`Tally`]. A request counts as the first that holds for one of its bytes, in the order
/// at once, again, first; its bytes are told apart one by one.
const WHEN: [&str; 3] = [
    "first read of the bytes",
    "while another read of them was out",
    "again, after it had ended",
];
/// Who wrote a file, by the level under which a manifest names it first.
const ORIGINS: [&str; 3] = ["commit or spill", "merge", "not in a manifest"];

/// Requests and bytes by [`WHEN`].
type Tally = [(u64, u64); 3];

#[derive(Debug, Default)]
struct FileReads {
    /// Bytes read, apart and in order.
    done: Vec<Range<u64>>,
    /// The reads that are out, each with its number.
    out: Vec<(u64, Range<u64>)>,
    tally: Tally,
}

#[derive(Debug, Default)]
struct Seen {
    files: HashMap<String, FileReads>,
    /// Whether a merge wrote the file.
    merged: HashMap<String, bool>,
    /// Of deleted files, by [`ORIGINS`].
    gone: [Tally; 3],
    next: u64,
}

/// The range reads of all data files so far.
#[derive(Debug, Default)]
pub(crate) struct Reads(Mutex<Seen>);

/// A read that is out. Dropped when it ends or is cancelled.
#[derive(Debug)]
pub(crate) struct Out {
    reads: Arc<Reads>,
    path: String,
    number: u64,
    done: bool,
}

impl Out {
    /// The read got its bytes.
    pub(crate) fn done(mut self) {
        self.done = true;
    }
}

impl Drop for Out {
    fn drop(&mut self) {
        let mut seen = self.reads.lock();
        let Some(file) = seen.files.get_mut(&self.path) else {
            return;
        };
        if let Some(i) = file.out.iter().position(|(n, _)| *n == self.number) {
            let (_, at) = file.out.swap_remove(i);
            if self.done {
                file.done.push(at);
                file.done = union(std::mem::take(&mut file.done));
            }
        }
    }
}

impl Reads {
    fn lock(&self) -> MutexGuard<'_, Seen> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a read of `at` of the file `path` that starts now.
    pub(crate) fn start(self: &Arc<Self>, path: &str, at: Range<u64>) -> Out {
        let mut seen = self.lock();
        seen.next += 1;
        let number = seen.next;
        let file = seen.files.entry(path.to_owned()).or_default();
        let out = union(file.out.iter().map(|(_, r)| r.clone()).collect());
        let at_once = common(&out, &at);
        let either = union(out.into_iter().chain(file.done.iter().cloned()).collect());
        let known = common(&either, &at);
        let bytes = [(at.end - at.start) - known, at_once, known - at_once];
        let when = [1, 2].into_iter().find(|i| bytes[*i] > 0).unwrap_or(0);
        file.tally[when].0 += 1;
        for (sum, n) in file.tally.iter_mut().zip(bytes) {
            sum.1 += n;
        }
        file.out.push((number, at));
        Out {
            reads: Arc::clone(self),
            path: path.to_owned(),
            number,
            done: false,
        }
    }

    /// A manifest names the file `path` at `level`. Only the first one counts: a merge can move a file up as it is.
    pub(crate) fn named(&self, path: String, level: u8) {
        self.lock().merged.entry(path).or_insert(level > 0);
    }

    /// The file `path` is deleted.
    pub(crate) fn deleted(&self, path: &str) {
        let seen = &mut *self.lock();
        let origin = origin(seen.merged.remove(path));
        if let Some(file) = seen.files.remove(path) {
            add(&mut seen.gone[origin], &file.tally);
        }
    }

    /// Requests and bytes by [`ORIGINS`], then [`WHEN`].
    pub(crate) fn tally(&self) -> [Tally; 3] {
        let seen = self.lock();
        let mut all = seen.gone;
        for (path, file) in &seen.files {
            add(
                &mut all[origin(seen.merged.get(path).copied())],
                &file.tally,
            );
        }
        all
    }

    /// The tally as a table.
    pub(crate) fn table(&self) -> String {
        let mut s =
            String::from("| file written by | read | requests | MB |\n|---|---|---:|---:|\n");
        for (origin, tally) in ORIGINS.iter().zip(self.tally()) {
            for (when, (requests, bytes)) in WHEN.iter().zip(tally) {
                #[expect(clippy::cast_precision_loss, reason = "bytes of a run")]
                let mb = bytes as f64 / 1e6;
                let _ = writeln!(s, "| {origin} | {when} | {requests} | {mb:.1} |");
            }
        }
        s
    }
}

fn origin(merged: Option<bool>) -> usize {
    match merged {
        Some(false) => 0,
        Some(true) => 1,
        None => 2,
    }
}

fn add(sum: &mut Tally, more: &Tally) {
    for (sum, more) in sum.iter_mut().zip(more) {
        sum.0 += more.0;
        sum.1 += more.1;
    }
}

/// `ranges` in order, those that touch joined.
fn union(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.sort_unstable_by_key(|r| r.start);
    let mut all: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        match all.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => all.push(r),
        }
    }
    all
}

/// How many bytes of `at` are in `ranges`, which lie apart.
fn common(ranges: &[Range<u64>], at: &Range<u64>) -> u64 {
    (ranges.iter())
        .map(|r| r.end.min(at.end).saturating_sub(r.start.max(at.start)))
        .sum()
}
