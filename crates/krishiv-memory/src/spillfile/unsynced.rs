// SPDX-License-Identifier: Apache-2.0
//! The finished spill files of a manager whose writeback was started but not
//! waited for, and the bound on their bytes.
//!
//! A writer's `finish` advises its file `DONTNEED`, which starts writeback
//! without waiting, and records the file here instead of `fdatasync`ing it.
//! Pages of such a file stay in the page cache (dirty, then clean) until
//! reclaim or the file's delete, and dirty pages count against a memory
//! cgroup. So the recorded bytes are bounded: past the budget
//! (`krishiv.spill.dropBehindBytes` x the manager's writers, the bound the
//! running writers' drop-behind windows already allow) the oldest files are
//! synced and dropped from the cache, by path. A file deleted before then
//! (most spill runs are merged and deleted soon) costs no wait at all: the
//! finish `fdatasync` was most of a spill's wall time (q13 SF10: 824 files,
//! ~8-9 ms each).

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};

use super::cache;
use super::writer::advisory;

/// Finished files not yet synced, oldest first, and their bytes.
#[derive(Debug, Default)]
pub(crate) struct Unsynced {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    next: u64,
    total: u64,
    files: BTreeMap<u64, (PathBuf, u64)>,
}

/// Files taken off the record to be synced by the caller, outside the lock.
#[derive(Debug, Default)]
#[must_use = "the files must be settled"]
pub(crate) struct Due(Vec<(PathBuf, u64)>);

impl Unsynced {
    /// Records a finished file of `bytes` at `path`; returns its id (for
    /// [`forget`](Self::forget)) and the oldest files to sync so the record
    /// is back within `budget` (this file too, if it alone is over).
    pub(crate) fn add(&self, path: PathBuf, bytes: u64, budget: u64) -> (u64, Due) {
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let id = s.next;
        s.next += 1;
        s.total = s.total.saturating_add(bytes);
        s.files.insert(id, (path, bytes));
        let mut due = Vec::new();
        while s.total > budget {
            let Some((_, (path, bytes))) = s.files.pop_first() else {
                break;
            };
            s.total = s.total.saturating_sub(bytes);
            due.push((path, bytes));
        }
        (id, Due(due))
    }

    /// Takes a deleted file off the record (no-op when it was synced).
    pub(crate) fn forget(&self, id: u64) {
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, bytes)) = s.files.remove(&id) {
            s.total = s.total.saturating_sub(bytes);
        }
    }

    /// The bytes recorded.
    #[cfg(test)]
    pub(crate) fn total(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .total
    }
}

impl Due {
    /// The files due, oldest first.
    #[cfg(test)]
    pub(crate) fn paths(&self) -> Vec<&std::path::Path> {
        self.0.iter().map(|(p, _)| p.as_path()).collect()
    }

    /// Waits for each file's writeback and drops its pages. A file deleted
    /// meanwhile is skipped; failures are logged (advisory, as the
    /// drop-behind).
    pub(crate) fn settle(self) {
        for (path, bytes) in self.0 {
            match File::open(&path) {
                Ok(file) => {
                    advisory(&path, cache::sync(&file));
                    advisory(&path, cache::drop_range(&file, 0, bytes));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => advisory(&path, Err(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    /// The record never holds more than the budget: the oldest files go
    /// first, a deleted file frees its bytes without a sync, and a file
    /// over the budget alone is due at once.
    #[test]
    fn bound_oldest_first_and_forget() {
        let u = Unsynced::default();
        let p = |n: &str| PathBuf::from(n);
        let (a, due) = u.add(p("a"), 40, 100);
        assert!(due.paths().is_empty());
        let (_b, due) = u.add(p("b"), 40, 100);
        assert!(due.paths().is_empty());
        assert_eq!(u.total(), 80);
        u.forget(a);
        assert_eq!(u.total(), 40, "a deleted file leaves the record");
        u.forget(a);
        assert_eq!(u.total(), 40, "forgetting twice is a no-op");
        let (_c, due) = u.add(p("c"), 40, 100);
        assert!(due.paths().is_empty(), "80 <= 100");
        let (d, due) = u.add(p("d"), 50, 100);
        assert_eq!(due.paths(), [Path::new("b")], "oldest first, until within");
        assert_eq!(u.total(), 90);
        let (_, due) = u.add(p("big"), 500, 100);
        assert_eq!(
            due.paths(),
            [Path::new("c"), Path::new("d"), Path::new("big")]
        );
        assert_eq!(u.total(), 0);
        u.forget(d);
        assert_eq!(u.total(), 0, "a synced file is no longer recorded");
    }

    /// Settling syncs files that exist and skips ones deleted meanwhile.
    #[test]
    fn settle_skips_deleted_files() {
        let dir = tempfile::tempdir().unwrap();
        let kept = dir.path().join("kept");
        std::fs::write(&kept, vec![7u8; 8192]).unwrap();
        let u = Unsynced::default();
        let _ = u.add(kept.clone(), 8192, 0).1;
        let (_, due) = u.add(dir.path().join("gone"), 8192, 0);
        u.add(kept.clone(), 8192, 0).1.settle();
        due.settle();
        assert_eq!(std::fs::read(&kept).unwrap().len(), 8192);
    }
}
