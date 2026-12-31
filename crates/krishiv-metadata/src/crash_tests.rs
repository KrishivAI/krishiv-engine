// SPDX-License-Identifier: Apache-2.0
//! Stops a start after every step and starts again, on the [`crate::disk`]
//! model. This is the test that finds a sync that is missing or too late.
//!
//! After every stop, killed or without power: the next start succeeds, the
//! cluster id and the entries that a finished start left are still there,
//! and the new term is higher than every term that was used.

use crate::disk::{Disk, ids};
use crate::entry::Entry;

/// Never reached.
const NO_ROLL: u64 = u64::MAX;

/// What finished starts have promised.
#[derive(Clone, Default)]
struct Promised {
    cluster_id: Option<[u8; 16]>,
    term: u64,
    entries: Vec<Entry>,
}

impl Promised {
    fn by(disk: &Disk) -> Self {
        disk.view()
            .unwrap()
            .map_or_else(Self::default, |view| Self {
                cluster_id: view.state.origin.map(|(id, _)| id),
                term: view.vote_term,
                entries: view.entries,
            })
    }

    /// Starts twice on what a stop left.
    fn check(&self, disk: &Disk, roll: u64, what: &str) {
        let disk = disk.clone();
        let mut before = self.clone();
        for n in [0x20, 0x21] {
            let started = disk
                .start(n, roll)
                .unwrap_or_else(|e| panic!("{what}: start {n:x}: {e}"));
            assert!(started.term > before.term, "{what}: the term went back");
            if let Some(id) = before.cluster_id {
                assert_eq!(started.cluster_id, id, "{what}: another cluster");
            }
            let after = Self::by(&disk);
            assert!(
                after.entries.starts_with(&before.entries),
                "{what}: entries are lost"
            );
            assert_eq!(after.term, started.term, "{what}");
            assert_eq!(
                after.entries.last().map(|e| (e.index, e.term)),
                Some((started.last_index, started.term)),
                "{what}"
            );
            before = after;
        }
    }
}

/// Every state that a stop of start `n` can leave: killed, and without power.
fn stops(disk: &Disk, n: u8, roll: u64) -> Vec<(String, Disk)> {
    let mut all = Vec::new();
    for step in 0.. {
        let Some(killed) = disk.start_until(step, n, roll) else {
            assert!(step > 10, "a start has more steps than {step}");
            break;
        };
        for (i, left) in killed.after_power_loss().into_iter().enumerate() {
            all.push((format!("no power at step {step}, state {i}"), left));
        }
        all.push((format!("killed at step {step}"), killed));
    }
    all
}

fn stop_once(starts: impl IntoIterator<Item = u8>, roll: u64) {
    for before in starts {
        let disk = Disk::after(before, roll);
        let promised = Promised::by(&disk);
        for (what, left) in stops(&disk, before + 1, roll) {
            let what = format!("after {before} starts, {what}");
            promised.check(&left, roll, &what);
        }
    }
}

fn stop_twice(starts: impl IntoIterator<Item = u8>, roll: u64) {
    for before in starts {
        let disk = Disk::after(before, roll);
        let promised = Promised::by(&disk);
        for (first, left) in stops(&disk, before + 1, roll) {
            for (second, left) in stops(&left, before + 2, roll) {
                let what = format!("after {before} starts, {first}, then {second}");
                promised.check(&left, roll, &what);
            }
        }
    }
}

/// Up to 40 starts, so that the end of the log crosses blocks of 512 bytes
/// and of 4 KB.
#[test]
fn a_start_can_stop_at_every_step() {
    stop_once(0..40, NO_ROLL);
}

#[test]
fn a_start_with_a_new_segment_can_stop_at_every_step() {
    stop_once(0..6, 300);
}

#[test]
fn two_starts_can_stop_one_after_the_other() {
    stop_twice(0..3, NO_ROLL);
}

#[test]
fn two_starts_with_new_segments_can_stop_one_after_the_other() {
    stop_twice(1..3, 1);
}

/// The model finds what it is for: without one of the syncs, a state is lost.
#[test]
fn the_model_loses_what_was_not_synced() {
    use crate::log::fs::Fs as _;
    use std::path::Path;

    let disk = Disk::new();
    let file = Path::new("/c/file");
    let there = |disk: &Disk| disk.files().get(file).cloned();

    disk.create(file, b"old").unwrap();
    let left: Vec<_> = disk.after_power_loss().iter().map(there).collect();
    assert!(left.contains(&None) && left.contains(&Some(b"old".to_vec())));

    disk.sync_dir(Path::new("/c")).unwrap();
    let left: Vec<_> = disk.after_power_loss().iter().map(there).collect();
    assert_eq!(left, [Some(b"old".to_vec())]);

    disk.create(Path::new("/c/new"), b"new").unwrap();
    disk.rename(Path::new("/c/new"), file).unwrap();
    let left: Vec<_> = disk.after_power_loss().iter().map(there).collect();
    assert!(left.contains(&Some(b"old".to_vec())) && left.contains(&Some(b"new".to_vec())));
}

/// The model and a real folder hold the same bytes after the same starts.
#[test]
fn the_model_is_like_a_real_folder() {
    use crate::coordinator::start;
    use crate::log::Names;
    use crate::log::fs::RealFs;

    for roll in [NO_ROLL, 300] {
        let folder = tempfile::tempdir().unwrap();
        for n in 1..=5 {
            start(
                &RealFs,
                &Names::new(folder.path()),
                &ids(n),
                crate::disk::VERSION,
                roll,
            )
            .unwrap();
        }
        let files = Disk::after(5, roll).files();
        assert!(files.len() >= 5);
        for (path, bytes) in files {
            let path = folder.path().join(path.strip_prefix("/c").unwrap());
            assert_eq!(std::fs::read(&path).unwrap(), bytes, "{}", path.display());
        }
    }
}
