// SPDX-License-Identifier: Apache-2.0
//! The query on a local checkpoint location as a session opens it, where one sync to disk fails. What was written
//! before that sync may be lost in a power loss, so the process has to end with an error: it may not wait for ever, and
//! it may not go on. The next process continues with exact output.
//!
//! krishiv-state's `restarts.rs` fails every sync under the state store alone. Here the state store, the checkpoint's log
//! and the rule for an error that stays ([`SyncFound::is_final`]) are joined as in production. A power loss itself is
//! not shown: the files survive in the page cache.
//!
//! [`SyncFound::is_final`]: krishiv_stream::checkpoint_root::SyncFound::is_final

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Error;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Component, Path as DirPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use krishiv_common::config::Config;
use krishiv_io::{BeneathStore, local_object_path};
use krishiv_state::StateCache;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::recovery::{CheckpointLocation, QueryState};
use object_store::ObjectStore;
use object_store::path::Path;
use object_store::prefix::PrefixStore;

use crate::kill::{FINISHED, say};
use crate::query::{Kind, expected_sink};
use crate::store::ROOT;
use crate::{DIR, JOB, PATIENCE, new_query, output};

/// The sync that fails in a process, from 1; 0 for none.
pub(crate) const SYNC: &str = "KRISHIV_KILL_SYNC";

/// A sync failed; the file or directory follows.
const SYNC_FAILED: &str = "@SYNC_FAILED ";
/// The last epoch is committed; the number of syncs until then follows.
const EPOCHS_OVER: &str = "@EPOCHS_OVER ";

const INJECTED: &str = "injected: the sync failed";
/// The checkpoint location of one process.
pub(crate) struct Disk {
    store: Arc<BeneathStore>,
    dir: Path,
    syncs: Arc<AtomicU64>,
}

impl Disk {
    /// The location in `dir`, whose `nth` sync fails. As `SessionContext::checkpoint_root` opens it.
    pub(crate) async fn open(dir: &DirPath, nth: u64) -> Self {
        let dir = dir.canonicalize().unwrap();
        let names: Vec<&str> = dir
            .components()
            .filter_map(|c| match c {
                Component::Normal(name) => name.to_str(),
                _ => None,
            })
            .collect();
        let syncs = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&syncs);
        let below = dir.clone();
        let hook = move |file: &File| {
            if count.fetch_add(1, Ordering::Relaxed) + 1 != nth {
                return Ok(());
            }
            let name = path_of(file, &below).unwrap_or_default();
            say(&format!("{SYNC_FAILED}{}", name.display()));
            Err(Error::other(INJECTED))
        };
        let anchored = BeneathStore::anchor(&dir.join(ROOT))
            .unwrap()
            .with_sync_hook(hook);
        anchored.sync_above().await.unwrap();
        Self {
            store: Arc::new(anchored.durable()),
            dir: local_object_path(&names).unwrap(),
            syncs,
        }
    }

    /// The store below the query's directory, for the coordinator.
    pub(crate) fn below(&self) -> Arc<dyn ObjectStore> {
        Arc::new(PrefixStore::new(
            Arc::clone(&self.store) as Arc<dyn ObjectStore>,
            self.dir.clone(),
        ))
    }

    pub(crate) fn root(&self) -> CheckpointRoot {
        CheckpointRoot::new(Arc::clone(&self.store) as _, self.dir.clone().join(ROOT))
            .with_sync(Arc::clone(&self.store) as _)
    }

    pub(crate) fn state(&self) -> QueryState {
        let location = CheckpointLocation::Anchored {
            store: Arc::clone(&self.store) as _,
            dir: self.dir.clone().join(ROOT),
            sync: Arc::clone(&self.store) as _,
        };
        QueryState::choose(
            Some(&location),
            true,
            &Config::default(),
            None,
            &StateCache::new(1 << 20, None),
        )
        .unwrap()
    }

    /// The last epoch is committed. A sync that fails from here on has no epoch that could report it.
    pub(crate) fn epochs_over(&self) {
        say(&format!(
            "{EPOCHS_OVER}{}",
            self.syncs.load(Ordering::Relaxed)
        ));
    }
}

/// Where the open `file` is below `dir`; `None` for a directory above it.
fn path_of(file: &File, dir: &DirPath) -> Option<PathBuf> {
    let wanted = file.metadata().ok()?;
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let Ok(found) = entry.metadata() else {
                continue;
            };
            if (found.dev(), found.ino()) == (wanted.dev(), wanted.ino()) {
                return Some(entry.path());
            }
            if found.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    None
}

/// What a process said, and whether it ended well.
struct Ended {
    well: bool,
    said: String,
}

impl Ended {
    fn line(&self, mark: &str) -> Option<&str> {
        self.said
            .lines()
            .find_map(|l| l.split_once(mark))
            .map(|(_, rest)| rest)
    }
}

/// Runs process `number` of the query until epoch `until`, in which the `nth` sync fails.
fn process(dir: &DirPath, kind: Kind, number: u8, until: u64, nth: u64) -> Ended {
    let out = dir.join(format!("said-{number}"));
    let file = File::create(&out).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process", "--nocapture"])
        .env(DIR, dir)
        .env(JOB, format!("{kind:?},Correct,{number},{until}"))
        .env(SYNC, nth.to_string())
        .env("RUST_BACKTRACE", "0")
        .stdin(Stdio::null())
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .spawn()
        .unwrap();
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if start.elapsed() > PATIENCE {
            child.kill().unwrap();
            child.wait().unwrap();
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    let said = String::from_utf8_lossy(&std::fs::read(&out).unwrap()).into_owned();
    let Some(status) = status else {
        panic!("{kind:?}: process {number} waits without end after sync {nth} failed:\n{said}");
    };
    let well = status.success();
    assert_eq!(well, said.contains(FINISHED), "{status}:\n{said}");
    Ended { well, said }
}

/// The epochs before the process with the failed sync, after it, and after the last process.
const EPOCHS: [u64; 3] = [1, 4, 5];

/// Fails the `nth` sync of the second process. What it was, or `None` when the epochs were over by then.
fn fail(kind: Kind, nth: u64) -> Option<&'static str> {
    let dir = new_query();
    let run = |number, until, nth| process(dir.path(), kind, number, until, nth);
    let what = format!("{kind:?}, sync {nth}");
    let first = run(1, EPOCHS[0], 0);
    assert!(first.well, "{what}: {}", first.said);

    let second = run(2, EPOCHS[1], nth);
    let file = second.line(SYNC_FAILED);
    // Where the sync failed after the last epoch, no epoch can report it. Before that, the process may not end well,
    // also when it came as far as the last epoch.
    let in_time = match (second.said.find(SYNC_FAILED), second.said.find(EPOCHS_OVER)) {
        (Some(failed), Some(over)) => failed < over,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => panic!("{what}: {}", second.said),
    };
    if in_time {
        assert!(!second.well, "{what}: {}", second.said);
        assert!(
            second.said.contains(INJECTED),
            "{what}: the error does not name the sync: {}",
            second.said
        );
    }

    let third = run(3, EPOCHS[2], 0);
    assert!(third.well, "{what}: {}", third.said);
    assert_eq!(
        output(dir.path()),
        expected_sink(kind, EPOCHS[2]),
        "{what}: {}",
        second.said
    );
    match file {
        Some(file) if in_time => Some(if file.contains("/q/state") {
            "state"
        } else {
            "checkpoint"
        }),
        _ => None,
    }
}

/// Fails every `step`th sync of a start and its epochs, each in a query of its own.
#[expect(
    clippy::print_stdout,
    reason = "which syncs failed belongs in the test's output"
)]
fn failed_syncs(kind: Kind, step: u64) {
    let dir = new_query();
    let first = process(dir.path(), kind, 1, EPOCHS[0], 0);
    assert!(first.well, "{}", first.said);
    let clean = process(dir.path(), kind, 2, EPOCHS[1], 0);
    assert!(clean.well, "{}", clean.said);
    let syncs: u64 = clean.line(EPOCHS_OVER).unwrap().trim().parse().unwrap();
    let next = AtomicU64::new(0);
    // Each try has its own processes: a few at once.
    let worker = || {
        let mut failed = Vec::new();
        loop {
            let nth = 1 + next.fetch_add(1, Ordering::Relaxed) * step;
            if nth > syncs {
                return failed;
            }
            failed.push(fail(kind, nth));
        }
    };
    let failed: Vec<Option<&str>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4).map(|_| scope.spawn(worker)).collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    });
    let mut files = BTreeMap::<&str, u64>::new();
    for file in &failed {
        *files.entry(file.unwrap_or("after the epochs")).or_default() += 1;
    }
    println!("{kind:?}: {syncs} syncs, one of {step} failed, by file: {files:?}");
    for file in ["state", "checkpoint"] {
        assert!(files.contains_key(file), "{files:?}");
    }
}

#[test]
fn a_count_ends_with_an_error_after_any_failed_sync() {
    failed_syncs(Kind::Count, 1);
}

#[test]
fn a_join_ends_with_an_error_after_any_failed_sync() {
    failed_syncs(Kind::Join, 3);
}
