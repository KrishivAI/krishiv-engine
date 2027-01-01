// SPDX-License-Identifier: Apache-2.0
//! A local disk that can lose its power: a real directory, and next to it what of it a power loss leaves.
//!
//! The anchored store calls [`Disk::seen`] before each sync. A synced file keeps the bytes it had then; a synced
//! directory keeps the names it had then, also those deleted later. [`Disk::lose_power`] puts the directory back to
//! that: a name whose file was never synced is an empty file, a name that no sync of its directory saw is gone. This
//! is the worst a file system may do; a real one often keeps more.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, Metadata};
use std::io;
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_io::{BeneathStore, SyncFailed};
use krishiv_state::SyncFile;
use object_store::ObjectStore;
use object_store::path::Path;
use tempfile::TempDir;
use tokio::sync::Notify;

/// The inode, and its time of birth: numbers are used again.
type Id = (u64, Option<SystemTime>);

fn id(of: &Metadata) -> Id {
    (of.ino(), of.created().ok())
}

#[derive(Debug, Default)]
struct Durable {
    files: HashMap<Id, Vec<u8>>,
    /// The names of a directory; `true` for a directory.
    dirs: HashMap<Id, BTreeMap<PathBuf, (Id, bool)>>,
    /// Syncs until one fails.
    fail_in: Option<u64>,
    failed: bool,
    failed_at: String,
    /// All syncs asked for since the last power loss.
    syncs: u64,
    /// Syncs until the power fails.
    cut_in: Option<u64>,
    /// No power: nothing reaches the disk any more.
    cut: bool,
}

/// As `StateSync` and `SyncFound for BeneathStore` in krishiv-stream.
#[derive(Debug)]
struct Sync {
    store: BeneathStore,
    knows_final: bool,
}

impl SyncFile for Sync {
    fn sync_file<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, object_store::Result<()>> {
        self.store.sync_file(path).boxed()
    }

    fn is_final(&self, e: &object_store::Error) -> bool {
        let mut next: Option<&(dyn std::error::Error + 'static)> = Some(e);
        while let Some(e) = next {
            if e.is::<SyncFailed>() {
                return self.knows_final;
            }
            next = e.source();
        }
        false
    }
}

#[derive(Debug)]
pub(crate) struct Disk {
    latest: Mutex<Option<BeneathStore>>,
    knows_final: AtomicBool,
    _tmp: TempDir,
    base: PathBuf,
    durable: Mutex<Durable>,
    trusts_directories: AtomicBool,
    power: Arc<Notify>,
}

fn names(dir: &FsPath) -> io::Result<BTreeMap<PathBuf, (Id, bool)>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        // A staging file may go away meanwhile.
        if let Ok(of) = entry.metadata() {
            out.insert(PathBuf::from(entry.file_name()), (id(&of), of.is_dir()));
        }
    }
    Ok(out)
}

impl Disk {
    pub(crate) fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let base = tmp.path().canonicalize().unwrap_or_else(|e| panic!("{e}"));
        let base = base.join("base");
        fs::create_dir(&base).unwrap_or_else(|e| panic!("{e}"));
        Self {
            latest: Mutex::default(),
            knows_final: AtomicBool::new(true),
            _tmp: tmp,
            base,
            durable: Mutex::default(),
            trusts_directories: AtomicBool::new(false),
            power: Arc::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Durable> {
        self.durable.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The object path of `rel` on this disk.
    pub(crate) fn path(&self, rel: &str) -> Path {
        Path::from_absolute_path(self.base.join(rel)).unwrap_or_else(|e| panic!("{e}"))
    }

    /// The durable store of a new process for the root `rel`. As a start does, it first syncs the directories down to
    /// its anchor: a process before may have made them and died.
    pub(crate) fn connect(
        self: &Arc<Self>,
        rel: &str,
    ) -> object_store::Result<Arc<dyn ObjectStore>> {
        let store = BeneathStore::anchor(&self.base.join(rel)).unwrap_or_else(|e| panic!("{e}"));
        // `latest` keeps the store, so the store must not keep this disk: its directory would never go.
        let disk = Arc::downgrade(self);
        let store = store
            .durable()
            .with_sync_hook(move |file| disk.upgrade().map_or(Ok(()), |disk| disk.seen(file)));
        *self.latest.lock().unwrap_or_else(PoisonError::into_inner) = Some(store.clone());
        if self.trusts_directories.load(Ordering::Relaxed) {
            return Ok(Arc::new(store));
        }
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        let runtime = runtime.unwrap_or_else(|e| panic!("runtime: {e}"));
        runtime.block_on(store.sync_above())?;
        Ok(Arc::new(store))
    }

    /// What syncs the files that the last client finds.
    pub(crate) fn sync(&self) -> Arc<dyn SyncFile> {
        let latest = self.latest.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::new(Sync {
            store: latest.clone().unwrap_or_else(|| panic!("no client")),
            knows_final: self.knows_final.load(Ordering::Relaxed),
        })
    }

    /// Whether the store is told that a failed sync stays.
    pub(crate) fn set_final(&self, knows: bool) {
        self.knows_final.store(knows, Ordering::Relaxed);
    }

    /// The file whose sync failed.
    pub(crate) fn failed_at(&self) -> String {
        self.lock().failed_at.clone()
    }

    /// A control: from now on a start does not sync the directories that it finds above its anchor.
    pub(crate) fn trust_directories(&self) {
        self.trusts_directories.store(true, Ordering::Relaxed);
    }

    /// The `nth` sync from now on fails, from 1.
    pub(crate) fn fail_sync(&self, nth: u64) {
        let mut durable = self.lock();
        durable.fail_in = Some(nth);
        durable.failed = false;
    }

    /// Whether the sync of [`Self::fail_sync`] has come and failed.
    pub(crate) fn sync_failed(&self) -> bool {
        self.lock().failed
    }

    /// The power fails right before the `nth` sync from now on, from 1: in the middle of the request that asked for it.
    pub(crate) fn cut_power(&self, nth: u64) {
        self.lock().cut_in = Some(nth);
    }

    /// Whether the power of [`Self::cut_power`] has failed.
    pub(crate) fn is_cut(&self) -> bool {
        self.lock().cut
    }

    /// Is told when the power fails.
    pub(crate) fn power(&self) -> Arc<Notify> {
        Arc::clone(&self.power)
    }

    /// The syncs asked for since the last power loss.
    pub(crate) fn syncs(&self) -> u64 {
        self.lock().syncs
    }

    fn seen(&self, file: &File) -> io::Result<()> {
        let mut durable = self.lock();
        durable.syncs += 1;
        if let Some(left) = &mut durable.cut_in {
            *left -= 1;
            if *left == 0 {
                durable.cut_in = None;
                durable.cut = true;
                self.power.notify_one();
            }
        }
        if durable.cut {
            return Err(io::Error::other("injected: no power"));
        }
        if let Some(left) = &mut durable.fail_in {
            *left -= 1;
            if *left == 0 {
                durable.fail_in = None;
                durable.failed = true;
                let name = fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
                let name = name.strip_prefix(&self.base).unwrap_or(&name);
                durable.failed_at = name.display().to_string();
                return Err(io::Error::other("injected: the sync failed"));
            }
        }
        let of = file.metadata()?;
        // The file may be open for writes only, and may have no name yet.
        let open = PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
        if of.is_dir() {
            let found = names(&open)?;
            durable.dirs.insert(id(&of), found);
        } else {
            durable.files.insert(id(&of), fs::read(&open)?);
        }
        Ok(())
    }

    /// Leaves on the disk only what was synced. How many files and directories went or became empty.
    pub(crate) fn lose_power(&self) -> usize {
        let mut durable = self.lock();
        let count = |dir: &FsPath| tree(dir).unwrap_or_else(|e| panic!("{e}"));
        let before = count(&self.base);
        let after = self.base.with_file_name("after");
        let anchor = fs::metadata(&self.base).unwrap_or_else(|e| panic!("{e}"));
        restore(&durable, id(&anchor), &after).unwrap_or_else(|e| panic!("{e}"));
        fs::remove_dir_all(&self.base).unwrap_or_else(|e| panic!("{e}"));
        fs::rename(&after, &self.base).unwrap_or_else(|e| panic!("{e}"));
        // All that is there now is on disk.
        *durable = Durable::default();
        adopt(&mut durable, &self.base).unwrap_or_else(|e| panic!("{e}"));
        let left = count(&self.base);
        before
            .iter()
            .filter(|(path, size)| left.get(*path) != Some(*size))
            .count()
    }
}

/// Every name below `dir` with the size of its file.
fn tree(dir: &FsPath) -> io::Result<BTreeMap<PathBuf, u64>> {
    let mut out = BTreeMap::new();
    for (name, (_, is_dir)) in names(dir)? {
        if is_dir {
            for (below, size) in tree(&dir.join(&name))? {
                out.insert(name.join(below), size);
            }
            out.insert(name, 0);
        } else {
            let size = fs::metadata(dir.join(&name))?.len();
            out.insert(name, size);
        }
    }
    Ok(out)
}

fn restore(durable: &Durable, dir: Id, to: &FsPath) -> io::Result<()> {
    fs::create_dir(to)?;
    for (name, (of, is_dir)) in durable.dirs.get(&dir).into_iter().flatten() {
        if *is_dir {
            restore(durable, *of, &to.join(name))?;
        } else {
            let bytes = durable.files.get(of).map_or(&[][..], Vec::as_slice);
            fs::write(to.join(name), bytes)?;
        }
    }
    Ok(())
}

fn adopt(durable: &mut Durable, dir: &FsPath) -> io::Result<()> {
    let found = names(dir)?;
    for (name, (of, is_dir)) in &found {
        if *is_dir {
            adopt(durable, &dir.join(name))?;
        } else {
            durable.files.insert(*of, fs::read(dir.join(name))?);
        }
    }
    durable.dirs.insert(id(&fs::metadata(dir)?), found);
    Ok(())
}
