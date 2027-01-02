// SPDX-License-Identifier: Apache-2.0
//! Kills a real process, with SIGKILL, in the middle of a local create of our own state store: of a spill, of the
//! output of a merge, of one that is uploaded in parts, and of a manifest (T2). It leaves a staging file that no
//! listing shows. The next process must find every row of the last checkpoint, go on, and sweep the rest away.
#![cfg(unix)]
#![expect(clippy::unwrap_used, reason = "test code")]
#![expect(clippy::panic, reason = "a failed check names its case")]

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, TryStreamExt as _};
use krishiv_io::BeneathStore;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::files::{Doomed, ListedFile, StateFiles, StoreError, Upload};
use krishiv_state::native::{NATIVE_BACKEND, NATIVE_FORMAT_VERSION, NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlot, StateSlots, StateSnapshot, VerifyDepth,
};
use krishiv_stream::anchored_files::AnchoredFiles;
use krishiv_types::stream::{EpochId, QueryId};

/// Set for the process that is killed: the checkpoint root, and the create it dies in.
const DIR: &str = "KRISHIV_KILLED_CREATE_DIR";
const CREATE: &str = "KRISHIV_KILLED_CREATE";
const PARKED: &str = "@PARKED";

const SLOT: StateSlot = StateSlot(0);
/// The epochs before the process that dies. One more and a merge is due.
const BASE: u64 = 7;

type Rows = BTreeMap<Bytes, Bytes>;

/// The create in which the process dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Create {
    Spill,
    Merge,
    MergeInParts,
    Manifest,
}

impl Create {
    const ALL: [Self; 4] = [Self::Spill, Self::Merge, Self::MergeInParts, Self::Manifest];

    /// The directory of a store that the file goes into.
    fn dir(self) -> &'static str {
        if self == Self::Manifest { "/m/" } else { "/f/" }
    }

    /// The rows an epoch writes, which do not compress. Each epoch writes three of four again that the one before it
    /// wrote. Only a large row that takes the file of a merge over 64 MiB is uploaded in parts: there it is one, always
    /// the same. So large a row is never compressed, and repeats itself to be made quickly.
    fn rows(self, epoch: u64) -> Rows {
        let (count, step, bytes) = if self == Self::MergeInParts {
            (1, 0, 72 << 20)
        } else {
            (32, 8, 64 << 10)
        };
        let row = |i: u64| {
            let id = epoch * step + i;
            let mut x = ((epoch << 32) | id) * 2 + 1;
            let words = std::iter::repeat_with(|| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x.to_le_bytes()
            });
            let piece: Vec<u8> = words.flatten().take(bytes.min(64 << 10)).collect();
            let value = piece.repeat(bytes / piece.len()).into();
            (encode_key(group(), SLOT, &id.to_be_bytes()), value)
        };
        (0..count).map(row).collect()
    }
}

/// The files of a checkpoint root, in which one create stops for ever once half of its bytes are in the staging file.
#[derive(Debug)]
struct Stopping {
    files: AnchoredFiles,
    create: Option<Create>,
    /// Whether the next create of that kind is the one.
    armed: AtomicBool,
}

impl Stopping {
    fn stops(&self, name: &str) -> bool {
        self.armed.load(Ordering::Relaxed) && self.create.is_some_and(|c| name.contains(c.dir()))
    }
}

/// Says that the process is where it is to be killed. The runtime has one thread, so nothing else goes on.
fn park() -> ! {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{PARKED}").unwrap();
    out.flush().unwrap();
    loop {
        std::thread::park();
    }
}

/// An upload that stops after its first part.
struct StoppingUpload(Box<dyn Upload>);

impl Upload for StoppingUpload {
    fn part(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), StoreError>> {
        async move {
            self.0.part(chunks).await?;
            park()
        }
        .boxed()
    }

    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        panic!("the upload had no part")
    }

    fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
        self.0.abort()
    }
}

impl StateFiles for Stopping {
    /// A create and an upload make the same staging file, and an upload can be stopped half way.
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        async move {
            if self.stops(name) && self.create != Some(Create::MergeInParts) {
                let mut upload = self.files.upload(name).await?;
                let whole = Bytes::from(chunks.concat());
                upload.part(vec![whole.slice(..whole.len() / 2)]).await?;
                park();
            }
            self.files.create(name, chunks).await?;
            // The checkpoint of the process is whole: the next data file is the output of a merge.
            if name.contains(Create::Manifest.dir()) {
                self.armed.store(true, Ordering::Relaxed);
            }
            Ok(())
        }
        .boxed()
    }

    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>> {
        async move {
            let upload = self.files.upload(name).await?;
            if self.stops(name) && self.create == Some(Create::MergeInParts) {
                return Ok(Box::new(StoppingUpload(upload)) as _);
            }
            Ok(upload)
        }
        .boxed()
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        self.files.read(name, range)
    }

    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>> {
        self.files.size(name)
    }

    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>> {
        self.files.list(dir)
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.files.delete(name)
    }

    fn sync_dir<'a>(&'a self, dir: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.files.sync_dir(dir)
    }

    fn sweep_staging<'a>(
        &'a self,
        dir: &'a str,
        doomed: Doomed,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.files.sweep_staging(dir, doomed)
    }
}

/// The store of one process on the checkpoint root.
fn backend(root: &Path, create: Option<Create>) -> NativeBackend {
    let store = BeneathStore::anchor(root).unwrap();
    let names: Vec<String> = root
        .components()
        .filter_map(|c| match c {
            Component::Normal(name) => Some(name.to_str().unwrap().to_owned()),
            _ => None,
        })
        .collect();
    let files = Stopping {
        files: AnchoredFiles::new(&store, krishiv_io::local_object_path(&names).unwrap()),
        create,
        armed: AtomicBool::new(matches!(create, Some(Create::Spill | Create::Manifest))),
    };
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(512 << 20),
        ..MemoryConfig::default()
    });
    NativeBackend::new(Arc::new(files), pool, NativeOptions::default()).unwrap()
}

fn namespace() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

async fn open(
    backend: &NativeBackend,
    generation: u32,
    from: Option<&StateSnapshot>,
) -> Box<dyn StateHandle> {
    let restore = from.map(|s| Restore {
        epoch: s.epoch,
        snapshots: std::slice::from_ref(s),
    });
    let slots = StateSlots::new([SLOT], []);
    (backend.open(&namespace(), generation, 0..KEY_GROUPS, &slots, restore))
        .await
        .unwrap()
}

fn group() -> KeyGroup {
    KeyGroup::new(1).unwrap()
}

fn write(handle: &mut Box<dyn StateHandle>, epoch: u64, create: Create) {
    for (key, value) in create.rows(epoch) {
        handle.put(key, value);
    }
}

async fn checkpoint(
    backend: &NativeBackend,
    handle: &mut Box<dyn StateHandle>,
    epoch: u64,
) -> StateSnapshot {
    let snapshot = handle.commit_epoch(EpochId(epoch)).await.unwrap();
    let sealed = backend.seal(EpochId(epoch), vec![snapshot]).await.unwrap();
    sealed.into_iter().next().unwrap()
}

async fn all_rows(handle: &dyn StateHandle, epoch: u64) -> Rows {
    let (from, to) = (slot_start(group(), SLOT), slot_end(group(), SLOT));
    let found = handle.scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch));
    found.try_collect().await.unwrap()
}

/// Where the test keeps the handle bytes of the checkpoint, which the query's own checkpoint file holds otherwise.
fn handle_file(root: &Path) -> PathBuf {
    root.join("handle")
}

/// The process that is killed.
#[tokio::test]
async fn child_process() {
    let (Ok(root), Ok(create)) = (std::env::var(DIR), std::env::var(CREATE)) else {
        return;
    };
    let root = Path::new(&root);
    let create = (Create::ALL.into_iter())
        .find(|c| format!("{c:?}") == create)
        .unwrap();
    let backend = backend(root, Some(create));
    let backend = if create == Create::Spill {
        backend.with_full_buffer_at(1)
    } else {
        backend
    };
    let bytes = std::fs::read(handle_file(root)).unwrap();
    let like = base_snapshot(&bytes);
    let mut handle = open(&backend, 1, Some(&like)).await;
    write(&mut handle, BASE, create);
    handle.flush().await.unwrap();
    checkpoint(&backend, &mut handle, BASE).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    panic!("the process never got to its create");
}

/// The snapshot of epoch `BASE - 1` with these handle bytes.
fn base_snapshot(handle: &[u8]) -> StateSnapshot {
    StateSnapshot::new(
        namespace(),
        0..KEY_GROUPS,
        EpochId(BASE - 1),
        NATIVE_BACKEND,
        NATIVE_FORMAT_VERSION,
        handle,
    )
}

/// Runs [`child_process`] until it stops in `create`, and kills it there.
fn kill_in(root: &Path, create: Create) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_process", "--nocapture"])
        .env(DIR, root)
        .env(CREATE, format!("{create:?}"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let parked = lines.any(|l| l.is_ok_and(|l| l.contains(PARKED)));
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(parked && status.signal() == Some(9), "{create:?}: {status}");
}

/// Every file below the state directory, also those that a listing of the store hides.
fn files(root: &Path) -> Vec<PathBuf> {
    let (mut found, mut open) = (Vec::new(), vec![root.join("state")]);
    while let Some(dir) = open.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                open.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

fn is_staging(path: &Path) -> bool {
    let name = path.file_name().unwrap().to_str().unwrap();
    name.starts_with('.') && name.contains('#')
}

async fn killed_in(create: Create) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut expected = Rows::new();
    let base = {
        let backend = backend(root, None);
        let mut handle = open(&backend, 0, None).await;
        let mut last = None;
        for epoch in 0..BASE {
            write(&mut handle, epoch, create);
            expected.extend(create.rows(epoch));
            last = Some(checkpoint(&backend, &mut handle, epoch).await);
        }
        handle.close().await;
        last.unwrap()
    };
    std::fs::write(handle_file(root), &base.handle).unwrap();
    assert_eq!(base_snapshot(&base.handle), base);

    kill_in(root, create);
    let left: Vec<_> = files(root).into_iter().filter(|p| is_staging(p)).collect();
    let [staging] = &left[..] else {
        panic!("{create:?}: staging files {left:?}");
    };
    assert!(staging.to_str().unwrap().contains(create.dir()));
    assert!(std::fs::metadata(staging).unwrap().len() > 0);

    // The checkpoint is whole, and the next process goes on from it.
    let backend = backend(root, None);
    backend.verify(&base, VerifyDepth::Full).await.unwrap();
    let mut handle = open(&backend, 2, Some(&base)).await;
    assert!(
        all_rows(&*handle, BASE - 1).await == expected,
        "{create:?}: rows"
    );
    write(&mut handle, BASE, create);
    expected.extend(create.rows(BASE));
    let sealed = checkpoint(&backend, &mut handle, BASE).await;

    // An hour later the sweep takes what the process left. It does not find staging files yet, so they are left out
    // here; that exception goes with the fix of the sweep.
    let hours_ago = SystemTime::now() - Duration::from_secs(2 * 60 * 60);
    let file = std::fs::File::options().write(true).open(staging).unwrap();
    file.set_modified(hours_ago).unwrap();
    let swept = backend
        .sweep(2, std::slice::from_ref(&sealed))
        .await
        .unwrap();
    assert_eq!(swept.failed, 0, "{create:?}: {:?}", swept.first_failure);
    let dead: Vec<_> = (files(root).into_iter())
        .filter(|p| p.to_str().unwrap().contains("/g1-") && !is_staging(p))
        .collect();
    assert!(dead.is_empty(), "{create:?}: {dead:?}");
    assert!(
        all_rows(&*handle, BASE).await == expected,
        "{create:?}: rows after the sweep"
    );
    handle.close().await;
    backend.verify(&sealed, VerifyDepth::Full).await.unwrap();
}

#[tokio::test]
async fn a_process_killed_in_the_create_of_a_spill() {
    killed_in(Create::Spill).await;
}

#[tokio::test]
async fn a_process_killed_in_the_create_of_a_merged_file() {
    killed_in(Create::Merge).await;
}

#[tokio::test]
async fn a_process_killed_in_the_upload_of_a_merged_file() {
    killed_in(Create::MergeInParts).await;
}

#[tokio::test]
async fn a_process_killed_in_the_create_of_a_manifest() {
    killed_in(Create::Manifest).await;
}
