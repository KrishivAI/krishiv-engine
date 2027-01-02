// SPDX-License-Identifier: Apache-2.0
//! Tests of create-if-absent with read-back (S0 §5.1, design D6): a create whose PUT landed and was
//! retried is its own; another writer's file, or a damaged one, is `CONCURRENT_STREAM_LOG_UPDATE`;
//! an I/O error on the read-back is the store's error, never blamed on a second coordinator.

use std::fmt;
use std::sync::Mutex;

use futures::FutureExt as _;
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::error::ErrorClass;
use object_store::memory::InMemory;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use serde::Serialize;

use super::*;
use crate::checkpoint_file::{self, WriterId};
use crate::log_entry::entry_path;

#[derive(Serialize)]
struct Record {
    epoch: u64,
}

fn file(writer: u8) -> Vec<u8> {
    checkpoint_file::encode("epoch", 1, WriterId([writer; 16]), &Record { epoch: 3 })
        .unwrap_or_default()
}

/// What the next PUT and GET do.
#[derive(Default)]
struct Faults {
    /// The PUT lands, then the caller sees "already exists" (its retry after a 5xx).
    land_then_exists: bool,
    /// The GET fails with a transient error.
    get_fails: bool,
    /// A create overwrites, as on a store that ignores `If-None-Match`.
    ignore_create: bool,
    /// Listings leave out the names that end so, until a GET of one.
    unlisted: Option<&'static str>,
    /// After this many more listings another run writes [`WRITTEN`].
    write_after: Option<usize>,
    /// One after the other: the next listing that has a name ending so leaves out the files of these ends.
    /// They were written while it ran, and it had passed their places.
    passed: Vec<(&'static str, Vec<&'static str>)>,
    /// In each of so many more listings of `log/` another run adds the next entry after it.
    grows: usize,
}

/// What a run writes for a checkpoint, in its order: each file speaks of those before it.
const WRITTEN: [&str; 6] = [
    "generations/7",
    "generations/7.restore",
    "sources/0/7",
    "epochs/7.json",
    "log/00000000000000000007",
    "commits/7",
];

#[derive(Default)]
struct FaultStore {
    inner: InMemory,
    faults: Mutex<Faults>,
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultStore")
    }
}

impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FaultStore")
    }
}

fn generic(message: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultStore",
        source: message.to_owned().into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if self.faults.lock().is_ok_and(|f| f.ignore_create) {
            opts.mode = PutMode::Overwrite;
        }
        let land_then_exists = self
            .faults
            .lock()
            .is_ok_and(|mut f| std::mem::take(&mut f.land_then_exists));
        let r = self.inner.put_opts(location, payload, opts).await;
        if land_then_exists && r.is_ok() {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: "retried PUT".into(),
            });
        }
        r
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if self.faults.lock().is_ok_and(|f| f.get_fails) {
            return Err(generic("503 after retries"));
        }
        if let Ok(mut f) = self.faults.lock()
            && f.unlisted.is_some_and(|n| location.as_ref().ends_with(n))
        {
            f.unlisted = None;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let listed = self.inner.list(prefix);
        if let Ok(mut f) = self.faults.lock()
            && let Some(more) = f.write_after
        {
            f.write_after = more.checked_sub(1).filter(|n| *n > 0);
            if f.write_after.is_none() {
                for rel in WRITTEN {
                    let path = Path::from(format!("ckpt/q1/{rel}"));
                    let put = self
                        .inner
                        .put_opts(&path, "x".into(), PutOptions::default());
                    assert!(put.now_or_never().is_some_and(|put| put.is_ok()));
                }
            }
        }
        let passed = self
            .faults
            .lock()
            .ok()
            .and_then(|f| f.passed.first().cloned());
        let Some((name, passed)) = passed else {
            return listed;
        };
        let all: Vec<_> = listed
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap_or_default();
        let ends = |m: &object_store::Result<ObjectMeta>, end: &str| {
            m.as_ref().is_ok_and(|m| m.location.as_ref().ends_with(end))
        };
        if !all.iter().any(|m| ends(m, name)) {
            return stream::iter(all).boxed();
        }
        if let Ok(mut f) = self.faults.lock() {
            f.passed.remove(0);
        }
        let left = all
            .into_iter()
            .filter(move |m| !passed.iter().any(|end| ends(m, end)));
        stream::iter(left.collect::<Vec<_>>()).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut listed = self.inner.list_with_delimiter(prefix).await?;
        if let Some(log) = prefix.filter(|p| p.as_ref().ends_with(LOG_DIR))
            && self.faults.lock().is_ok_and(|mut f| {
                let grows = f.grows > 0;
                f.grows = f.grows.saturating_sub(1);
                grows
            })
        {
            let next = entry_path(listed.objects.len() as u64);
            let name = next.rsplit('/').next().unwrap_or_default();
            let path = log.clone().join(name);
            self.inner.put(&path, "x".into()).await?;
        }
        if let Some(name) = self.faults.lock().ok().and_then(|f| f.unlisted) {
            listed
                .objects
                .retain(|o| !o.location.as_ref().ends_with(name));
        }
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn root() -> (Arc<FaultStore>, CheckpointRoot) {
    let store = Arc::new(FaultStore::default());
    let root = CheckpointRoot::new(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        Path::from("ckpt/q1"),
    );
    (store, root)
}

/// A root on a store that ignores `If-None-Match`.
pub(crate) fn root_ignoring_create() -> CheckpointRoot {
    let (store, root) = root();
    set(
        &store,
        Faults {
            ignore_create: true,
            ..Faults::default()
        },
    );
    root
}

/// A root whose listings leave out the names ending in `name` from the call of the function on,
/// until someone reads such a file by its name.
pub(crate) fn root_with_a_late_listing(name: &'static str) -> (CheckpointRoot, impl Fn()) {
    let (store, root) = root();
    let hide = move || {
        set(
            &store,
            Faults {
                unlisted: Some(name),
                ..Faults::default()
            },
        );
    };
    (root, hide)
}

/// A root on which another run adds an entry to `log/` in each of the next so many listings of it, from
/// the call of the function with that number on.
pub(crate) fn root_that_grows_when_listed() -> (CheckpointRoot, impl Fn(usize)) {
    let (store, root) = root();
    let grow = move |grows| {
        set(
            &store,
            Faults {
                grows,
                ..Faults::default()
            },
        );
    };
    (root, grow)
}

fn set(store: &FaultStore, f: Faults) {
    if let Ok(mut g) = store.faults.lock() {
        *g = f;
    }
}

#[tokio::test]
async fn a_create_writes_once_and_reads_back() {
    let (_, root) = root();
    assert_eq!(root.get("epochs/3.json").await.ok(), Some(None));
    assert!(root.create("epochs/3.json", file(1)).await.is_ok());
    let read = root.get("epochs/3.json").await.ok().flatten();
    assert_eq!(read.as_deref(), Some(&file(1)[..]));
    // The same bytes again (a coordinator re-running its own create) are its own.
    assert!(root.create("epochs/3.json", file(1)).await.is_ok());
}

#[tokio::test]
async fn a_retried_create_that_landed_is_its_own() {
    let (store, root) = root();
    set(
        &store,
        Faults {
            land_then_exists: true,
            ..Faults::default()
        },
    );
    assert!(root.create("epochs/3.json", file(1)).await.is_ok());
}

#[tokio::test]
async fn another_writers_file_is_a_concurrent_update() {
    let (_, root) = root();
    assert!(root.create("epochs/3.json", file(2)).await.is_ok());
    // Same body, another generation's writer: not ours.
    let e = root.create("epochs/3.json", file(1)).await.err();
    assert_eq!(
        e.as_ref().map(KrishivError::error_class),
        Some(ErrorClass::ConcurrentStreamLogUpdate)
    );
    assert!(e.is_some_and(|e| e.to_string().contains("epochs/3.json")));
}

#[tokio::test]
async fn a_damaged_file_in_the_way_is_a_concurrent_update() {
    let (store, root) = root();
    let mut damaged = file(1);
    if let Some(b) = damaged.last_mut() {
        *b ^= 1;
    }
    let path = Path::from("ckpt/q1/epochs/3.json");
    assert!(store.inner.put(&path, damaged.into()).await.is_ok());
    assert_eq!(
        root.create("epochs/3.json", file(1))
            .await
            .err()
            .map(|e| e.error_class()),
        Some(ErrorClass::ConcurrentStreamLogUpdate)
    );
}

#[tokio::test]
async fn a_failed_read_back_is_the_stores_error() {
    let (store, root) = root();
    set(
        &store,
        Faults {
            land_then_exists: true,
            get_fails: true,
            ..Faults::default()
        },
    );
    let e = root.create("epochs/3.json", file(1)).await.err();
    assert!(
        e.as_ref()
            .is_some_and(|e| e.error_class() != ErrorClass::ConcurrentStreamLogUpdate
                && e.to_string().contains("503")),
        "{e:?}"
    );
}

#[tokio::test]
async fn a_store_that_refuses_a_second_create_passes_the_check() {
    let (store, root) = root();
    assert!(root.require_exclusive_create().await.is_ok());
    // A first create that landed on a retry is a create too.
    set(
        &store,
        Faults {
            land_then_exists: true,
            ..Faults::default()
        },
    );
    assert!(root.require_exclusive_create().await.is_ok());
    assert_eq!(
        root.list("").await.unwrap_or_default(),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn a_store_that_ignores_the_condition_is_refused() {
    let (store, root) = root();
    set(
        &store,
        Faults {
            ignore_create: true,
            ..Faults::default()
        },
    );
    let e = root.require_exclusive_create().await.err();
    assert!(
        e.as_ref().is_some_and(|e| e.error_class()
            == ErrorClass::KrishivObjectStoreCreateNotExclusive
            && e.to_string().contains("ckpt/q1")),
        "{e:?}"
    );
    assert_eq!(
        root.list("").await.unwrap_or_default(),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn the_coordinators_store_puts_once_and_reads_back() {
    let (_, root) = root();
    let store: &dyn CheckpointStore = &root;
    let first = store.put_if_absent("epochs/3.json", b"a").await;
    assert_eq!(first.ok(), Some(PutOutcome::Written));
    let second = store.put_if_absent("epochs/3.json", b"b").await;
    assert_eq!(second.ok(), Some(PutOutcome::Exists));
    let read = store.read("epochs/3.json").await;
    assert_eq!(read.ok(), Some(Some(b"a".to_vec())));
    let absent = store.read("epochs/4.json").await;
    assert_eq!(absent.ok(), Some(None));
}

#[tokio::test]
async fn the_coordinators_store_lists_by_text_prefix_and_deletes() {
    let (_, root) = root();
    let store: &dyn CheckpointStore = &root;
    for path in [
        "epochs/3.json",
        "epochs/3.cut.json",
        "epochs/12.json",
        "manifests/3",
    ] {
        assert!(store.put_if_absent(path, b"x").await.is_ok());
    }
    let listed = |prefix| async move { store.list(prefix).await.unwrap_or_default() };
    assert_eq!(
        listed("epochs/").await,
        ["epochs/12.json", "epochs/3.cut.json", "epochs/3.json"]
    );
    assert_eq!(
        listed("epochs/3").await,
        ["epochs/3.cut.json", "epochs/3.json"]
    );
    assert_eq!(listed("").await.len(), 4);
    assert!(store.delete("epochs/3.json").await.is_ok());
    assert!(
        store.delete("epochs/3.json").await.is_ok(),
        "absent is no error"
    );
    assert_eq!(listed("epochs/3").await, ["epochs/3.cut.json"]);
}

#[tokio::test]
async fn a_taken_name_is_told_from_an_own_create_and_from_an_error() {
    let (store, root) = root();
    assert_eq!(
        root.create_if_free("log/1.json", file(1)).await.ok(),
        Some(true)
    );
    assert_eq!(
        root.create_if_free("log/1.json", file(1)).await.ok(),
        Some(true)
    );
    assert_eq!(
        root.create_if_free("log/1.json", file(2)).await.ok(),
        Some(false)
    );
    let read = root.get("log/1.json").await.ok().flatten();
    assert_eq!(read.as_deref(), Some(&file(1)[..]));

    // Whose file it is stays unknown when the read-back fails: an error, not "taken".
    set(
        &store,
        Faults {
            get_fails: true,
            ..Faults::default()
        },
    );
    assert!(root.create_if_free("log/1.json", file(2)).await.is_err());
}

#[tokio::test]
async fn a_delete_of_a_missing_file_is_no_error() {
    let (_, root) = root();
    assert!(root.create("log-hints/1", Vec::new()).await.is_ok());
    assert!(root.delete("log-hints/1").await.is_ok());
    assert_eq!(root.get("log-hints/1").await.ok(), Some(None));
    assert!(root.delete("log-hints/1").await.is_ok());
}

#[tokio::test]
async fn a_list_after_a_name_leaves_out_that_name_and_other_directories() {
    let (_, root) = root();
    for name in ["log/1", "log/2", "log/3", "log-hints/9", "logs/9"] {
        assert!(root.create(name, Vec::new()).await.is_ok());
    }
    let mut names = root.list_after("log", "1").await.unwrap_or_default();
    names.sort();
    assert_eq!(names, ["2", "3"]);
}

/// A disk whose found files need a sync, which always works. It notes them in the order of their syncs.
#[derive(Debug, Default)]
struct Disk(Mutex<Vec<String>>);

impl Disk {
    fn note(&self, files: &[Path]) -> BoxFuture<'_, object_store::Result<()>> {
        let files = files.iter().map(Path::to_string);
        self.0.lock().unwrap().extend(files);
        Box::pin(std::future::ready(Ok(())))
    }
}

impl SyncFound for Disk {
    fn sync_found<'a>(&'a self, file: &'a Path) -> BoxFuture<'a, object_store::Result<()>> {
        self.note(std::slice::from_ref(file))
    }

    fn sync_all(&self, files: Vec<Path>, _: Vec<Path>) -> BoxFuture<'_, object_store::Result<()>> {
        self.note(&files)
    }
}

/// A run that writes a source's entry and the files that speak of it between two of the lists: none of
/// them is found without those it speaks of, and those come first.
#[tokio::test]
async fn a_found_file_comes_after_those_it_speaks_of() {
    // An empty directory is listed once, so the files come after each of the lists in turn.
    for lists in 1..=DIRS.len() {
        let (store, root) = root();
        let root = root.with_sync(Arc::new(Disk::default()));
        let f = Faults {
            write_after: Some(lists),
            ..Faults::default()
        };
        set(&store, f);
        let found = root.found().await.unwrap();
        let names: Vec<&str> = found.iter().map(|f| f.rel.as_str()).collect();
        assert!(
            WRITTEN.starts_with(&names),
            "after {lists} lists: {names:?}"
        );
        let again = root.found().await.unwrap();
        let names: Vec<&str> = again.iter().map(|f| f.rel.as_str()).collect();
        assert_eq!(names, WRITTEN, "after {lists} lists");
    }
}

/// A file that came after the start's sync is read: it may speak of any file before it, so none of those
/// is synced after it.
#[tokio::test]
async fn a_file_that_is_read_is_synced_after_those_it_speaks_of() {
    for (at, rel) in WRITTEN.iter().enumerate() {
        let (_, root) = root();
        let disk = Arc::new(Disk::default());
        let root = root.with_sync(Arc::clone(&disk) as _);
        root.sync_all_found(Vec::new(), false).await.unwrap();
        // Another run: this root does not know its files.
        let other = CheckpointRoot::new(Arc::clone(&root.store), root.root.clone());
        for rel in WRITTEN.iter().chain(&["metadata", "epochs/10.json"]) {
            other.create(rel, b"x".to_vec()).await.unwrap();
        }
        assert!(root.get(rel).await.unwrap().is_some());
        let mut want = vec!["metadata"];
        want.extend(&WRITTEN[..=at]);
        if at > 3 {
            want.insert(5, "epochs/10.json");
        }
        let want: Vec<String> = want.iter().map(|rel| format!("ckpt/q1/{rel}")).collect();
        assert_eq!(*disk.0.lock().unwrap(), want, "{rel}");
        // Known from now on.
        assert!(root.get(rel).await.unwrap().is_some());
        assert_eq!(disk.0.lock().unwrap().len(), want.len(), "{rel}");
    }
}

/// A listing that has a file but not one written before it, which came into a place it had passed: the
/// file is not found, and so not synced, without the other one.
#[tokio::test]
async fn a_listing_that_passed_an_earlier_file_does_not_leave_it_out() {
    for (later, earlier) in [
        ("epochs/8.json", "epochs/7.json"),
        ("epochs/10.json", "epochs/9.cut.json"),
        ("sources/0/10", "sources/0/9"),
        ("generations/7.restore", "generations/7"),
        ("generations/7.end", "generations/7.restore"),
        (
            "log/00000000000000000008.json",
            "log/00000000000000000007.json",
        ),
    ] {
        for synced in [false, true] {
            let (store, root) = root();
            let disk = Arc::new(Disk::default());
            let root = root.with_sync(Arc::clone(&disk) as _);
            if synced {
                root.sync_all_found(Vec::new(), false).await.unwrap();
            }
            let other = CheckpointRoot::new(Arc::clone(&root.store), root.root.clone());
            for rel in [earlier, later] {
                other.create(rel, b"x".to_vec()).await.unwrap();
            }
            let f = Faults {
                passed: vec![(later, vec![earlier])],
                ..Faults::default()
            };
            set(&store, f);
            let found = root.found().await.unwrap();
            let names: Vec<&str> = found.iter().map(|f| f.rel.as_str()).collect();
            assert_eq!(names, [earlier, later], "synced {synced}");
        }
    }
}

/// A file that only the second listing has is left out when none of the first comes after it in its own
/// directory: what was written before it may be missing in that listing too.
#[tokio::test]
async fn a_file_that_comes_after_the_first_listing_is_left_for_the_next() {
    let (store, root) = root();
    let root = root.with_sync(Arc::new(Disk::default()));
    for rel in ["sources/0/9", "sources/1/7", "sources/1/8"] {
        root.create(rel, b"x".to_vec()).await.unwrap();
    }
    let f = Faults {
        passed: vec![("sources/0/9", vec!["sources/1/7", "sources/1/8"])],
        ..Faults::default()
    };
    set(&store, f);
    for want in [
        &["sources/0/9"][..],
        &["sources/0/9", "sources/1/7", "sources/1/8"],
    ] {
        let found = root.found().await.unwrap();
        let names: Vec<&str> = found.iter().map(|f| f.rel.as_str()).collect();
        assert_eq!(names, want);
    }
}

/// Another run, slower than the first, writes two files while the second listing runs, which has the later
/// one only. Its place is before a file of the first listing, but its own record is missing: the directory
/// is listed once more, and both are found in their order.
#[tokio::test]
async fn a_slower_runs_file_is_not_found_without_the_one_before_it() {
    for slow in [
        ["generations/0", "generations/0.end"],
        ["epochs/8.json", "epochs/8.cut.json"],
    ] {
        let [record, later] = slow;
        let newest = if later.starts_with("epochs") {
            "epochs/9.json"
        } else {
            "generations/1"
        };
        let (store, root) = root();
        let root = root.with_sync(Arc::new(Disk::default()));
        let other = CheckpointRoot::new(Arc::clone(&root.store), root.root.clone());
        for rel in [newest, record, later] {
            other.create(rel, b"x".to_vec()).await.unwrap();
        }
        let f = Faults {
            passed: vec![(newest, vec![record, later]), (newest, vec![record])],
            ..Faults::default()
        };
        set(&store, f);
        let found = root.found().await.unwrap();
        let names: Vec<&str> = found.iter().map(|f| f.rel.as_str()).collect();
        assert_eq!(names, [record, later, newest]);
    }
}
