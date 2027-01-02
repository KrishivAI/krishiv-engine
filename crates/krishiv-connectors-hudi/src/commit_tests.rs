// SPDX-License-Identifier: Apache-2.0
//! Writers that stall, fail or are cancelled in the middle of a commit, with real commits of the library on
//! a store that holds or fails one request.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use hudi_core::table::ReadOptions;
use hudi_core::table::builder::TableBuilder;
use krishiv_common::error::KrishivError;
use krishiv_io::{IoConfig, IoContext, IoScheduler, StoreId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as StoreResult,
};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::error::internal;
use crate::lock::{Cancelled, TableLock, Times};
use crate::sink::{Change, Job};
use crate::store::IoStore;
use crate::target::{Place, WriteTasks};
use crate::write_options::HudiWriteOptions;

type Matches = fn(&str) -> bool;

/// Where a held put waits.
#[derive(Clone, Copy, PartialEq)]
enum Wait {
    Before,
    /// The store does the put first, and only its answer waits.
    Answer,
    /// The store does the put, its answer is lost, and the client waits before it asks again.
    Again,
}

/// The next put of a file that matches waits.
struct Gate {
    matches: Matches,
    at: Wait,
    reached: oneshot::Sender<()>,
    go: oneshot::Receiver<()>,
}

/// What happens to puts of files that match, until it is taken away.
#[derive(Clone, Copy)]
enum Fail {
    /// The store does not get them.
    Lost(Matches),
    /// The store gets them, and its answer is lost.
    Unanswered(Matches),
    /// As `Unanswered` for one put; the client asks again and gets the second answer.
    UnansweredOnce(Matches),
}

/// A store in memory whose puts can be held and can fail.
#[derive(Default)]
struct Held {
    inner: InMemory,
    gate: Mutex<Option<Gate>>,
    fail: Mutex<Option<Fail>>,
    /// Lists fail.
    no_lists: AtomicBool,
}

impl Held {
    /// Holds the next put of a file that `matches`: resolves when it has come, and lets it go on.
    fn hold(&self, matches: Matches) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.gate(matches, Wait::Before)
    }

    /// As [`Self::hold`], for the answer to the put.
    fn hold_answer(&self, matches: Matches) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.gate(matches, Wait::Answer)
    }

    /// As [`Self::hold`], for the second attempt at a put whose first answer is lost.
    fn hold_again(&self, matches: Matches) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.gate(matches, Wait::Again)
    }

    fn gate(&self, matches: Matches, at: Wait) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, came) = oneshot::channel();
        let (let_go, go) = oneshot::channel();
        *self.gate.lock().unwrap() = Some(Gate {
            matches,
            at,
            reached,
            go,
        });
        (came, let_go)
    }
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Held")
    }
}

impl fmt::Display for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Held")
    }
}

fn no_answer() -> StoreError {
    StoreError::Generic {
        store: "Held",
        source: "the test fails this put".into(),
    }
}

#[async_trait]
impl ObjectStore for Held {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreResult<PutResult> {
        let mut gate = self
            .gate
            .lock()
            .unwrap()
            .take_if(|gate| (gate.matches)(path.as_ref()));
        if let Some(gate) = gate.take_if(|gate| gate.at != Wait::Before) {
            let first = (payload.clone(), options.clone());
            let done = self.inner.put_opts(path, first.0, first.1).await;
            let _ = gate.reached.send(());
            let _ = gate.go.await;
            return match gate.at {
                Wait::Again => self.inner.put_opts(path, payload, options).await,
                _ => done,
            };
        }
        if let Some(gate) = gate {
            let _ = gate.reached.send(());
            let _ = gate.go.await;
        }
        let fail = *self.fail.lock().unwrap();
        match fail {
            Some(Fail::Lost(matches)) if matches(path.as_ref()) => Err(no_answer()),
            Some(Fail::Unanswered(matches)) if matches(path.as_ref()) => {
                let _ = self.inner.put_opts(path, payload, options).await;
                Err(no_answer())
            }
            Some(Fail::UnansweredOnce(matches)) if matches(path.as_ref()) => {
                *self.fail.lock().unwrap() = None;
                let first = (payload.clone(), options.clone());
                let _ = self.inner.put_opts(path, first.0, first.1).await;
                self.inner.put_opts(path, payload, options).await
            }
            _ => self.inner.put_opts(path, payload, options).await,
        }
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        if self.no_lists.load(Ordering::SeqCst) {
            return futures::stream::once(async { Err(no_answer()) }).boxed();
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        if self.no_lists.load(Ordering::SeqCst) {
            return Err(no_answer());
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The file with which a writer prepares its commit, before the lock decides it.
fn prepared(path: &str) -> bool {
    path.contains("/.krishiv_lock/commit-")
}

/// A number of the lock.
fn number(path: &str) -> bool {
    path.contains("/.krishiv_lock/") && !prepared(path)
}

fn is_commit(path: &str) -> bool {
    path.ends_with("commit")
}

/// The completion in the metadata table, the first file of a decided commit.
fn metadata_completion(path: &str) -> bool {
    path.contains("/metadata/.hoodie/timeline/") && is_commit(path)
}

/// The completion in the table, the last file of a decided commit.
fn completion(path: &str) -> bool {
    path.starts_with("t/.hoodie/timeline/") && is_commit(path)
}

fn data_file(path: &str) -> bool {
    !path.contains("/.hoodie/")
}

struct Lake {
    store: Arc<Held>,
    ctx: IoContext,
    id: StoreId,
}

/// The times of a process that stops: it does not renew its lease, and does not notice how long it slept.
fn stalled() -> Times {
    Times {
        beat: Duration::from_secs(3600),
        lease: Duration::from_secs(3600),
        ..short()
    }
}

/// The times of a writer that does not wait long for a stalled one.
fn short() -> Times {
    Times {
        beat: Duration::from_millis(50),
        lease: Duration::from_millis(500),
        poll: Duration::from_millis(20),
        patience: Duration::from_secs(60),
    }
}

/// The times of a writer that soon takes the lock of a stalled one, and then does not renew its own.
fn stalled_after_short_wait() -> Times {
    Times {
        beat: Duration::from_secs(3600),
        ..short()
    }
}

fn never() -> Cancelled {
    Arc::new(|| None)
}

/// A query that is cancelled when the flag is set.
fn cancel_flag() -> (Arc<AtomicBool>, Cancelled) {
    let flag = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&flag);
    let cancelled: Cancelled = Arc::new(move || {
        set.load(Ordering::SeqCst)
            .then(|| internal("the test cancelled the query"))
    });
    (flag, cancelled)
}

fn columns() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]))
}

impl Lake {
    /// A table with the row 1.
    async fn new() -> Self {
        let store = Arc::new(Held::default());
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("memory://t");
        sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let lake = Self {
            store,
            ctx: sched.context(),
            id,
        };
        lake.append("seed", 1, short(), never())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lake.ids().await, [1]);
        lake
    }

    /// Starts an append of a row with `id`.
    fn append(
        &self,
        writer: &str,
        id: i32,
        times: Times,
        cancelled: Cancelled,
    ) -> JoinHandle<Result<(), KrishivError>> {
        let options = BTreeMap::from([("hoodie.table.name".to_owned(), "t".to_owned())]);
        let job = Job {
            tasks: WriteTasks {
                handle: Handle::current(),
                ended: Arc::new(|| {}),
            },
            times,
            place: Place {
                ctx: self.ctx.clone(),
                store: self.id.clone(),
                root: Path::from("t"),
                // The library has a lock of its own per process and URL. The writers stand for processes, so
                // each has its own URL of the one folder.
                url: format!("memory://{writer}/t").parse().unwrap(),
                name: "t".to_owned(),
                options: HudiWriteOptions::parse(&options).unwrap(),
                one_partition: false,
                create: Some(columns()),
            },
            change: Change::Append,
            if_exists: None,
            columns: columns(),
            writer: writer.to_owned(),
        };
        let row = RecordBatch::try_new(columns(), vec![Arc::new(Int32Array::from(vec![id]))]);
        let rows = vec![row.unwrap()];
        tokio::spawn(async move { Box::pin(job.commit(rows, cancelled)).await })
    }

    /// The table's rows, in order.
    async fn ids(&self) -> Vec<i32> {
        let io = IoStore::new(self.ctx.clone(), self.id.clone(), Path::from("t"));
        let table = TableBuilder::from_base_uri("memory:///t")
            .with_object_store(Arc::new(io))
            .build()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for batch in table.read(&ReadOptions::default()).await.unwrap() {
            let column = batch.column_by_name("id").unwrap();
            ids.extend(column.as_primitive::<Int32Type>().values());
        }
        ids.sort_unstable();
        ids
    }

    /// A write after everything else works, and the table has `before` and its row.
    async fn goes_on(&self, before: &[i32]) {
        assert_eq!(self.ids().await, before);
        self.append("last", 100, short(), never())
            .await
            .unwrap()
            .unwrap();
        let mut after = before.to_vec();
        after.push(100);
        assert_eq!(self.ids().await, after);
    }
}

fn is_concurrent(error: &KrishivError) -> bool {
    error.to_string().contains("KRISHIV_CONCURRENT_COMMIT")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_slept_through_its_lease_does_not_commit() {
    let lake = Lake::new().await;
    let (came, go) = lake.store.hold(prepared);
    let slept = lake.append("slept", 2, stalled(), never());
    came.await.unwrap();
    lake.append("next", 3, short(), never())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lake.ids().await, [1, 3]);
    go.send(()).unwrap();
    let error = slept.await.unwrap().unwrap_err();
    assert!(is_concurrent(&error), "{error}");
    lake.goes_on(&[1, 3]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_writer_finishes_a_commit_that_was_decided() {
    for held in [metadata_completion as Matches, completion] {
        let lake = Lake::new().await;
        let (came, go) = lake.store.hold(held);
        let slept = lake.append("slept", 2, stalled(), never());
        came.await.unwrap();
        // It is decided and not in the table yet.
        assert_eq!(lake.ids().await, [1]);
        lake.append("next", 3, short(), never())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lake.ids().await, [1, 2, 3]);
        go.send(()).unwrap();
        slept.await.unwrap().unwrap();
        lake.goes_on(&[1, 2, 3]).await;
    }
}

/// The next writer may have read the number, and finished the commit, before its holder hears that it has it.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_sleeps_after_its_decision_knows_that_it_committed() {
    for next_sleeps in [false, true] {
        let lake = Lake::new().await;
        let (came, go) = lake.store.hold(prepared);
        let slept = lake.append("slept", 2, stalled(), never());
        came.await.unwrap();
        let (came, answer) = lake.store.hold_answer(number);
        go.send(()).unwrap();
        came.await.unwrap();
        if next_sleeps {
            // The next writer has the lock, and has not finished the commit yet.
            let (came, go) = lake.store.hold(metadata_completion);
            let next = lake.append("next", 3, stalled_after_short_wait(), never());
            came.await.unwrap();
            assert_eq!(lake.ids().await, [1]);
            answer.send(()).unwrap();
            slept.await.unwrap().unwrap();
            // Its write is in the table, also if the next writer never goes on.
            assert_eq!(lake.ids().await, [1, 2]);
            go.send(()).unwrap();
            next.await.unwrap().unwrap();
        } else {
            lake.append("next", 3, short(), never())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(lake.ids().await, [1, 2, 3]);
            answer.send(()).unwrap();
            slept.await.unwrap().unwrap();
        }
        lake.goes_on(&[1, 2, 3]).await;
    }
}

/// A holder that finds another writer after its first file does not leave the rest to that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_that_loses_the_lock_in_its_commit_ends_it_first() {
    let lake = Lake::new().await;
    let (came, go) = lake.store.hold(metadata_completion);
    let slept = lake.append("slept", 2, stalled_after_short_wait(), never());
    came.await.unwrap();
    let (came, next_goes) = lake.store.hold(metadata_completion);
    let next = lake.append("next", 3, stalled_after_short_wait(), never());
    came.await.unwrap();
    assert_eq!(lake.ids().await, [1]);
    go.send(()).unwrap();
    slept.await.unwrap().unwrap();
    assert_eq!(lake.ids().await, [1, 2]);
    next_goes.send(()).unwrap();
    next.await.unwrap().unwrap();
    lake.goes_on(&[1, 2, 3]).await;
}

/// The holder that lost the lock ends its decided commit itself. When the store refuses that, it does not say
/// that its write is in the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_left_to_a_writer_that_stopped_is_not_reported_as_done() {
    let lake = Lake::new().await;
    let (came, go) = lake.store.hold(prepared);
    let slept = lake.append("slept", 2, stalled(), never());
    came.await.unwrap();
    let (came, answer) = lake.store.hold_answer(number);
    go.send(()).unwrap();
    came.await.unwrap();
    let (came, go) = lake.store.hold(metadata_completion);
    let next = lake.append("next", 3, stalled_after_short_wait(), never());
    came.await.unwrap();
    *lake.store.fail.lock().unwrap() = Some(Fail::Lost(completion));
    answer.send(()).unwrap();
    let error = slept.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("it is not known"), "{error}");
    assert_eq!(lake.ids().await, [1]);
    *lake.store.fail.lock().unwrap() = None;
    go.send(()).unwrap();
    next.await.unwrap().unwrap();
    lake.goes_on(&[1, 2, 3]).await;
}

/// The holder cannot write its decided commit and cannot see who has the lock. The next writer has it and stops
/// too, so the commit's file must be there for the writer after that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_not_taken_back_without_knowing_who_has_the_lock() {
    for landed in [false, true] {
        let lake = Lake::new().await;
        let (came, go) = lake.store.hold(metadata_completion);
        let (times, next_stops) = if landed {
            // The next writer has written the files. The holder's lease is over, so it looks who has the lock.
            let times = stalled_after_short_wait();
            (times, (completion as Matches, Wait::Answer))
        } else {
            *lake.store.fail.lock().unwrap() = Some(Fail::Lost(metadata_completion));
            (stalled(), (metadata_completion as Matches, Wait::Before))
        };
        let slept = lake.append("slept", 2, times, never());
        came.await.unwrap();
        let (came, next_goes) = lake.store.gate(next_stops.0, next_stops.1);
        let next = lake.append("next", 3, stalled_after_short_wait(), never());
        came.await.unwrap();
        lake.store.no_lists.store(true, Ordering::SeqCst);
        go.send(()).unwrap();
        let ended = slept.await.unwrap();
        *lake.store.fail.lock().unwrap() = None;
        lake.store.no_lists.store(false, Ordering::SeqCst);
        if landed {
            ended.unwrap();
        } else {
            let error = ended.unwrap_err().to_string();
            assert!(error.contains("it is not known"), "{error}");
        }
        // The next writer still has the lock: the one that failed did not release it.
        let folder = Path::from("t/.hoodie/.krishiv_lock");
        let listed = lake.store.list_with_delimiter(Some(&folder)).await.unwrap();
        let files = listed.objects.into_iter().map(|file| file.location);
        let newest = files.filter(|path| number(path.as_ref())).max().unwrap();
        let text = lake.store.inner.get(&newest).await.unwrap();
        let text = text.bytes().await.unwrap();
        assert!(text.starts_with(b"next "), "{text:?}");
        lake.append("third", 4, short(), never())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lake.ids().await, [1, 2, 4]);
        next_goes.send(()).unwrap();
        let error = next.await.unwrap().unwrap_err();
        assert!(is_concurrent(&error), "{error}");
        lake.goes_on(&[1, 2, 4]).await;
    }
}

/// The next writer finished the commit and deleted its number, and a writer that had listed the numbers
/// before made it again. So another writer's name in the number does not say that the commit failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_number_that_was_made_again_does_not_hide_the_commit() {
    let lake = Lake::new().await;
    let (came, go) = lake.store.hold(prepared);
    let slept = lake.append("slept", 2, stalled(), never());
    came.await.unwrap();
    let (came, again) = lake.store.hold_again(number);
    go.send(()).unwrap();
    came.await.unwrap();
    let folder = Path::from("t/.hoodie/.krishiv_lock");
    let listed = lake.store.list_with_delimiter(Some(&folder)).await.unwrap();
    let files = listed.objects.into_iter().map(|file| file.location);
    let taken = files.filter(|path| number(path.as_ref())).max().unwrap();
    lake.append("next", 3, short(), never())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lake.ids().await, [1, 2, 3]);
    lake.store.inner.head(&taken).await.unwrap_err();
    let late = PutPayload::from_static(b"late 0");
    lake.store.inner.put(&taken, late).await.unwrap();
    again.send(()).unwrap();
    slept.await.unwrap().unwrap();
    lake.goes_on(&[1, 2, 3]).await;
}

/// A store that asks again after a lost answer is told that the number exists.
#[tokio::test(flavor = "multi_thread")]
async fn a_number_whose_answer_is_lost_is_taken_once() {
    let lake = Lake::new().await;
    let (came, go) = lake.store.hold(prepared);
    let write = lake.append("written", 2, short(), never());
    came.await.unwrap();
    *lake.store.fail.lock().unwrap() = Some(Fail::UnansweredOnce(number));
    go.send(()).unwrap();
    write.await.unwrap().unwrap();
    lake.goes_on(&[1, 2]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_the_store_refuses_is_taken_back() {
    for failing in [prepared as Matches, metadata_completion, completion] {
        let lake = Lake::new().await;
        *lake.store.fail.lock().unwrap() = Some(Fail::Lost(failing));
        let failed = lake.append("failed", 2, short(), never()).await.unwrap();
        *lake.store.fail.lock().unwrap() = None;
        failed.unwrap_err();
        lake.goes_on(&[1]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_whose_answer_is_lost_counts_once() {
    for failing in [metadata_completion as Matches, completion] {
        let lake = Lake::new().await;
        *lake.store.fail.lock().unwrap() = Some(Fail::Unanswered(failing));
        let written = lake.append("written", 2, short(), never()).await.unwrap();
        *lake.store.fail.lock().unwrap() = None;
        written.unwrap();
        lake.goes_on(&[1, 2]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_write_does_not_commit() {
    let lake = Lake::new().await;
    let (flag, cancelled) = cancel_flag();
    let (came, go) = lake.store.hold(data_file);
    let write = lake.append("cancelled", 2, short(), cancelled);
    came.await.unwrap();
    flag.store(true, Ordering::SeqCst);
    go.send(()).unwrap();
    let error = write.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("the test cancelled the query"), "{error}");
    lake.goes_on(&[1]).await;
}

/// The cancel comes while the store takes the file that prepares the commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_just_before_the_decision_does_not_commit() {
    let lake = Lake::new().await;
    let (flag, cancelled) = cancel_flag();
    let (came, go) = lake.store.hold(prepared);
    let write = lake.append("cancelled", 2, short(), cancelled);
    came.await.unwrap();
    flag.store(true, Ordering::SeqCst);
    go.send(()).unwrap();
    let error = write.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("the test cancelled the query"), "{error}");
    lake.goes_on(&[1]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_after_the_decision_leaves_a_whole_commit() {
    let lake = Lake::new().await;
    let (flag, cancelled) = cancel_flag();
    let (came, go) = lake.store.hold(metadata_completion);
    let write = lake.append("decided", 2, short(), cancelled);
    came.await.unwrap();
    flag.store(true, Ordering::SeqCst);
    go.send(()).unwrap();
    write.await.unwrap().unwrap();
    lake.goes_on(&[1, 2]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_write_stops_waiting_for_the_lock() {
    let lake = Lake::new().await;
    let lock = TableLock::acquire(
        &lake.ctx,
        &lake.id,
        &Path::from("t"),
        "holder",
        &Handle::current(),
        Times::default(),
        &never(),
    )
    .await
    .unwrap();
    let (flag, cancelled) = cancel_flag();
    let times = Times {
        lease: Duration::from_secs(3600),
        ..short()
    };
    let started = Instant::now();
    let write = lake.append("waits", 2, times, cancelled);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!write.is_finished());
    flag.store(true, Ordering::SeqCst);
    let error = write.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("the test cancelled the query"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(30));
    lock.release().await.unwrap();
    lake.goes_on(&[1]).await;
}
