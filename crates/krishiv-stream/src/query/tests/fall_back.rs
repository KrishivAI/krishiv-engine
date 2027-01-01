// SPDX-License-Identifier: Apache-2.0
//! Whole runs that fall back past a damaged checkpoint (S0 §5.4 step 3a): the epochs after the older
//! one run again under their ids with the same rows, and what cannot do that is refused by name.

use std::fmt;

use futures::stream::BoxStream;
use krishiv_types::stream::EpochId;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::sync::Notify;

use super::stateful::{Process, newest_manifest};
use super::*;
use crate::StreamTaskContext;
use crate::log_entry::{EntryBody, decode_entry, entry_path};
use crate::recovery::FallBackFacts;
use crate::sink::{LeftStaged, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSinkWriter};

/// Where the process dies while it writes the manifest of an epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Crash {
    Before(u64),
    After(u64),
}

/// An in-memory store that can answer reads with an error, or hold a manifest's write for ever.
#[derive(Default)]
struct Faulty {
    inner: InMemory,
    /// Reads of paths that contain this fail.
    unreadable: Mutex<Option<String>>,
    crash: Mutex<Option<Crash>>,
    crashed: Notify,
}

impl fmt::Display for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Faulty")
    }
}

impl fmt::Debug for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Faulty")
    }
}

impl Faulty {
    async fn die(&self) {
        self.crashed.notify_one();
        futures::future::pending::<()>().await;
    }
}

#[async_trait::async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let crash = *self.crash.lock().unwrap();
        let bytes: Vec<u8> = payload.iter().flat_map(|b| b.to_vec()).collect();
        let epoch = (location.as_ref().starts_with("q/log/"))
            .then(|| decode_entry(&bytes).unwrap().header.epoch)
            .flatten();
        if epoch.is_some() && crash == epoch.map(Crash::Before) {
            self.die().await;
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        if epoch.is_some() && crash == epoch.map(Crash::After) {
            self.die().await;
        }
        put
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
        let unreadable = self.unreadable.lock().unwrap().clone();
        if unreadable.is_some_and(|part| location.as_ref().contains(&part)) {
            // SlateDB waits for ever on a store that is down, and hands on an error like this one.
            if location.as_ref().starts_with("q/state") {
                return Err(object_store::Error::NotSupported {
                    source: "refused by the store".into(),
                });
            }
            return Err(object_store::Error::Generic {
                store: "Faulty",
                source: "503 after retries".into(),
            });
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
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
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

fn over(store: &Arc<Faulty>) -> Query {
    Query {
        root: CheckpointRoot::new(Arc::clone(store) as _, Path::from("q")),
        ..Query::new()
    }
}

/// The slot and epoch of every readable manifest, oldest first. (A log view reads no further back
/// than the newest.)
async fn manifests(query: &Query) -> Vec<(u64, u64)> {
    let log = CheckpointLog::new(query.root.clone(), WriterId::random());
    let store: &dyn CheckpointStore = &query.root;
    let mut found = Vec::new();
    for slot in log.slots(None).await.unwrap() {
        let bytes = store.read(&entry_path(slot)).await.unwrap().unwrap();
        if let Ok(EntryBody::Checkpoint(manifest)) = decode_entry(&bytes).unwrap().body {
            found.push((slot, manifest.epoch.0));
        }
    }
    found
}

/// Damages one byte of the body of the entry in `slot`; its header stays readable.
async fn damage(query: &Query, slot: u64) {
    let store: &dyn CheckpointStore = &query.root;
    let path = entry_path(slot);
    let mut bytes = store.read(&path).await.unwrap().unwrap();
    let at = bytes.len() - 3;
    bytes[at] ^= 1;
    store.delete(&path).await.unwrap();
    query.root.create(&path, bytes).await.unwrap();
}

/// Damages the newest `count` manifests. Returns the epoch of the one below them and the newest.
async fn damage_newest(query: &Query, count: usize) -> (u64, u64) {
    let found = manifests(query).await;
    let kept = found.len() - count;
    for (slot, _) in &found[kept..] {
        damage(query, *slot).await;
    }
    (found[kept - 1].1, found[found.len() - 1].1)
}

fn stateless(fall_back: FallBackFacts) -> Stateless {
    Stateless { fall_back }
}

/// One `AvailableNow` run with the start checks of a stateless query. Returns the warnings.
async fn run_stateless(
    query: &Query,
    sink: Arc<dyn StreamSink>,
    facts: FallBackFacts,
    mode: OnCorruptCheckpoint,
) -> Result<Vec<String>, KrishivError> {
    let mut run = query.run(sink, StreamTrigger::AvailableNow);
    run.start.on_corrupt_checkpoint = mode;
    let env = Env::default();
    run_query(run, &stateless(facts), &env, |_| {}).await?;
    Ok(env.warns.into_inner().unwrap())
}

async fn previous(query: &Query, calls: &Arc<Calls>) -> Result<Vec<String>, KrishivError> {
    let facts = FallBackFacts::default();
    run_stateless(query, calls.sink(), facts, OnCorruptCheckpoint::Previous).await
}

/// The rows of each epoch; an epoch that came more than once must have come with the same rows.
fn by_epoch(calls: &Calls) -> BTreeMap<u64, Vec<i64>> {
    let mut epochs = BTreeMap::new();
    for (epoch, rows) in calls.seen() {
        let first = epochs.entry(epoch).or_insert_with(|| rows.clone());
        assert_eq!(*first, rows, "epoch {epoch} came again with other rows");
    }
    epochs
}

fn all_rows(calls: &Calls) -> Vec<i64> {
    by_epoch(calls).into_values().flatten().collect()
}

/// A query stopped after one run for each of the rows `1..=runs`.
async fn ran(query: &Query, calls: &Arc<Calls>, runs: i64) {
    for value in 1..=runs {
        query.source.add(rows(&[value])).unwrap();
        previous(query, calls).await.unwrap();
    }
}

/// The epochs between the older checkpoint and the damaged ones run again, in order and with their rows; none of them
/// gets a manifest or a second marker, and the first epoch after them does.
async fn falls_back_over(damaged: usize) {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 5).await;
    let (kept, b_max) = damage_newest(&query, damaged).await;
    let before = calls.seen().len();

    query.source.add(rows(&[6])).unwrap();
    let warns = previous(&query, &calls).await.unwrap();
    let [warn] = warns.as_slice() else {
        panic!("one warning: {warns:?}");
    };
    assert!(
        warn.contains(&format!("the checkpoint of epoch {kept},")),
        "{warn}"
    );
    assert_eq!(warn.matches("`log/").count(), damaged, "{warn}");
    let unchecked = format!("commit-mark loss in epochs ({kept}, {b_max}] is not checked");
    assert!(warn.contains(&unchecked), "{warn}");

    assert_eq!(all_rows(&calls), [1, 2, 3, 4, 5, 6]);
    let again: Vec<u64> = calls.seen()[before..].iter().map(|(e, _)| *e).collect();
    let expected: Vec<u64> = (kept + 1..=b_max).collect();
    assert_eq!(again[..expected.len()], expected);
    let written = manifests(&query).await;
    assert!(
        written.iter().all(|(_, e)| *e <= kept || *e > b_max),
        "{written:?}"
    );
    assert!(written.last().unwrap().1 > b_max, "{written:?}");

    query.source.add(rows(&[7])).unwrap();
    let warns = previous(&query, &calls).await.unwrap();
    assert!(
        warns.is_empty(),
        "the next start is an ordinary one: {warns:?}"
    );
    assert_eq!(all_rows(&calls), [1, 2, 3, 4, 5, 6, 7]);
}

#[tokio::test]
async fn a_damaged_manifest_is_passed_over() {
    falls_back_over(1).await;
}

/// Only the newest manifest may be unreadable: the one before it says how far state was removed.
#[tokio::test]
async fn two_damaged_newest_manifests_are_refused() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 5).await;
    damage_newest(&query, 2).await;
    let before = calls.seen().len();
    query.source.add(rows(&[6])).unwrap();
    let error = previous(&query, &calls).await.unwrap_err();
    let cause = std::error::Error::source(&error).unwrap().to_string();
    let why = "more than the newest checkpoint cannot be read";
    assert!(cause.contains(why), "{error}: {cause}");
    assert_eq!(calls.seen().len(), before);
}

/// Without a new checkpoint every later start would fall back and run the epochs again.
#[tokio::test]
async fn a_fall_back_without_new_data_still_writes_a_checkpoint() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 3).await;
    let (_, b_max) = damage_newest(&query, 1).await;
    assert_eq!(previous(&query, &calls).await.unwrap().len(), 1);
    assert!(manifests(&query).await.last().unwrap().1 > b_max);
    assert!(previous(&query, &calls).await.unwrap().is_empty());
    assert_eq!(all_rows(&calls), [1, 2, 3]);
}

/// The marker of the older checkpoint is damaged as well.
#[tokio::test]
async fn a_damaged_marker_does_not_stop_a_fall_back() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 3).await;
    let (kept, _) = damage_newest(&query, 1).await;
    let store: &dyn CheckpointStore = &query.root;
    let marker = format!("commits/{kept}");
    store.delete(&marker).await.unwrap();
    query.root.create(&marker, b"torn".to_vec()).await.unwrap();
    query.source.add(rows(&[4])).unwrap();
    previous(&query, &calls).await.unwrap();
    assert_eq!(all_rows(&calls), [1, 2, 3, 4]);
}

/// Before the first new manifest the next start falls back again; after it, it does not.
#[tokio::test]
async fn a_crash_around_the_first_new_checkpoint_loses_nothing() {
    for after in [false, true] {
        let store = Arc::new(Faulty::default());
        let query = over(&store);
        let calls = Arc::new(Calls::default());
        ran(&query, &calls, 4).await;
        let (kept, b_max) = damage_newest(&query, 1).await;
        query.source.add(rows(&[5])).unwrap();
        let first_new = b_max + 1;
        *store.crash.lock().unwrap() = Some(if after {
            Crash::After(first_new)
        } else {
            Crash::Before(first_new)
        });
        tokio::select! {
            end = previous(&query, &calls) => panic!("the run was to die: {end:?}"),
            () = store.crashed.notified() => {}
        }
        *store.crash.lock().unwrap() = None;
        let newest = manifests(&query).await.last().unwrap().1;
        assert_eq!(newest, if after { first_new } else { kept });

        query.source.add(rows(&[6])).unwrap();
        let warns = previous(&query, &calls).await.unwrap();
        assert_eq!(warns.len(), usize::from(!after), "{warns:?}");
        assert_eq!(all_rows(&calls), [1, 2, 3, 4, 5, 6]);
    }
}

/// A store that does not answer says nothing about the checkpoint: the start fails, and a later one
/// restores the newest.
#[tokio::test]
async fn a_store_error_does_not_fall_back() {
    let store = Arc::new(Faulty::default());
    let query = over(&store);
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 3).await;
    let (slot, _) = *manifests(&query).await.last().unwrap();
    *store.unreadable.lock().unwrap() = Some(entry_path(slot));
    let before = calls.seen().len();
    query.source.add(rows(&[4])).unwrap();
    let error = previous(&query, &calls).await.unwrap_err().to_string();
    assert!(error.contains("503"), "{error}");
    assert_eq!(calls.seen().len(), before);

    *store.unreadable.lock().unwrap() = None;
    assert!(previous(&query, &calls).await.unwrap().is_empty());
    assert_eq!(calls.seen()[before].1, [4]);
}

/// `fail` stops with the damaged file's name and writes no epoch; `previous` then goes on.
#[tokio::test]
async fn the_fail_setting_refuses_a_damaged_checkpoint() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 3).await;
    let (slot, _) = *manifests(&query).await.last().unwrap();
    damage(&query, slot).await;
    let before = calls.seen().len();
    let fail = OnCorruptCheckpoint::Fail;
    let error = run_stateless(&query, calls.sink(), FallBackFacts::default(), fail)
        .await
        .unwrap_err();
    // The class is Spark's; the cause names the file.
    let cause = std::error::Error::source(&error).unwrap().to_string();
    assert!(cause.contains(&entry_path(slot)), "{error}: {cause}");
    assert_eq!(calls.seen().len(), before);

    // The failed start does not count as a run that could have removed input, nor as one that did not.
    let destructive = FallBackFacts {
        destructive_sources: vec!["inbox".to_owned()],
        ..FallBackFacts::default()
    };
    let mode = OnCorruptCheckpoint::Previous;
    let error = run_stateless(&query, calls.sink(), destructive, mode)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("`inbox` may have removed its input"),
        "{error}"
    );
    assert_eq!(previous(&query, &calls).await.unwrap().len(), 1);
    assert_eq!(all_rows(&calls), [1, 2, 3]);
}

/// Each fact about the query that could change the replayed rows, with the words of its refusal.
fn refusals() -> [(FallBackFacts, &'static str); 3] {
    let none = FallBackFacts::default();
    [
        (
            FallBackFacts {
                non_deterministic: Some("first(v)".to_owned()),
                ..none.clone()
            },
            "`first(v)` can give other rows when it runs again",
        ),
        (
            FallBackFacts {
                destructive_sources: vec!["inbox".to_owned()],
                ..none.clone()
            },
            "the source `inbox` may have removed its input after that epoch",
        ),
        (
            FallBackFacts {
                lossy_sources: vec![("kafka".to_owned(), "failOnDataLoss".to_owned())],
                ..none
            },
            "the source `kafka` skips lost input (option `failOnDataLoss`)",
        ),
    ]
}

#[tokio::test]
async fn a_query_whose_epochs_could_differ_is_refused_by_name() {
    for (facts, words) in refusals() {
        let query = Query::new();
        let calls = Arc::new(Calls::default());
        // The facts do not matter while nothing is damaged.
        let mode = OnCorruptCheckpoint::Previous;
        for value in 1..=2 {
            query.source.add(rows(&[value])).unwrap();
            let run = run_stateless(&query, calls.sink(), facts.clone(), mode);
            assert!(run.await.unwrap().is_empty());
        }
        damage_newest(&query, 1).await;
        let before = calls.seen().len();
        let error = run_stateless(&query, calls.sink(), facts, mode)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(words), "{error}");
        assert_eq!(calls.seen().len(), before);
    }
}

/// A `foreachBatch` sink that says it is exactly-once.
#[derive(Debug)]
struct ExactlyOnce(Arc<dyn StreamSink>);

impl StreamSink for ExactlyOnce {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }
    fn writer(&self, ctx: &StreamTaskContext) -> krishiv_exec::Result<Box<dyn StreamSinkWriter>> {
        self.0.writer(ctx)
    }
    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, krishiv_exec::Result<StreamCommitOutcome>> {
        self.0.commit(key, txns)
    }
    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a krishiv_types::stream::SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, krishiv_exec::Result<LeftStaged>> {
        self.0.recover(query_id, sink_id, cleanup)
    }
    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a krishiv_types::stream::SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        self.0.abort(query_id, sink_id, txns)
    }
}

#[tokio::test]
async fn an_exactly_once_sink_is_refused() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    ran(&query, &calls, 2).await;
    damage_newest(&query, 1).await;
    let before = calls.seen().len();
    let sink = Arc::new(ExactlyOnce(calls.sink()));
    let facts = FallBackFacts::default();
    let error = run_stateless(&query, sink, facts, OnCorruptCheckpoint::Previous)
        .await
        .unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(error.to_string().contains("exactly-once sink"), "{error}");
    assert_eq!(calls.seen().len(), before);
}

/// The totals after each run, exact: the replay starts from the older checkpoint's state.
async fn a_sum_goes_on(process: &Process, query: &Query, calls: &Arc<Calls>, b_max: u64) {
    query.source.add(rows(&[1000])).unwrap();
    let warns = process.run(query, calls, 1).await.unwrap();
    assert_eq!(warns.len(), 1, "{warns:?}");
    // Every epoch that came twice had the same total.
    assert_eq!(by_epoch(calls).into_values().next_back().unwrap(), [1111]);
    assert!(newest_manifest(query).await.epoch > EpochId(b_max));

    query.source.add(rows(&[10_000])).unwrap();
    assert!(process.run(query, calls, 1).await.unwrap().is_empty());
    assert_eq!(by_epoch(calls).into_values().next_back().unwrap(), [11_111]);
}

async fn a_sum_over(process: Process, damaged: usize) {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    for value in [1, 10, 100] {
        query.source.add(rows(&[value])).unwrap();
        process.run(&query, &calls, 1).await.unwrap();
    }
    let (_, b_max) = damage_newest(&query, damaged).await;
    a_sum_goes_on(&process, &query, &calls, b_max).await;
    assert_eq!((process.budget.reserved(), process.pool.reserved()), (0, 0));
}

#[tokio::test]
async fn a_sum_falls_back_with_its_state() {
    a_sum_over(Process::new(), 1).await;
}

#[tokio::test]
async fn a_stateful_query_whose_epochs_could_differ_is_refused_by_name() {
    for (facts, words) in refusals() {
        let query = Query::new();
        let calls = Arc::new(Calls::default());
        let process = Process {
            facts,
            ..Process::new()
        };
        for value in 1..=2 {
            query.source.add(rows(&[value])).unwrap();
            process.run(&query, &calls, 1).await.unwrap();
        }
        damage_newest(&query, 1).await;
        let error = process
            .run(&query, &calls, 1)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(words), "{error}");
        assert_eq!(process.budget.reserved(), 0);
    }
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod durable {
    use std::collections::BTreeSet;

    use futures::TryStreamExt as _;
    use object_store::ObjectStoreExt as _;

    use super::*;

    async fn tables(store: &Faulty) -> BTreeSet<Path> {
        let files: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
        (files.into_iter().map(|f| f.location))
            .filter(|path| path.extension() == Some("sst"))
            .collect()
    }

    #[tokio::test]
    async fn a_durable_sum_falls_back_with_its_state() {
        a_sum_over(Process::durable(1), 1).await;
    }

    /// The state files only the newest checkpoint names are gone, or cut short.
    #[tokio::test]
    async fn a_damaged_state_file_falls_back() {
        for cut in [false, true] {
            let store = Arc::new(Faulty::default());
            let process = Process::durable_over(Arc::clone(&store) as _, 1);
            let query = Query::new();
            let calls = Arc::new(Calls::default());
            let mut old = BTreeSet::new();
            for value in [1, 10, 100] {
                old = tables(&store).await;
                query.source.add(rows(&[value])).unwrap();
                process.run(&query, &calls, 1).await.unwrap();
            }
            let b_max = manifests(&query).await.last().unwrap().1;
            let new: Vec<Path> = tables(&store).await.difference(&old).cloned().collect();
            assert!(!new.is_empty(), "the last run wrote no table");
            for path in &new {
                if cut {
                    let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
                    let half = bytes.slice(..bytes.len() / 2);
                    store.put(path, half.into()).await.unwrap();
                } else {
                    store.delete(path).await.unwrap();
                }
            }
            a_sum_goes_on(&process, &query, &calls, b_max).await;
        }
    }

    /// Four runs that keep two checkpoints, then the state of the newest `damaged` ones is deleted.
    /// Every manifest stays readable. Returns the epochs of the four.
    async fn four_runs_keeping_two(
        process: &Process,
        store: &Faulty,
        query: &Query,
        calls: &Arc<Calls>,
        damaged: usize,
    ) -> Vec<u64> {
        let mut old = Vec::new();
        for value in [1, 10, 100, 0] {
            old.push(tables(store).await);
            query.source.add(rows(&[value])).unwrap();
            process.run(query, calls, 1).await.unwrap();
        }
        let now = tables(store).await;
        let new: Vec<_> = now.difference(&old[4 - damaged]).cloned().collect();
        assert!(!new.is_empty(), "the last runs wrote no table");
        for path in &new {
            store.delete(path).await.unwrap();
        }
        let epochs: Vec<u64> = manifests(query).await.iter().map(|(_, e)| *e).collect();
        let limit = newest_manifest(query).await.kept_from.unwrap().0;
        let [.., below, at, _newest] = epochs[..] else {
            panic!("the checkpoint below the limit is still there: {epochs:?}");
        };
        assert!(below < limit && at == limit, "{epochs:?}, limit {limit}");
        epochs
    }

    /// The oldest checkpoint a start may use is the one the release limit names.
    #[tokio::test]
    async fn a_sum_falls_back_to_the_release_limit() {
        let store = Arc::new(Faulty::default());
        let process = Process {
            retain: Some(2),
            ..Process::durable_over(Arc::clone(&store) as _, 1)
        };
        let (query, calls) = (Query::new(), Arc::new(Calls::default()));
        let epochs = four_runs_keeping_two(&process, &store, &query, &calls, 1).await;
        a_sum_goes_on(&process, &query, &calls, *epochs.last().unwrap()).await;
    }

    /// The checkpoint just below it is still in the log, but its state may be gone.
    #[tokio::test]
    async fn a_sum_does_not_fall_back_below_the_release_limit() {
        let store = Arc::new(Faulty::default());
        let process = Process {
            retain: Some(2),
            ..Process::durable_over(Arc::clone(&store) as _, 1)
        };
        let (query, calls) = (Query::new(), Arc::new(Calls::default()));
        let epochs = four_runs_keeping_two(&process, &store, &query, &calls, 2).await;
        let before = calls.seen().len();
        query.source.add(rows(&[1000])).unwrap();
        let error = process.run(&query, &calls, 1).await.unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "CANNOT_LOAD_STATE_STORE.UNCATEGORIZED"
        );
        let [.., below, at, _newest] = epochs[..] else {
            unreachable!("checked by the helper");
        };
        let cause = std::error::Error::source(&error).unwrap().to_string();
        let why = format!(
            "cannot fall back to checkpoint {below}: state from before checkpoint {at} may be \
             removed already"
        );
        assert!(cause.contains(&why), "{error}: {cause}");
        assert_eq!(calls.seen().len(), before);
        assert_eq!(process.budget.reserved(), 0);
    }

    #[tokio::test]
    async fn a_store_error_in_the_state_does_not_fall_back() {
        let store = Arc::new(Faulty::default());
        let process = Process::durable_over(Arc::clone(&store) as _, 1);
        let query = Query::new();
        let calls = Arc::new(Calls::default());
        for value in [1, 10] {
            query.source.add(rows(&[value])).unwrap();
            process.run(&query, &calls, 1).await.unwrap();
        }
        let before = calls.seen().len();
        *store.unreadable.lock().unwrap() = Some("q/state".to_owned());
        query.source.add(rows(&[100])).unwrap();
        process.run(&query, &calls, 1).await.unwrap_err();
        assert_eq!(calls.seen().len(), before);

        *store.unreadable.lock().unwrap() = None;
        assert!(process.run(&query, &calls, 1).await.unwrap().is_empty());
        assert_eq!(by_epoch(&calls).into_values().next_back().unwrap(), [111]);
    }
}
