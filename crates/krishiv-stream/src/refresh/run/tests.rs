// SPDX-License-Identifier: Apache-2.0
//! Whole refreshes over tables, a checkpoint and a view table kept in memory: one after the other, and after a crash
//! at each point where one leaves something behind.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{MutexGuard, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt as _;
use futures::future::{BoxFuture, ready};
use krishiv_exec::mv_table::{
    DeltaAttempt, MvCommit, MvDelta, MvSink, MvTable, MvTarget, OwnCommit, SinkCommit, SinkMark,
    TableCheck, TableVersion as ViewVersion,
};
use krishiv_exec::physical::PhysNode;
use krishiv_exec::planner::MemoryTables;
use krishiv_memory::{ConsumerHandle, MemoryConfig, SystemClock, TreePool};
use krishiv_state::VerifyDepth;
use krishiv_types::stream::QueryId;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::checkpoint_root::CheckpointRoot;
use crate::coordinator::cut::OperatorNoData;
use crate::coordinator::drive::Progress;
use crate::coordinator::store::CheckpointStore;
use crate::delta_scan::tests::MemoryChanges;
use crate::generation::OnCorruptCheckpoint;
use crate::local::tests::{runtime, sink_id};
use crate::recovery::WriterClaim;
use crate::refresh::lower::tests::{Rows, distinct, joined, numbers, physical, rows, scan, union};
use crate::refresh::start::state_does_not_fit;
use crate::sinks::mv::MvWrite;
use crate::source_ids::PlanSources;
use krishiv_common::error::ErrorClass;
use krishiv_exec::change_source::{ChangeReader, ChangeUnit};

const TABLE: &str = "table-1";

/// A table whose reads can be made to fail.
#[derive(Debug)]
struct Changes {
    inner: MemoryChanges,
    broken: AtomicBool,
    /// How many units can still be read before the reads fail.
    readable: AtomicUsize,
}

impl ChangeSource for Changes {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn filters_exactly(&self) -> bool {
        self.inner.filters_exactly()
    }

    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>> {
        self.inner.units(from, to)
    }

    fn snapshot_bytes(&self, to: TableVersion) -> BoxFuture<'_, Result<Option<Vec<u64>>>> {
        self.inner.snapshot_bytes(to)
    }

    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>> {
        let left = (self.readable).try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
            left.checked_sub(1)
        });
        if self.broken.load(Ordering::Relaxed) || left.is_err() {
            return ready(Err(internal("the table cannot be read"))).boxed();
        }
        self.inner.reader(unit)
    }
}

/// The view's table.
#[derive(Default)]
struct View {
    broken: AtomicBool,
    own: Mutex<Option<OwnCommit>>,
    rows: Mutex<Rows>,
    /// Each table commit: its epoch and the source versions it names.
    commits: Mutex<Vec<(u64, String)>>,
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl View {
    fn land(&self, commit: &MvCommit, change: impl FnOnce(&mut Rows)) -> Result<SinkCommit> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(internal("the table cannot be written"));
        }
        let mut rows = lock(&self.rows);
        change(&mut rows);
        rows.retain(|_, weight| *weight != 0);
        let version = ViewVersion::Delta {
            version: commit.epoch() + 100,
        };
        *lock(&self.own) = Some(OwnCommit::new(version.clone(), commit.epoch(), Vec::new()));
        let versions: Vec<_> = (commit.source_versions().iter())
            .map(|(table, version)| format!("{table}@{version}"))
            .collect();
        let made = (commit.epoch(), versions.join(" "));
        lock(&self.commits).push(made);
        Ok(SinkCommit::Committed { version })
    }

    fn rows(&self) -> Rows {
        self.rows.lock().unwrap().clone()
    }

    fn commits(&self) -> Vec<(u64, String)> {
        self.commits.lock().unwrap().clone()
    }
}

fn add(to: &mut Rows, batches: &[RecordBatch], weight: i64) {
    for batch in batches {
        for row in 0..batch.num_rows() {
            let value = |column: &arrow_array::ArrayRef| {
                let column = column.as_primitive::<Int64Type>();
                column.is_valid(row).then(|| column.value(row))
            };
            let row = batch.columns().iter().map(value).collect();
            *to.entry(row).or_default() += weight;
        }
    }
}

impl MvTable for View {
    fn check<'a>(
        &'a self,
        since: ViewVersion,
        _own: &'a SinkMark,
        _table_id: &'a str,
    ) -> BoxFuture<'a, Result<TableCheck>> {
        ready(Ok(TableCheck::Clean { head: since })).boxed()
    }

    fn newest_own_commit<'a>(
        &'a self,
        _own: &'a SinkMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>>> {
        ready(Ok(self.own.lock().unwrap().clone())).boxed()
    }
}

impl MvSink for View {
    fn append<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        _head: ViewVersion,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<ViewVersion>> {
        unreachable!("the view sink never appends")
    }

    fn overwrite<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        _schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<SinkCommit>> {
        let done = self.land(commit, |view| {
            view.clear();
            add(view, &rows, 1);
        });
        ready(done).boxed()
    }

    fn apply_delta<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        _head: ViewVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, Result<DeltaAttempt>> {
        let done = self.land(commit, |view| {
            add(view, delta.retractions(), -1);
            add(view, delta.inserts(), 1);
        });
        ready(done.map(DeltaAttempt::Done)).boxed()
    }
}

#[derive(Default)]
struct Env {
    warns: Mutex<Vec<String>>,
}

impl DriverEnv for Env {
    fn now_ms(&self) -> i64 {
        1_765_000_000_000
    }

    fn sleep_until(&self, _at_ms: i64) -> BoxFuture<'_, ()> {
        tokio::task::yield_now().boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, _progress: Progress) {}

    fn warn(&self, message: &str) {
        lock(&self.warns).push(message.to_owned());
    }

    fn info(&self, _message: &str) {}
}

/// One view: its tables, its checkpoint and what it shows, across the refreshes of a test.
struct Mv {
    plan: fn() -> PhysNode,
    tables: Vec<Arc<Changes>>,
    view: Arc<View>,
    root: CheckpointRoot,
    state: QueryState,
    env: Env,
    snapshot_bytes: Option<u64>,
    late: LateRetraction,
}

/// What a refresh of the test asks for.
#[derive(Clone, Copy)]
enum Ask {
    Overwrite,
    Delta,
    Hold,
}

impl Mv {
    /// A view of `plan` over as many tables as it has scans, with the versions 0, 1 and 2.
    fn new(plan: fn() -> PhysNode, tables: usize) -> Self {
        let versions: [&[(i64, i64)]; 3] =
            [&[(1, 1), (2, 2), (3, 1)], &[(2, -2), (4, 1)], &[(5, 1)]];
        Self::over(plan, tables, &versions)
    }

    /// Like [`Mv::new`], over tables whose versions change these values by these weights.
    fn over(plan: fn() -> PhysNode, tables: usize, versions: &[&[(i64, i64)]]) -> Self {
        let table = || {
            Arc::new(Changes {
                inner: MemoryChanges::sized(versions),
                broken: AtomicBool::new(false),
                readable: AtomicUsize::new(usize::MAX),
            })
        };
        Self {
            plan,
            tables: (0..tables).map(|_| table()).collect(),
            view: Arc::new(View::default()),
            root: CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q")),
            state: QueryState::memory(),
            env: Env::default(),
            snapshot_bytes: None,
            late: LateRetraction::Error,
        }
    }

    fn run(&self, ask: Ask, to: i64) -> RefreshRun {
        let (query, executor) = runtime();
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
            limit: Some(1 << 26),
            ..MemoryConfig::default()
        });
        let columns = if self.tables.len() == 1 {
            vec![Field::new("v", DataType::Int64, true)]
        } else {
            vec![
                Field::new("v", DataType::Int64, true),
                Field::new("c", DataType::Int64, false),
            ]
        };
        let source = |table: &Arc<Changes>| RefreshSource {
            source: Arc::clone(table) as Arc<dyn ChangeSource>,
            range: SourceRange {
                from: None,
                to: TableVersion(to),
            },
        };
        RefreshRun {
            plan: physical((self.plan)()),
            worker: WorkerContext::new(Arc::new(MemoryTables::new())),
            eval: StreamAggregateEval::default(),
            late: self.late,
            sources: self.tables.iter().map(source).collect(),
            sink: MvSinkSpec {
                mv: "`db`.`mv`".to_owned(),
                sink_id: sink_id(),
                key: None,
                schema: Arc::new(Schema::new(columns)),
                target: MvTarget {
                    table_id: TABLE.to_owned(),
                    sink: Arc::clone(&self.view) as Arc<dyn MvSink>,
                },
                root: self.root.clone(),
                write: match ask {
                    Ask::Overwrite => MvWrite::Overwrite,
                    Ask::Delta | Ask::Hold => MvWrite::Delta {
                        checked: ViewVersion::Delta { version: 3 },
                    },
                },
                source_versions: BTreeMap::new(),
                lineage: None,
                max_attempts: None,
                check: None,
                memory: ConsumerHandle::register(Arc::clone(&pool), "view_commit", None),
            },
            source_versions: Box::new(|versions| {
                (versions.iter().enumerate())
                    .map(|(i, version)| (format!("t{i}"), version.0.to_string()))
                    .collect()
            }),
            hold: matches!(ask, Ask::Hold),
            snapshot_bytes: self.snapshot_bytes,
            parallelism: 2,
            settings: BTreeMap::new(),
            spark_line: "4.2".to_owned(),
            metadata: CheckpointMetadata {
                query_id: QueryId(7),
                created_at_ms: 1,
            },
            start: StartConfig {
                on_corrupt_checkpoint: OnCorruptCheckpoint::Fail,
                verify_state: VerifyDepth::Structure,
                max_failed_starts: 100,
                max_ancestors: 64,
                destructive_hold_back: false,
                state_format_version: 1,
                state_backends: self.state.names(),
                key_group_hash: 1,
                key_groups: 4096,
                plan_features: krishiv_plan_codec::ReaderFeatures::all(),
                sources: PlanSources::Unnamed(1),
                started_at_ms: 1_765_000_000_000,
                claim: WriterClaim::default(),
            },
            state: self.state.clone(),
            budget: InstanceBudget::new(64),
            pool,
            plan_features: BTreeSet::new(),
            query,
            executor,
            clock: Arc::new(SystemClock::default()),
        }
    }

    async fn try_refresh(&self, ask: Ask, to: i64) -> Result<RefreshEnd> {
        let end = run_refresh(self.run(ask, to), &self.env, |_| {}).await?;
        Ok(end.expect("nobody cancelled the refresh"))
    }

    async fn refresh(&self, ask: Ask, to: i64) -> RefreshEnd {
        self.try_refresh(ask, to).await.unwrap()
    }

    async fn names(&self, folder: &str) -> Vec<String> {
        let store: &dyn CheckpointStore = &self.root;
        store.list(folder).await.unwrap()
    }

    async fn end(&self, generation: u32) -> EndReason {
        let log = CheckpointLog::new(self.root.clone(), WriterId::random());
        let end = log.end(generation).await.unwrap().unwrap().unwrap();
        end.reason
    }

    /// The epochs of the table commits, with the version of the first table each names.
    fn commits(&self) -> Vec<(u64, String)> {
        self.view.commits()
    }
}

fn distinct_values() -> PhysNode {
    distinct(scan())
}

fn values(values: &[i64]) -> Rows {
    values.iter().map(|v| (vec![Some(*v)], 1)).collect()
}

fn commit(epoch: u64, versions: &str) -> (u64, String) {
    (epoch, versions.to_owned())
}

#[tokio::test]
async fn a_refresh_reads_what_changed_since_the_one_before() {
    let mv = Mv::new(distinct_values, 1);
    let first = mv.refresh(Ask::Overwrite, 0).await;
    assert_eq!(first.epoch, Some(EpochId::FIRST));
    assert_eq!(first.rows_read, [3]);
    assert!(!first.finished_open);
    assert_eq!(first.commit.unwrap().rows, 3);
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));

    let second = mv.refresh(Ask::Delta, 1).await;
    assert_eq!(second.rows_read, [2], "the changes only");
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
    let first = EpochId::FIRST.0;
    assert_eq!(
        mv.commits(),
        [commit(first, "t0@0"), commit(first + 1, "t0@1")]
    );
    for generation in [0, 1] {
        assert_eq!(mv.end(generation).await, EndReason::Graceful);
    }
    let warns = mv.env.warns.lock().unwrap().clone();
    assert!(warns.is_empty(), "{warns:?}");
}

/// Version 1 takes back a 9 that no version added.
const TAKES_BACK_TOO_MUCH: [&[(i64, i64)]; 3] = [&[(1, 1), (2, 1)], &[(9, -1), (4, 1)], &[(2, -1)]];

#[tokio::test]
async fn only_the_last_two_checkpoints_are_kept() {
    let versions: [&[(i64, i64)]; 6] = [
        &[(1, 1)],
        &[(2, 1)],
        &[(3, 1)],
        &[(4, 1)],
        &[(5, 1)],
        &[(6, 1)],
    ];
    let mv = Mv::over(distinct_values, 1, &versions);
    mv.refresh(Ask::Overwrite, 0).await;
    for to in 1..6 {
        mv.refresh(Ask::Delta, to).await;
    }
    let log = CheckpointLog::new(mv.root.clone(), WriterId::random());
    let mut view = log.view().await.unwrap();
    log.extend(&mut view).await.unwrap();
    while log.read_next(&mut view).await.unwrap() {}
    assert_eq!(view.candidates().count(), 2);
    assert_eq!(mv.view.rows(), values(&[1, 2, 3, 4, 5, 6]));
}

/// The state instances under `dir`, each with a file in it.
#[cfg(feature = "slatedb")]
fn instances(dir: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut level = vec![dir.to_path_buf()];
    // state / operator / key groups / instance
    for _ in 0..4 {
        level = (level.iter())
            .flat_map(|dir| std::fs::read_dir(dir).unwrap())
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir())
            .collect();
    }
    // A local store leaves the empty folders of deleted files.
    let has_files = |path: &std::path::PathBuf| {
        (std::fs::read_dir(path.join("manifest"))).is_ok_and(|mut files| files.next().is_some())
    };
    level.into_iter().filter(has_files).collect()
}

/// Each refresh opens its state anew, so a failed one leaves state that nothing reads: the next one deletes it.
#[cfg(feature = "slatedb")]
#[tokio::test]
async fn the_state_of_a_failed_refresh_is_deleted_by_the_next_one() {
    use krishiv_state::{SlateDbBackend, SlateDbOptions};
    let dir = tempfile::tempdir().unwrap();
    let options = SlateDbOptions::default();
    let mut mv = Mv::over(distinct_values, 1, &TAKES_BACK_TOO_MUCH);
    mv.state = QueryState::slatedb(SlateDbBackend::local(dir.path(), &options).unwrap());
    mv.refresh(Ask::Overwrite, 0).await;
    let first = instances(dir.path());
    mv.try_refresh(Ask::Delta, 1).await.unwrap_err();
    let after_failure = instances(dir.path());
    let failed: Vec<_> = after_failure.difference(&first).collect();
    assert!(!failed.is_empty(), "the failed refresh opened its state");

    mv.late = LateRetraction::WarnDrop;
    mv.refresh(Ask::Delta, 1).await;
    let now = instances(dir.path());
    assert!(failed.iter().all(|path| !now.contains(*path)), "{now:?}");
    assert!(first.is_subset(&now), "the kept checkpoint still needs it");
    assert_eq!(mv.view.rows(), values(&[1, 2, 4]));
}

#[tokio::test]
async fn a_late_retraction_fails_the_refresh_unless_it_may_be_dropped() {
    for late in [LateRetraction::Error, LateRetraction::FullRefresh] {
        let mut mv = Mv::over(distinct_values, 1, &TAKES_BACK_TOO_MUCH);
        mv.late = late;
        mv.refresh(Ask::Overwrite, 0).await;
        let error = mv.try_refresh(Ask::Delta, 1).await.unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivIvmLateRetraction);
        assert_eq!(mv.view.rows(), values(&[1, 2]), "nothing is committed");
    }
}

#[tokio::test]
async fn a_dropped_late_retraction_is_counted_and_told_once() {
    let mut mv = Mv::over(distinct_values, 1, &TAKES_BACK_TOO_MUCH);
    mv.late = LateRetraction::WarnDrop;
    assert_eq!(mv.refresh(Ask::Overwrite, 0).await.late_dropped, 0);
    assert_eq!(mv.refresh(Ask::Delta, 1).await.late_dropped, 1);
    assert_eq!(mv.view.rows(), values(&[1, 2, 4]));
    assert_eq!(mv.refresh(Ask::Delta, 2).await.late_dropped, 0, "not again");
    assert_eq!(mv.view.rows(), values(&[1, 4]));
    let warns = mv.env.warns.lock().unwrap().clone();
    assert_eq!(warns.len(), 1, "{warns:?}");
    assert!(warns[0].contains("dropped 1 late"), "{warns:?}");
}

#[tokio::test]
async fn a_join_reads_each_of_its_tables_from_its_own_version() {
    let mv = Mv::new(joined, 2);
    mv.refresh(Ask::Overwrite, 0).await;
    let expected = rows(&[([1, 1], 1), ([2, 4], 1), ([3, 1], 1)]);
    assert_eq!(mv.view.rows(), expected);

    let mut run = mv.run(Ask::Delta, 1);
    run.sources[1].range.to = TableVersion(0);
    let end = run_refresh(run, &mv.env, |_| {}).await.unwrap().unwrap();
    assert_eq!(end.rows_read, [2, 0]);
    assert_eq!(mv.view.rows(), rows(&[([1, 1], 1), ([3, 1], 1)]));
    assert_eq!(
        mv.commits().last().unwrap().1,
        "t0@1 t1@0",
        "each version in the order of the scans"
    );

    mv.refresh(Ask::Delta, 1).await;
    let expected = rows(&[([1, 1], 1), ([3, 1], 1), ([4, 1], 1)]);
    assert_eq!(mv.view.rows(), expected);
}

#[tokio::test]
async fn without_a_change_no_epoch_runs() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 1).await;
    let end = mv.refresh(Ask::Delta, 1).await;
    assert_eq!((end.epoch, end.commit), (None, None));
    assert_eq!(mv.commits().len(), 1);

    // Also from a checkpoint whose record does not name where the table's reading began.
    mv.refresh(Ask::Delta, 2).await;
    let end = mv.refresh(Ask::Delta, 2).await;
    assert_eq!((end.epoch, end.commit), (None, None));
    assert_eq!(mv.commits().len(), 2);

    let error = mv.try_refresh(Ask::Delta, 0).await.unwrap_err();
    assert!(error.to_string().contains("already read"), "{error}");
}

#[tokio::test]
async fn a_table_commit_a_crash_cut_off_is_made_before_anything_else() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    mv.view.broken.store(true, Ordering::Relaxed);
    mv.try_refresh(Ask::Delta, 1).await.unwrap_err();
    assert!(matches!(mv.end(1).await, EndReason::Failed { .. }));
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));
    mv.view.broken.store(false, Ordering::Relaxed);

    let error = mv.try_refresh(Ask::Hold, 2).await.unwrap_err();
    assert!(error.to_string().contains("leaves the table alone"));

    let end = mv.refresh(Ask::Delta, 2).await;
    assert!(end.finished_open);
    assert_eq!(end.rows_read, [0], "nothing is read again");
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
    assert_eq!(
        mv.commits().last().unwrap(),
        &commit(EpochId::FIRST.0 + 1, "t0@1"),
        "the versions of the refresh that crashed"
    );

    let end = mv.refresh(Ask::Delta, 2).await;
    assert!(!end.finished_open);
    assert_eq!(mv.view.rows(), values(&[1, 3, 4, 5]));
}

/// The table has the commit and the checkpoint does not know.
#[tokio::test]
async fn a_table_commit_that_landed_is_not_made_twice() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    mv.refresh(Ask::Delta, 1).await;
    let markers = mv.names("commits/").await;
    let store: &dyn CheckpointStore = &mv.root;
    store.delete(markers.last().unwrap()).await.unwrap();

    let end = mv.refresh(Ask::Delta, 1).await;
    assert!(end.finished_open);
    assert!(matches!(
        end.commit.unwrap().commit,
        SinkCommit::NoOp { .. }
    ));
    assert_eq!(mv.commits().len(), 2);
    assert_eq!(mv.names("commits/").await, markers);
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
}

#[tokio::test]
async fn an_epoch_without_a_checkpoint_runs_again_at_its_own_versions() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    mv.tables[0].broken.store(true, Ordering::Relaxed);
    mv.try_refresh(Ask::Delta, 1).await.unwrap_err();
    mv.tables[0].broken.store(false, Ordering::Relaxed);

    let end = mv.refresh(Ask::Delta, 2).await;
    assert!(end.finished_open);
    assert_eq!(end.rows_read, [2]);
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
    assert_eq!(
        mv.commits().last().unwrap(),
        &commit(EpochId::FIRST.0 + 1, "t0@1")
    );
}

/// The same for the first refresh, which has no checkpoint to go on from.
#[tokio::test]
async fn a_first_refresh_that_failed_runs_again() {
    let mv = Mv::new(distinct_values, 1);
    mv.tables[0].broken.store(true, Ordering::Relaxed);
    mv.try_refresh(Ask::Overwrite, 0).await.unwrap_err();
    mv.tables[0].broken.store(false, Ordering::Relaxed);
    let end = mv.refresh(Ask::Overwrite, 1).await;
    assert!(end.finished_open);
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));
    assert_eq!(mv.commits(), [commit(EpochId::FIRST.0, "t0@0")]);
}

/// The changes of a later epoch are not the view: they must not replace its rows.
#[tokio::test]
async fn a_later_refresh_never_replaces_the_table() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    for to in [0, 1] {
        let error = mv.try_refresh(Ask::Overwrite, to).await.unwrap_err();
        assert!(error.to_string().contains("replaces the table"), "{error}");
    }
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));
    mv.refresh(Ask::Delta, 1).await;
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
}

#[tokio::test]
async fn held_changes_reach_the_table_in_one_commit_with_the_next_ones() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    let held = mv.refresh(Ask::Hold, 1).await;
    assert_eq!((held.commit, held.rows_read), (None, vec![2]));
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));
    let staged = mv.names("sinks/").await;
    assert!(!staged.is_empty());

    mv.refresh(Ask::Delta, 2).await;
    assert_eq!(mv.view.rows(), values(&[1, 3, 4, 5]));
    let first = EpochId::FIRST.0;
    assert_eq!(
        mv.commits(),
        [commit(first, "t0@0"), commit(first + 2, "t0@2")]
    );
    let left = mv.names("sinks/").await;
    assert!(
        staged.iter().all(|name| !left.contains(name)),
        "the files of the held changes are deleted once the table has them"
    );
}

#[tokio::test]
async fn held_changes_reach_the_table_without_new_ones() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    mv.refresh(Ask::Hold, 1).await;
    let end = mv.refresh(Ask::Delta, 1).await;
    assert_eq!(end.epoch, None);
    assert!(!end.finished_open);
    assert!(end.commit.is_some());
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));

    // The checkpoint still lists them; the marker says that the table has them.
    let end = mv.refresh(Ask::Delta, 2).await;
    assert!(!end.finished_open);
    assert_eq!(mv.view.rows(), values(&[1, 3, 4, 5]));
    assert_eq!(mv.commits().len(), 3);
}

#[tokio::test]
async fn a_checkpoint_without_the_state_of_the_plan_is_refused() {
    let mut mv = Mv::new(scan, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    mv.plan = distinct_values;
    let error = mv.try_refresh(Ask::Delta, 1).await.unwrap_err();
    assert!(state_does_not_fit(&error), "{error}");
    assert_eq!(mv.commits().len(), 1);
}

/// A checkpoint folder that is gone looks like one no refresh has used. Reading the tables from their start would
/// add all their rows to the view again, with state or without.
#[tokio::test]
async fn changes_are_not_read_over_a_checkpoint_that_is_gone() {
    for plan in [scan as fn() -> PhysNode, distinct_values] {
        let mut mv = Mv::new(plan, 1);
        mv.refresh(Ask::Overwrite, 0).await;
        let rows = mv.view.rows();
        mv.root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q"));
        for ask in [Ask::Delta, Ask::Hold] {
            let error = mv.try_refresh(ask, 1).await.unwrap_err();
            assert!(state_does_not_fit(&error), "{error}");
        }
        assert_eq!(mv.view.rows(), rows);
        assert_eq!(mv.commits().len(), 1);
    }
}

/// No checkpoint names the state a failed attempt left, so only a sweep of a later refresh can remove it.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_refresh_removes_the_state_of_an_attempt_that_failed() {
    use futures::TryStreamExt as _;
    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::ObjectStore as _;

    let store = Arc::new(InMemory::new());
    let mut mv = Mv::new(distinct_values, 1);
    mv.state = QueryState::slatedb(SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(&store) as _),
        Path::from("q"),
        &SlateDbOptions {
            block_cache_bytes: 1 << 20,
            ..SlateDbOptions::default()
        },
    ));
    let files_of = async |generation: u32| {
        let all: Vec<_> = store.list(None).try_collect().await.unwrap();
        let instance = format!("/g{generation}-");
        (all.iter())
            .filter(|file| file.location.as_ref().contains(&instance))
            .count()
    };

    mv.tables[0].broken.store(true, Ordering::Relaxed);
    mv.try_refresh(Ask::Overwrite, 0).await.unwrap_err();
    assert!(files_of(0).await > 0, "the attempt opened its state");

    mv.tables[0].broken.store(false, Ordering::Relaxed);
    mv.refresh(Ask::Overwrite, 0).await;
    assert_eq!(files_of(0).await, 0);
    assert!(files_of(1).await > 0);
    mv.refresh(Ask::Delta, 1).await;
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
}

#[tokio::test]
async fn a_cancelled_refresh_changes_nothing_and_the_next_one_does_its_work() {
    let mv = Mv::new(distinct_values, 1);
    mv.refresh(Ask::Overwrite, 0).await;
    let run = mv.run(Ask::Delta, 1);
    let end = run_refresh(run, &mv.env, |cancel| cancel.cancel()).await;
    assert_eq!(end.unwrap(), None);
    assert_eq!(mv.view.rows(), values(&[1, 2, 3]));
    mv.refresh(Ask::Delta, 1).await;
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
}

#[tokio::test]
async fn a_plan_with_more_scans_than_sources_is_an_internal_error() {
    let mv = Mv::new(joined, 1);
    mv.try_refresh(Ask::Overwrite, 0).await.unwrap_err();
    let mv = Mv::new(distinct_values, 2);
    mv.try_refresh(Ask::Overwrite, 0).await.unwrap_err();
}

/// Only the tables have versions and rows read; the constant's rows come once, also when the tables take several
/// epochs.
#[tokio::test]
async fn a_constant_relation_is_read_by_the_first_refresh_only() {
    fn plan() -> PhysNode {
        distinct(union(vec![numbers(1), scan()]))
    }
    for snapshot_bytes in [None, Some(10)] {
        let mut mv = Mv::new(plan, 1);
        mv.snapshot_bytes = snapshot_bytes;
        mv.refresh(Ask::Overwrite, 0).await;
        assert_eq!(mv.view.rows(), values(&[0, 1, 2, 3]));
        let second = mv.refresh(Ask::Delta, 1).await;
        assert_eq!(second.rows_read, [2], "the changes of the table");
        assert_eq!(mv.view.rows(), values(&[0, 1, 3, 4]));
        let versions: Vec<_> = mv.commits().into_iter().map(|(_, v)| v).collect();
        assert_eq!(versions, ["t0@0", "t0@1"]);
        // Nothing changed since.
        assert_eq!(mv.refresh(Ask::Delta, 1).await.epoch, None);
    }
}

/// A first refresh in several epochs writes the table once, with the rows of one that reads all at once.
#[tokio::test]
async fn a_first_refresh_in_parts_is_one_table_commit() {
    for (plan, tables) in [(distinct_values as fn() -> PhysNode, 1), (joined, 2)] {
        let whole = Mv::new(plan, tables);
        whole.refresh(Ask::Overwrite, 2).await;
        let mut parts = Mv::new(plan, tables);
        parts.snapshot_bytes = Some(10);
        let end = parts.refresh(Ask::Overwrite, 2).await;
        let last = EpochId(EpochId::FIRST.0 + 2);
        assert_eq!((end.epoch, end.finished_open), (Some(last), false));
        assert_eq!(parts.view.rows(), whole.view.rows());
        let commits: Vec<u64> = parts.commits().iter().map(|(epoch, _)| *epoch).collect();
        assert_eq!(commits, [last.0]);

        // The state is that of the version, so changes go on from it.
        parts.refresh(Ask::Delta, 2).await;
        assert_eq!(parts.view.rows(), whole.view.rows());
    }
}

/// What a crash left of the first refresh is read on at its version, and never shown before it is whole.
#[tokio::test]
async fn an_interrupted_first_refresh_goes_on_at_its_version() {
    let mut mv = Mv::new(distinct_values, 1);
    mv.snapshot_bytes = Some(10);
    for readable in [1, 0] {
        // The first run stops in its second epoch, the next before it reads anything more.
        mv.tables[0].readable.store(readable, Ordering::Relaxed);
        mv.try_refresh(Ask::Overwrite, 1).await.unwrap_err();
        assert_eq!(mv.view.rows(), Rows::new());
        assert_eq!(mv.commits(), []);
    }
    mv.tables[0].readable.store(1, Ordering::Relaxed);
    let end = mv.refresh(Ask::Overwrite, 2).await;
    assert!(end.finished_open, "version 2 is not read yet");
    assert_eq!(mv.view.rows(), values(&[1, 3, 4]));
    assert_eq!(mv.commits(), [commit(EpochId::FIRST.0 + 1, "t0@1")]);

    mv.tables[0].readable.store(usize::MAX, Ordering::Relaxed);
    mv.refresh(Ask::Delta, 2).await;
    assert_eq!(mv.view.rows(), values(&[1, 3, 4, 5]));
}

/// The commit after the last part failed: the next refresh writes the rows of every part.
#[tokio::test]
async fn the_commit_of_a_first_refresh_in_parts_is_finished_by_the_next() {
    let mut mv = Mv::new(distinct_values, 1);
    mv.snapshot_bytes = Some(10);
    mv.view.broken.store(true, Ordering::Relaxed);
    mv.try_refresh(Ask::Overwrite, 2).await.unwrap_err();
    mv.view.broken.store(false, Ordering::Relaxed);
    let end = mv.refresh(Ask::Overwrite, 2).await;
    assert!(end.finished_open);
    assert_eq!(mv.view.rows(), values(&[1, 3, 4, 5]));
    assert_eq!(mv.commits(), [commit(EpochId::FIRST.0 + 2, "t0@2")]);
}
