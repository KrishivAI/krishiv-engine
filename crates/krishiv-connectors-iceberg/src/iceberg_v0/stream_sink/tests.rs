// SPDX-License-Identifier: Apache-2.0
//! The sink against a catalog that applies each request: epochs commit once and read back, a crash
//! at each step between prepare and commit neither loses nor doubles rows, a replaced run is
//! refused, and a restart deletes only what no checkpoint names.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use iceberg::spec::{NestedField, NestedFieldRef, PrimitiveType, StructType, TableMetadata, Type};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::ErrorClass;
use krishiv_exec::testing::standalone_task_context;
use krishiv_stream::{ReleasedThrough, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, TaskId};

use super::super::commit::{CommitOutcome, CommitTable};
use super::super::provider_tests::{Env, env, ixn_schema};
use super::super::sink_tests::{
    Catalog, create, expected, local_path, parquet_files, range, read_back,
};
use super::*;

const QUERY: QueryId = QueryId(7);

/// A catalog whose next answer is lost after the request was applied.
struct Lossy {
    inner: Arc<Catalog>,
    lose: AtomicBool,
}

#[async_trait]
impl CommitTable for Lossy {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let outcome = self.inner.commit(requirements, updates).await;
        if self.lose.swap(false, Ordering::SeqCst) {
            return CommitOutcome::Unknown("the answer was lost".to_owned());
        }
        outcome
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        self.inner.load(all_snapshots).await
    }
}

struct Fixture {
    env: Env,
    catalog: Arc<Catalog>,
    lossy: Arc<Lossy>,
}

fn options() -> StreamSinkOptions {
    StreamSinkOptions::new(QUERY, SinkId::default_single())
}

impl Fixture {
    fn new(partitioned: bool) -> Self {
        Self::with(partitioned, &[])
    }

    fn with(partitioned: bool, properties: &[(&str, &str)]) -> Self {
        let env = env();
        let table = create(&env, ixn_schema(), partitioned, properties);
        Self::over(env, &table)
    }

    /// A table of format version 1.
    fn v1() -> Self {
        let env = env();
        let table = super::super::append_tests::create(&env, 1);
        Self::over(env, &table)
    }

    fn over(env: Env, table: &iceberg::table::Table) -> Self {
        let catalog = Catalog::new(table);
        let lossy = Arc::new(Lossy {
            inner: Arc::clone(&catalog),
            lose: AtomicBool::new(false),
        });
        Self {
            env,
            catalog,
            lossy,
        }
    }

    fn table(&self) -> IcebergTable {
        self.env
            .rt
            .block_on(IcebergTable::load(
                &self.env.reg,
                &self.catalog.location(),
                "db",
                "t",
            ))
            .unwrap()
    }

    /// The sink as a start of the query opens it.
    fn sink(&self, options: StreamSinkOptions) -> IcebergStreamSink {
        self.table()
            .with_committer(Arc::clone(&self.lossy) as Arc<dyn CommitTable>)
            .stream_sink(options)
            .unwrap()
    }

    /// The sink as a start opens it that reads only what the table holds now, also after a test
    /// changed the catalog's metadata by hand.
    fn restarted(&self) -> IcebergStreamSink {
        let (metadata, location) = self.catalog.state();
        let (folder, _) = location.rsplit_once('/').unwrap();
        let count = metadata.snapshots().len();
        let location = format!("{folder}/restored-{count}.metadata.json");
        let json = serde_json::to_vec(&metadata).unwrap();
        std::fs::write(local_path(&location), json).unwrap();
        self.catalog.restore((metadata, location));
        self.sink(options())
    }

    /// One task of run `generation` writes `from..to` and prepares `epoch`.
    fn prepare(
        &self,
        sink: &IcebergStreamSink,
        generation: u32,
        epoch: u64,
        (from, to): (i64, i64),
    ) -> PreparedTxn {
        let mut writer = sink.writer(&context(generation)).unwrap();
        self.env.rt.block_on(async {
            if from < to {
                writer.write(&Batch::new(range(from, to))).await.unwrap();
            }
            writer.prepare(EpochId(epoch)).await.unwrap()
        })
    }

    fn commit(
        &self,
        sink: &IcebergStreamSink,
        epoch: u64,
        recovered: bool,
        txns: &[PreparedTxn],
    ) -> Result<StreamCommitOutcome, KrishivError> {
        let key = StreamCommit {
            query_id: QUERY,
            sink_id: SinkId::default_single(),
            c: EpochId(epoch),
            committed_through: epoch.checked_sub(1).map(EpochId),
            recovered,
            recovered_set_has_files: recovered && txns.iter().any(|t| t.has_file_actions),
        };
        self.env.rt.block_on(sink.commit(key, txns.to_vec()))
    }

    /// The restart of run `generation` deletes what older runs left, but not `keep`.
    fn recover(
        &self,
        sink: &IcebergStreamSink,
        generation: u32,
        committed_through: Option<u64>,
        keep: &[PreparedTxn],
    ) -> LeftStaged {
        let through = (committed_through, committed_through);
        self.recover_after(sink, generation, through, keep)
    }

    /// As `recover`, with the newest epoch the sink committed and the newest one that is closed.
    fn recover_after(
        &self,
        sink: &IcebergStreamSink,
        generation: u32,
        (committed, closed): (Option<u64>, Option<u64>),
        keep: &[PreparedTxn],
    ) -> LeftStaged {
        let writers = BTreeSet::from([WRITER]);
        let sink_id = SinkId::default_single();
        let cleanup = StagedCleanup {
            generation,
            writer: WRITER,
            committed_through: committed.map(EpochId),
            closed_through: closed.map(EpochId),
            floor: None,
            keep,
            writers: &writers,
        };
        self.env
            .rt
            .block_on(sink.recover(QUERY, &sink_id, cleanup))
            .unwrap()
    }

    fn rows(&self) -> Vec<String> {
        read_back(&self.env, &self.catalog)
    }

    fn files(&self) -> usize {
        parquet_files(&self.env, false).len()
    }

    /// The Avro files that are not manifests.
    fn avro_files(&self) -> usize {
        fn count(dir: &std::path::Path) -> usize {
            let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
            entries
                .map(|p| {
                    if p.is_dir() {
                        return if p.ends_with("metadata") {
                            0
                        } else {
                            count(&p)
                        };
                    }
                    usize::from(p.extension().is_some_and(|x| x == "avro"))
                })
                .sum()
        }
        count(self.env.dir.path())
    }

    fn snapshots(&self) -> usize {
        self.catalog.metadata().snapshots().len()
    }
}

const WRITER: WriterId = WriterId([1; 16]);

fn context(generation: u32) -> StreamTaskContext {
    StreamTaskContext {
        query: QUERY,
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation,
        conf: Arc::default(),
        key_groups: 0..1,
        released: ReleasedThrough::default(),
        first_epoch: krishiv_types::stream::EpochId(0),
        writer: WRITER,
        exec: standalone_task_context().unwrap(),
    }
}

#[test]
fn epochs_append_and_read_back() {
    for partitioned in [false, true] {
        let f = Fixture::new(partitioned);
        let sink = f.sink(options());
        for (epoch, rows) in [(0, (0, 10)), (1, (10, 25))] {
            let txn = f.prepare(&sink, 1, epoch, rows);
            assert!(txn.has_file_actions);
            let done = f.commit(&sink, epoch, false, &[txn]).unwrap();
            assert_eq!(done, StreamCommitOutcome::Committed);
        }
        assert_eq!(f.rows(), expected(0..25));
        assert_eq!(f.snapshots(), 2);
    }
}

#[test]
fn prepared_rows_are_invisible_until_the_epoch_commits() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    assert_eq!((f.files(), f.snapshots()), (1, 0));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    assert_eq!(f.rows(), expected(0..10));
}

#[test]
fn a_crash_between_prepare_and_commit_loses_and_doubles_nothing() {
    let f = Fixture::new(true);
    let first = f.sink(options());
    let done = f.prepare(&first, 1, 0, (0, 10));
    f.commit(&first, 0, false, &[done]).unwrap();
    // The checkpoint of epoch 1 is durable; the run dies before its commit.
    let pending = f.prepare(&first, 1, 1, (10, 20));
    drop(first);

    let second = f.sink(options());
    let left = f.recover(&second, 2, Some(0), std::slice::from_ref(&pending));
    assert_eq!(left, LeftStaged::default());
    let done = f.commit(&second, 1, true, std::slice::from_ref(&pending));
    assert_eq!(done.unwrap(), StreamCommitOutcome::Committed);
    assert_eq!(f.rows(), expected(0..20));

    // A second restart from the same checkpoint finds the epoch in the table.
    let third = f.sink(options());
    f.recover(&third, 3, Some(0), std::slice::from_ref(&pending));
    let again = f.commit(&third, 1, true, &[pending]).unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    let next = f.prepare(&third, 3, 2, (20, 30));
    f.commit(&third, 2, false, &[next]).unwrap();
    assert_eq!(f.rows(), expected(0..30));
}

#[test]
fn a_crash_before_the_checkpoint_deletes_the_files_and_the_epoch_runs_again() {
    let f = Fixture::new(false);
    let first = f.sink(options());
    let done = f.prepare(&first, 1, 0, (0, 10));
    f.commit(&first, 0, false, &[done]).unwrap();
    // The files of epoch 1 were written by a task that knows epoch 0 is released.
    let ctx = context(1);
    ctx.released.raise(EpochId(0));
    let mut writer = first.writer(&ctx).unwrap();
    f.env.rt.block_on(async {
        writer.write(&Batch::new(range(10, 20))).await.unwrap();
        writer.prepare(EpochId(1)).await.unwrap()
    });
    assert_eq!(f.files(), 2);

    let second = f.sink(options());
    assert_eq!(f.recover(&second, 2, Some(0), &[]), LeftStaged::default());
    assert_eq!(f.files(), 1);
    let again = f.prepare(&second, 2, 1, (10, 20));
    f.commit(&second, 1, false, &[again]).unwrap();
    assert_eq!(f.rows(), expected(0..20));
}

/// Two tables may have one `write.data.path`: a restart deletes only the files for its own.
#[test]
fn a_restart_leaves_the_files_of_another_table_in_its_folder() {
    let f = Fixture::new(false);
    let first = f.sink(options());
    let txn = f.prepare(&first, 1, 0, (0, 10));
    let own = staged_at(&txn);
    let id = names::table_id(&f.catalog.metadata());
    let other = local_path(&own.replace(&id, &"0".repeat(32)));
    std::fs::copy(local_path(&own), &other).unwrap();

    let second = f.sink(options());
    assert_eq!(f.recover(&second, 2, None, &[]), LeftStaged::default());
    assert!(!std::fs::exists(local_path(&own)).unwrap());
    assert!(std::fs::exists(&other).unwrap());
}

fn assert_mark_lost(done: Result<StreamCommitOutcome, KrishivError>) {
    let error = done.unwrap_err();
    let class = ErrorClass::KrishivStreamCommitMarkLost;
    assert_eq!(error.error_class(), class, "{error}");
}

/// The table is put back to an older snapshot after a clean stop: nothing waits for a commit, and
/// the next epoch's mark would hide the epoch that is gone.
#[test]
fn a_rollback_after_a_clean_stop_stops_the_query_until_the_option_is_set() {
    // Back to the first epoch's snapshot, and to a table without any.
    for back in [1, 0] {
        for on_lost in [OnLostMark::Commit, OnLostMark::Skip] {
            let f = Fixture::new(false);
            let first = f.sink(options());
            let mut states = vec![f.catalog.state()];
            for epoch in 0..2 {
                let from = i64::try_from(epoch).unwrap() * 10;
                let txn = f.prepare(&first, 1, epoch, (from, from + 10));
                f.commit(&first, epoch, false, &[txn]).unwrap();
                states.push(f.catalog.state());
            }
            f.catalog.restore(states.swap_remove(back));
            let kept = i64::try_from(back).unwrap() * 10;

            let second = f.sink(options());
            f.recover(&second, 2, Some(1), &[]);
            let next = f.prepare(&second, 2, 2, (20, 30));
            assert_mark_lost(f.commit(&second, 2, false, std::slice::from_ref(&next)));
            // A recovered epoch without rows would hide it as well.
            let empty = f.prepare(&second, 2, 2, (0, 0));
            assert_mark_lost(f.commit(&second, 2, true, &[empty]));
            assert_eq!(f.snapshots(), back, "nothing is committed");

            // The next start has the epoch in its checkpoint and asks the option.
            let mut o = options();
            o.on_lost_mark = on_lost;
            let third = f.sink(o);
            f.commit(&third, 2, true, &[next]).unwrap();
            let last = f.prepare(&f.sink(options()), 3, 3, (30, 40));
            f.commit(&f.sink(options()), 3, false, &[last]).unwrap();
            let written = if on_lost == OnLostMark::Commit {
                20..40
            } else {
                30..40
            };
            assert_eq!(f.rows(), expected((0..kept).chain(written)));
        }
    }
}

/// Appends `from..to` as another query, which knows nothing of this one's mark.
fn append_as_another(f: &Fixture, epoch: u64, (from, to): (i64, i64)) {
    let other = QueryId(8);
    let mut o = options();
    o.query_id = other;
    let sink = f.sink(o);
    let mut ctx = context(1);
    ctx.query = other;
    let mut writer = sink.writer(&ctx).unwrap();
    let txn = f.env.rt.block_on(async {
        writer.write(&Batch::new(range(from, to))).await.unwrap();
        writer.prepare(EpochId(epoch)).await.unwrap()
    });
    let key = StreamCommit {
        query_id: other,
        sink_id: SinkId::default_single(),
        c: EpochId(epoch),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    };
    f.env.rt.block_on(sink.commit(key, vec![txn])).unwrap();
}

/// `base` after `expire_snapshots` removed the snapshot `id`.
fn without(base: TableMetadata, id: i64) -> TableMetadata {
    let builder = base.into_builder(None).remove_snapshots(&[id]);
    builder.build().unwrap().metadata
}

/// `base` with `main` set to the snapshot `id`.
fn put_back(base: TableMetadata, id: i64) -> TableMetadata {
    let kept = iceberg::spec::SnapshotRetention::branch(None, None, None);
    let main = iceberg::spec::SnapshotReference::new(id, kept);
    let builder = base.into_builder(None).set_ref("main", main).unwrap();
    builder.build().unwrap().metadata
}

/// The branch is put back below the mark, and its own history has a gap from an expiry long ago:
/// the snapshot with the mark is still in the table, newer than all that the branch holds.
#[test]
fn a_rollback_over_an_expired_history_is_a_lost_mark() {
    let f = Fixture::new(false);
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    append_as_another(&f, 0, (0, 10));
    let oldest = head();
    append_as_another(&f, 1, (10, 20));
    let back = head();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (20, 30));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = head();
    let (metadata, location) = f.catalog.state();
    let metadata = without(metadata, oldest);
    f.catalog
        .restore((put_back(metadata.clone(), back), location.clone()));
    let next = f.prepare(&sink, 1, 1, (30, 40));
    assert_mark_lost(f.commit(&sink, 1, false, std::slice::from_ref(&next)));

    // The mark below the gap, kept by a tag, is older than what the branch holds: no rollback.
    f.catalog.restore((metadata, location));
    append_as_another(&f, 2, (40, 50));
    let gone = head();
    append_as_another(&f, 3, (50, 60));
    let tag = iceberg::spec::SnapshotReference::new(
        marked,
        iceberg::spec::SnapshotRetention::Tag {
            max_ref_age_ms: None,
        },
    );
    let (metadata, location) = f.catalog.state();
    let builder = metadata.into_builder(None).set_ref("kept", tag).unwrap();
    let metadata = without(builder.build().unwrap().metadata, gone);
    assert!(metadata.snapshot_by_id(marked).is_some());
    f.catalog.restore((metadata, location));
    let done = f.commit(&sink, 1, false, &[next]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(f.rows(), expected(0..60));
}

/// The branch is put back below the mark, another writer commits, and the snapshot that both grew
/// from expires: the one with the mark is older than all that the branch holds, but not below it.
#[test]
fn a_rollback_below_an_expired_parent_is_a_lost_mark() {
    let f = Fixture::new(false);
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    append_as_another(&f, 0, (0, 10));
    let parent = head();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (10, 20));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = head();
    let (metadata, location) = f.catalog.state();
    f.catalog.restore((put_back(metadata, parent), location));
    append_as_another(&f, 1, (20, 30));
    let (metadata, location) = f.catalog.state();
    let metadata = without(metadata, parent);
    assert!(metadata.snapshot_by_id(marked).is_some());
    f.catalog.restore((metadata, location));
    let sibling = head();
    let next = f.prepare(&sink, 1, 1, (30, 40));
    // A start that has seen no more than this.
    assert_mark_lost(f.commit(&f.restarted(), 1, false, &[next]));
    assert_eq!(head(), sibling, "nothing is committed");
}

/// As above, but the snapshot with the mark grew from another one, which expired too: the history
/// of the mark and that of the branch share no snapshot that is known.
#[test]
fn a_rollback_past_two_expired_snapshots_is_a_lost_mark() {
    let f = Fixture::new(false);
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    append_as_another(&f, 0, (0, 10));
    let oldest = head();
    append_as_another(&f, 1, (10, 20));
    let parent = head();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (20, 30));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = head();
    let (metadata, location) = f.catalog.state();
    f.catalog.restore((put_back(metadata, oldest), location));
    append_as_another(&f, 2, (30, 40));
    let (metadata, location) = f.catalog.state();
    let metadata = without(without(metadata, parent), oldest);
    assert!(metadata.snapshot_by_id(marked).is_some());
    f.catalog.restore((metadata, location));
    let sibling = head();
    let next = f.prepare(&sink, 1, 1, (40, 50));
    // A start that has seen no more than this.
    assert_mark_lost(f.commit(&f.restarted(), 1, false, &[next]));
    assert_eq!(head(), sibling, "nothing is committed");
}

/// The branch is put back below the mark, and the snapshots around it expire, so that a number is
/// free above it. A tagged snapshot made on top of the same expired one shows that this one is
/// older than the mark.
#[test]
fn a_rollback_that_a_kept_sibling_shows_is_a_lost_mark() {
    let f = Fixture::new(false);
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    let back_to = |id: i64| {
        let (metadata, location) = f.catalog.state();
        f.catalog.restore((put_back(metadata, id), location));
    };
    append_as_another(&f, 0, (0, 10));
    let parent = head();
    append_as_another(&f, 1, (10, 20));
    let kept = head();
    back_to(parent);
    append_as_another(&f, 2, (20, 30));
    let below = head();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (30, 40));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = head();
    append_as_another(&f, 3, (40, 50));
    let above = head();
    back_to(parent);
    append_as_another(&f, 4, (50, 60));
    let sibling = head();
    let (metadata, location) = f.catalog.state();
    let expired = [parent, below, above].into_iter().fold(metadata, without);
    assert!(expired.snapshot_by_id(marked).is_some());
    assert!(expired.snapshot_by_id(kept).is_some());
    let next = f.prepare(&sink, 1, 1, (60, 70));
    f.catalog.restore((expired.clone(), location.clone()));
    // A start that has seen no more than this.
    let fresh = f.restarted();
    assert_mark_lost(f.commit(&fresh, 1, false, std::slice::from_ref(&next)));
    assert_eq!(head(), sibling, "nothing is committed");

    // Without it, the free number may be the expired one's, and the mark below it: no proof.
    f.catalog.restore((without(expired, kept), location));
    // Only the sink that saw the history knows.
    assert_mark_lost(f.commit(&sink, 1, false, std::slice::from_ref(&next)));
    let done = f.commit(&f.restarted(), 1, false, &[next]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
}

/// Format version 1 has only timestamps, and a writer's clock may be behind: a kept sibling of the
/// expired parent that looks older than the mark below that parent is no rollback.
#[test]
fn a_version_1_sibling_with_a_late_clock_is_no_lost_mark() {
    let f = Fixture::v1();
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = head();
    append_as_another(&f, 1, (10, 20));
    let parent = head();
    append_as_another(&f, 2, (20, 30));
    let sibling = head();
    let (metadata, location) = f.catalog.state();
    f.catalog.restore((put_back(metadata, parent), location));
    append_as_another(&f, 3, (30, 40));
    let (metadata, location) = f.catalog.state();
    let at = metadata.snapshot_by_id(marked).unwrap().timestamp_ms();
    let mut json = serde_json::to_value(without(metadata, parent)).unwrap();
    assert_eq!(json["format-version"], 1);
    for snapshot in json["snapshots"].as_array_mut().unwrap() {
        if snapshot["snapshot-id"] == sibling {
            snapshot["timestamp-ms"] = (at - 1).into();
        }
    }
    let skewed: TableMetadata = serde_json::from_value(json).unwrap();
    assert!(skewed.snapshot_by_id(marked).is_some());
    assert_eq!(
        skewed.snapshot_by_id(sibling).unwrap().timestamp_ms(),
        at - 1
    );
    f.catalog.restore((skewed, location));
    let next = f.prepare(&sink, 1, 1, (40, 50));
    let done = f.commit(&sink, 1, false, &[next]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    // The sibling's rows are on no branch.
    assert_eq!(f.rows(), expected((0..20).chain(30..50)));
}

/// In format version 1 too, a mark made on top of what the branch still holds is a lost one.
#[test]
fn a_version_1_rollback_to_the_marks_parent_is_a_lost_mark() {
    let f = Fixture::v1();
    let head = || f.catalog.metadata().current_snapshot_id().unwrap();
    append_as_another(&f, 0, (0, 10));
    let oldest = head();
    append_as_another(&f, 1, (10, 20));
    let back = head();
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (20, 30));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let (metadata, location) = f.catalog.state();
    f.catalog
        .restore((put_back(without(metadata, oldest), back), location));
    let next = f.prepare(&sink, 1, 1, (30, 40));
    assert_mark_lost(f.commit(&sink, 1, false, &[next]));
    assert_eq!(head(), back, "nothing is committed");
}

/// The branch is put back two snapshots below the mark, and the one between expires, with the one
/// that has the mark or without it: the running sink saw how they hang together.
#[test]
fn a_rollback_over_expired_snapshots_that_the_sink_saw_is_a_lost_mark() {
    for f in [Fixture::v1, || Fixture::new(false)] {
        for mark_expires in [false, true] {
            let f = f();
            let head = || f.catalog.metadata().current_snapshot_id().unwrap();
            append_as_another(&f, 0, (0, 10));
            let oldest = head();
            append_as_another(&f, 1, (10, 20));
            let back = head();
            append_as_another(&f, 2, (20, 30));
            let between = head();
            let sink = f.sink(options());
            let txn = f.prepare(&sink, 1, 0, (30, 40));
            f.commit(&sink, 0, false, &[txn]).unwrap();
            let marked = head();
            let (metadata, location) = f.catalog.state();
            let mut metadata = without(without(put_back(metadata, back), oldest), between);
            if mark_expires {
                metadata = without(metadata, marked);
            }
            f.catalog.restore((metadata, location));
            let next = f.prepare(&sink, 1, 1, (40, 50));
            // Also when it looks again, after it saw the shorter history.
            for _ in 0..2 {
                let again = std::slice::from_ref(&next);
                assert_mark_lost(f.commit(&sink, 1, false, again));
            }
            assert_eq!(head(), back, "nothing is committed");
        }
    }
}

/// The mark was made on one of two snapshots with the same parent, and the branch goes on from the
/// other: nothing that the table keeps names the parent of both.
#[test]
fn a_rollback_to_a_sibling_whose_parent_expired_is_a_lost_mark() {
    for f in [Fixture::v1, || Fixture::new(false)] {
        for mark_expires in [false, true] {
            let f = f();
            let head = || f.catalog.metadata().current_snapshot_id().unwrap();
            let change = |to: &dyn Fn(TableMetadata) -> TableMetadata| {
                let (metadata, location) = f.catalog.state();
                f.catalog.restore((to(metadata), location));
            };
            append_as_another(&f, 0, (0, 10));
            let root = head();
            append_as_another(&f, 1, (10, 20));
            let sibling = head();
            change(&|m| put_back(m, root));
            append_as_another(&f, 2, (20, 30));
            let below = head();
            let sink = f.restarted();
            let txn = f.prepare(&sink, 1, 0, (30, 40));
            f.commit(&sink, 0, false, &[txn]).unwrap();
            let marked = head();
            change(&|m| put_back(m, sibling));
            append_as_another(&f, 3, (40, 50));
            let back = head();
            change(&|m| {
                let m = without(without(without(m, root), below), sibling);
                if mark_expires { without(m, marked) } else { m }
            });
            let next = f.prepare(&sink, 1, 1, (50, 60));
            for _ in 0..2 {
                let again = std::slice::from_ref(&next);
                assert_mark_lost(f.commit(&sink, 1, false, again));
            }
            assert_eq!(head(), back, "nothing is committed");
        }
    }
}

/// The history between the snapshot that the branch is put back to and the mark expired before the
/// sink started, and the mark expires after the rollback. The sink started before the mark was
/// made, or (from its sequence number) after it. Also when the branch goes on from there and that
/// snapshot expires.
#[test]
fn a_rollback_past_a_gap_from_before_the_start_is_a_lost_mark() {
    for (v1, after_mark) in [(true, false), (false, false), (false, true)] {
        for goes_on in [false, true] {
            let f = if v1 {
                Fixture::v1()
            } else {
                Fixture::new(false)
            };
            let head = || f.catalog.metadata().current_snapshot_id().unwrap();
            let change = |to: &dyn Fn(TableMetadata) -> TableMetadata| {
                let (metadata, location) = f.catalog.state();
                f.catalog.restore((to(metadata), location));
            };
            let mut made = Vec::new();
            for epoch in 0..4 {
                let from = i64::try_from(epoch).unwrap() * 10;
                append_as_another(&f, epoch, (from, from + 10));
                made.push(head());
            }
            change(&|m| without(without(m, made[0]), made[2]));
            let mut sink = f.restarted();
            let txn = f.prepare(&sink, 1, 0, (40, 50));
            f.commit(&sink, 0, false, &[txn]).unwrap();
            let marked = head();
            if after_mark {
                sink = f.restarted();
            }
            change(&|m| put_back(m, made[1]));
            if goes_on {
                append_as_another(&f, 4, (50, 60));
                change(&|m| without(m, made[1]));
            }
            change(&|m| without(m, marked));
            let back = head();
            let next = f.prepare(&sink, 1, 1, (60, 70));
            for _ in 0..2 {
                let again = std::slice::from_ref(&next);
                assert_mark_lost(f.commit(&sink, 1, false, again));
            }
            assert_eq!(head(), back, "nothing is committed");
        }
    }
}

/// The newest mark expired before the sink started, and an older one shows that the branch was put
/// back to before both. The snapshot between expires after the start. Also when the branch goes on
/// from there and that snapshot expires.
#[test]
fn a_rollback_that_only_an_older_mark_shows_is_a_lost_mark() {
    for f in [Fixture::v1, || Fixture::new(false)] {
        for goes_on in [false, true] {
            let f = f();
            let head = || f.catalog.metadata().current_snapshot_id().unwrap();
            let change = |to: &dyn Fn(TableMetadata) -> TableMetadata| {
                let (metadata, location) = f.catalog.state();
                f.catalog.restore((to(metadata), location));
            };
            let mut made = Vec::new();
            for epoch in 0..3 {
                let from = i64::try_from(epoch).unwrap() * 10;
                append_as_another(&f, epoch, (from, from + 10));
                made.push(head());
            }
            let sink = f.restarted();
            for epoch in 0..2 {
                let from = 30 + i64::try_from(epoch).unwrap() * 10;
                let txn = f.prepare(&sink, 1, epoch, (from, from + 10));
                f.commit(&sink, epoch, false, &[txn]).unwrap();
            }
            let newest = head();
            change(&|m| without(without(put_back(m, made[1]), made[0]), newest));
            let sink = f.restarted();
            if goes_on {
                append_as_another(&f, 3, (50, 60));
                change(&|m| without(m, made[1]));
            }
            change(&|m| without(m, made[2]));
            let back = head();
            let next = f.prepare(&sink, 2, 2, (60, 70));
            for _ in 0..2 {
                let again = std::slice::from_ref(&next);
                assert_mark_lost(f.commit(&sink, 2, false, again));
            }
            assert_eq!(head(), back, "nothing is committed");
        }
    }
}

/// An older mark that a rollback left off the branch says nothing of a newer one that was made on
/// the branch after it and expired there, whether the sink started before that or after it.
#[test]
fn an_older_mark_off_the_branch_is_no_loss_of_a_newer_one() {
    for f in [Fixture::v1, || Fixture::new(false)] {
        for before_expiry in [false, true] {
            let f = f();
            let head = || f.catalog.metadata().current_snapshot_id().unwrap();
            let change = |to: &dyn Fn(TableMetadata) -> TableMetadata| {
                let (metadata, location) = f.catalog.state();
                f.catalog.restore((to(metadata), location));
            };
            append_as_another(&f, 0, (0, 10));
            let root = head();
            let mut o = options();
            o.on_lost_mark = OnLostMark::Commit;
            let sink = f.sink(o);
            let txn = f.prepare(&sink, 1, 0, (10, 20));
            f.commit(&sink, 0, false, &[txn]).unwrap();
            change(&|m| put_back(m, root));
            let txn = f.prepare(&sink, 1, 1, (20, 30));
            f.commit(&sink, 1, false, &[txn]).unwrap();
            let newest = head();
            append_as_another(&f, 1, (30, 40));
            let mut sink = f.restarted();
            change(&|m| without(m, newest));
            if !before_expiry {
                sink = f.restarted();
            }
            let next = f.prepare(&sink, 2, 2, (40, 50));
            let done = f.commit(&sink, 2, false, &[next]).unwrap();
            assert_eq!(done, StreamCommitOutcome::Committed);
        }
    }
}

/// A sink that saw the history goes on when its mark and what came after it expire on the branch,
/// and what it remembers does not grow with the snapshots that expired.
#[test]
fn a_mark_that_expires_below_the_branch_is_not_lost_for_the_sink_that_saw_it() {
    for f in [Fixture::v1, || Fixture::new(false)] {
        let f = f();
        let head = || f.catalog.metadata().current_snapshot_id().unwrap();
        let sink = f.sink(options());
        for epoch in 0..6 {
            let from = i64::try_from(epoch).unwrap() * 30;
            let txn = f.prepare(&sink, 1, epoch, (from, from + 10));
            let done = f.commit(&sink, epoch, false, &[txn]).unwrap();
            assert_eq!(done, StreamCommitOutcome::Committed);
            append_as_another(&f, 2 * epoch, (from + 10, from + 20));
            // The sink sees the snapshot on top of its mark.
            let seen = f.prepare(&sink, 1, epoch + 1, (0, 0));
            f.commit(&sink, epoch + 1, false, &[seen]).unwrap();
            append_as_another(&f, 2 * epoch + 1, (from + 20, from + 30));
            let (metadata, location) = f.catalog.state();
            let last = head();
            let old: Vec<i64> = metadata
                .snapshots()
                .map(|s| s.snapshot_id())
                .filter(|id| *id != last)
                .collect();
            let metadata = old.into_iter().fold(metadata, without);
            f.catalog.restore((metadata, location));
        }
        assert_eq!(f.rows(), expected(0..180));
        let held = sink.committer.seen().len();
        assert!(held <= 6, "{held} snapshots");
    }
}

/// The mark is lost when a recovered group is decided, and the history that comes back under the
/// request holds the group: nothing was lost, so `skip` leaves out nothing of the next group.
#[test]
fn a_group_that_comes_back_under_the_request_is_no_loss_for_the_next() {
    let f = Fixture::new(false);
    let mut o = options();
    o.on_lost_mark = OnLostMark::Skip;
    let first = f.sink(o.clone());
    let (mut older, mut last) = (None, None);
    for epoch in 0..3 {
        let from = i64::try_from(epoch).unwrap() * 10;
        let txn = f.prepare(&first, 1, epoch, (from, from + 10));
        f.commit(&first, epoch, false, std::slice::from_ref(&txn))
            .unwrap();
        older = older.or(f.catalog.metadata().current_snapshot_id());
        last = Some(txn);
    }
    let next = f.prepare(&first, 1, 3, (30, 40));
    let (metadata, location) = f.catalog.state();
    let lost = put_back(metadata.clone(), older.unwrap());
    f.catalog.restore((lost, location.clone()));
    let (catalog, once) = (Arc::clone(&f.catalog), AtomicBool::new(false));
    *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if !once.swap(true, Ordering::SeqCst) {
            catalog.restore((metadata.clone(), location.clone()));
        }
    }));
    let second = f.sink(o);
    let again = f.commit(&second, 2, true, &[last.unwrap()]).unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    let done = f.commit(&second, 3, true, &[next]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(f.rows(), expected(0..40));
}

/// The mark is lost when a recovered group is decided, and back before the catalog applies the
/// request: the next round must not leave the group's rows out for a loss that is over.
#[test]
fn a_mark_that_comes_back_under_the_request_is_not_lost() {
    let f = Fixture::new(false);
    let mut o = options();
    o.on_lost_mark = OnLostMark::Skip;
    let sink = f.sink(o);
    let mut older = None;
    for epoch in 0..2 {
        let from = i64::try_from(epoch).unwrap() * 10;
        let txn = f.prepare(&sink, 1, epoch, (from, from + 10));
        f.commit(&sink, epoch, false, &[txn]).unwrap();
        older = older.or(f.catalog.metadata().current_snapshot_id());
    }
    let (metadata, location) = f.catalog.state();
    let lost = put_back(metadata.clone(), older.unwrap());
    f.catalog.restore((lost, location.clone()));
    let third = f.prepare(&sink, 1, 2, (20, 30));
    let (catalog, once) = (Arc::clone(&f.catalog), AtomicBool::new(false));
    *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if !once.swap(true, Ordering::SeqCst) {
            catalog.restore((metadata.clone(), location.clone()));
        }
    }));
    f.commit(&sink, 2, true, &[third]).unwrap();
    assert_eq!(f.rows(), expected(0..30));
}

/// The table is put back after the sink looked for its mark, before the catalog applies the
/// request: the commit must not land on the older snapshot unseen.
#[test]
fn a_rollback_under_the_request_is_a_lost_mark() {
    for (on_lost, kept) in [
        (OnLostMark::Fail, None),
        (OnLostMark::Skip, Some(0..10)),
        (OnLostMark::Commit, Some(0..10)),
    ] {
        // A new epoch, and one that a recovery commits.
        for recovered in [false, true] {
            let f = Fixture::new(false);
            let mut o = options();
            o.on_lost_mark = on_lost;
            let sink = f.sink(o);
            let first = f.prepare(&sink, 1, 0, (0, 10));
            f.commit(&sink, 0, false, &[first]).unwrap();
            let older = f.catalog.metadata().current_snapshot_id().unwrap();
            let second = f.prepare(&sink, 1, 1, (10, 20));
            f.commit(&sink, 1, false, &[second]).unwrap();
            let third = f.prepare(&sink, 1, 2, (20, 30));
            let (catalog, once) = (Arc::clone(&f.catalog), AtomicBool::new(false));
            *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
                if !once.swap(true, Ordering::SeqCst) {
                    let (metadata, location) = catalog.state();
                    catalog.restore((put_back(metadata, older), location));
                }
            }));
            let done = f.commit(&sink, 2, recovered, &[third]);
            let Some(kept) = kept.clone() else {
                assert_mark_lost(done);
                // Nothing was committed on top of the older snapshot.
                let now = f.catalog.metadata().current_snapshot_id();
                assert_eq!(now, Some(older));
                continue;
            };
            assert_eq!(done.unwrap(), StreamCommitOutcome::Committed);
            // `skip` leaves out the group of a recovery; a new epoch's rows are never left out.
            let added = (on_lost == OnLostMark::Commit || !recovered).then_some(20..30);
            assert_eq!(f.rows(), expected(kept.chain(added.into_iter().flatten())));
        }
    }
}

/// Another writer's commit under the request leaves the mark: the epoch lands on top of it.
#[test]
fn another_commit_under_the_request_keeps_the_mark() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let first = f.prepare(&sink, 1, 0, (0, 10));
    f.commit(&sink, 0, false, &[first]).unwrap();
    let before = f.catalog.state();
    append_as_another(&f, 0, (10, 20));
    let after = f.catalog.state();
    f.catalog.restore(before);
    let second = f.prepare(&sink, 1, 1, (20, 30));
    let (catalog, once) = (Arc::clone(&f.catalog), AtomicBool::new(false));
    *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if !once.swap(true, Ordering::SeqCst) {
            catalog.restore(after.clone());
        }
    }));
    f.commit(&sink, 1, false, &[second]).unwrap();
    assert_eq!(f.rows(), expected(0..30));
}

/// Format version 1 allows a table without a uuid, and all of those would be the same table.
#[test]
fn a_table_without_a_uuid_is_refused() {
    let f = Fixture::new(false);
    let path = local_path(&f.catalog.location());
    let text = std::fs::read_to_string(&path).unwrap();
    let uuid = f.catalog.metadata().uuid().to_string();
    let nil = "00000000-0000-0000-0000-000000000000";
    std::fs::write(&path, text.replace(&uuid, nil)).unwrap();
    let error = f
        .table()
        .with_committer(Arc::clone(&f.lossy) as Arc<dyn CommitTable>)
        .stream_sink(options())
        .unwrap_err();
    let class = ErrorClass::KrishivUnsupportedFeature;
    assert_eq!(error.error_class(), class, "{error}");
    assert!(error.to_string().contains("table-uuid"), "{error}");
}

/// An expired mark says nothing about the rows: a new epoch goes on and writes it again.
#[test]
fn an_expired_mark_does_not_stop_a_new_epoch() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    f.commit(&sink, 0, false, &[txn]).unwrap();
    let marked = f.catalog.metadata().current_snapshot_id().unwrap();
    // Another writer's commit on top, then the snapshot with the mark expires.
    append_as_another(&f, 0, (10, 20));
    let (metadata, location) = f.catalog.state();
    let expired = without(metadata, marked);
    f.catalog.restore((expired, location));

    let next = f.prepare(&sink, 1, 1, (20, 30));
    let done = f.commit(&sink, 1, false, &[next]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(f.rows(), expected(0..30));
}

/// The query wrote to another sink in between, and the snapshot with the mark expired: the start
/// knows no commit of this sink, but its files are still in the table.
#[test]
fn a_start_after_another_sink_keeps_the_files_of_closed_epochs_without_a_mark() {
    let f = Fixture::new(false);
    let first = f.sink(options());
    let txn = f.prepare(&first, 1, 0, (0, 10));
    f.commit(&first, 0, false, &[txn]).unwrap();
    let marked = f.catalog.metadata().current_snapshot_id().unwrap();
    append_as_another(&f, 0, (10, 20));
    let (metadata, location) = f.catalog.state();
    f.catalog.restore((without(metadata, marked), location));
    // Nothing closed epoch 3, so its file goes.
    let ctx = context(1);
    ctx.released.raise(EpochId(2));
    let mut writer = first.writer(&ctx).unwrap();
    f.env.rt.block_on(async {
        writer.write(&Batch::new(range(90, 99))).await.unwrap();
        writer.prepare(EpochId(3)).await.unwrap()
    });
    let files = f.files();

    let back = f.sink(options());
    let left = f.recover_after(&back, 4, (None, Some(2)), &[]);
    assert_eq!(left, LeftStaged::default());
    assert_eq!(f.files(), files - 1);
    assert_eq!(f.rows(), expected(0..20));
}

/// A restart knows the sink's files by name in the table's format too: it commits the ones of the
/// checkpoint and deletes the others.
#[test]
fn a_restart_commits_and_deletes_avro_files() {
    let f = Fixture::with(false, &[("write.format.default", "avro")]);
    let first = f.sink(options());
    let pending = f.prepare(&first, 1, 0, (0, 10));
    let ctx = context(1);
    ctx.released.raise(EpochId(0));
    let mut writer = first.writer(&ctx).unwrap();
    f.env.rt.block_on(async {
        writer.write(&Batch::new(range(10, 20))).await.unwrap();
        writer.prepare(EpochId(1)).await.unwrap()
    });
    assert_eq!((f.avro_files(), f.files()), (2, 0));

    let second = f.sink(options());
    let left = f.recover(&second, 2, None, std::slice::from_ref(&pending));
    assert_eq!(left, LeftStaged::default());
    assert_eq!(f.avro_files(), 1);
    f.commit(&second, 0, true, &[pending]).unwrap();
    assert_eq!(f.rows(), expected(0..10));
}

#[test]
fn a_lost_answer_commits_the_epoch_once() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    f.lossy.lose.store(true, Ordering::SeqCst);
    f.commit(&sink, 0, false, std::slice::from_ref(&txn))
        .unwrap();
    assert!(!f.lossy.lose.load(Ordering::SeqCst));
    let again = f.commit(&sink, 0, true, &[txn]).unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    assert_eq!((f.rows(), f.snapshots()), (expected(0..10), 1));
}

#[test]
fn an_epoch_without_rows_makes_no_snapshot() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 0));
    assert!(!txn.has_file_actions);
    let done = f.commit(&sink, 0, false, &[txn]).unwrap();
    assert_eq!(done, StreamCommitOutcome::SkippedEmpty);
    assert_eq!((f.files(), f.snapshots()), (0, 0));
}

#[test]
fn an_aborted_epoch_deletes_its_files() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    let sink_id = SinkId::default_single();
    let done = f.env.rt.block_on(sink.abort(QUERY, &sink_id, vec![txn]));
    done.unwrap();
    assert_eq!(f.files(), 0);
}

#[test]
fn a_replaced_run_is_refused_and_its_files_stay_out() {
    let f = Fixture::new(false);
    let run = |token: u64| {
        let mut o = options();
        o.scope = Some("p".to_owned());
        o.token = Some(token);
        f.sink(o)
    };
    let (old, new) = (run(1), run(2));
    let txn = f.prepare(&new, 2, 0, (0, 10));
    f.commit(&new, 0, false, &[txn]).unwrap();
    let late = f.prepare(&old, 1, 1, (10, 20));
    let error = f.commit(&old, 1, false, &[late]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken
    );
    assert_eq!(f.rows(), expected(0..10));
}

#[test]
fn a_run_without_a_token_is_refused_once_the_next_one_committed() {
    let f = Fixture::new(false);
    let (old, new) = (f.sink(options()), f.sink(options()));
    let first = f.prepare(&old, 1, 0, (0, 10));
    // The next start commits what the old run prepared, then its own epoch.
    f.commit(&new, 0, true, std::slice::from_ref(&first))
        .unwrap();
    f.recover(&new, 2, Some(0), &[]);
    let second = f.prepare(&new, 2, 1, (10, 20));
    f.commit(&new, 1, false, &[second]).unwrap();
    let late = f.prepare(&old, 1, 2, (20, 30));
    let error = f.commit(&old, 2, false, &[late]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivSinkWriterFencedReplaced
    );
    assert_eq!(f.rows(), expected(0..20));
}

#[test]
fn a_recovered_group_without_transactions_is_checked_by_its_token_only() {
    let f = Fixture::new(false);
    let run = |token: u64| {
        let mut o = options();
        o.token = Some(token);
        f.sink(o)
    };
    let writer = run(2);
    let txn = f.prepare(&writer, 5, 0, (0, 10));
    f.commit(&writer, 0, false, &[txn]).unwrap();
    f.commit(&run(2), 1, true, &[]).unwrap();
    let error = f.commit(&run(1), 1, true, &[]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivSinkWriterFencedLowerToken
    );
}

#[test]
fn a_recovered_file_that_is_gone_stops_the_query() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    let sink_id = SinkId::default_single();
    let gone = f
        .env
        .rt
        .block_on(sink.abort(QUERY, &sink_id, vec![txn.clone()]));
    gone.unwrap();
    let error = f.commit(&sink, 0, true, &[txn]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivStreamStagedFileMissing
    );
    assert_eq!(f.snapshots(), 0);
}

#[test]
fn a_read_only_table_and_another_query_are_refused() {
    let f = Fixture::new(false);
    let error = f.table().stream_sink(options()).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let mut ctx = context(1);
    ctx.query = QueryId(8);
    assert!(f.sink(options()).writer(&ctx).is_err());
}

/// `txn` with the location of its one file replaced, as a changed checkpoint would have it.
fn renamed(txn: &PreparedTxn, to: &str) -> PreparedTxn {
    let from = staged_at(txn);
    let krishiv_stream::TxnPayload::Inline(bytes) = &txn.payload else {
        panic!("a payload outside the manifest");
    };
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.contains(&from));
    let mut txn = txn.clone();
    let bytes = text.replace(&from, to).into_bytes();
    txn.payload = krishiv_stream::TxnPayload::Inline(Arc::from(bytes));
    txn
}

/// The location of the one file of `txn`.
fn staged_at(txn: &PreparedTxn) -> String {
    let payload = Payload::of(txn).unwrap();
    let [file] = payload.files.files.as_slice() else {
        panic!("not one file");
    };
    file.location().to_owned()
}

#[test]
fn a_recovered_file_that_the_sink_did_not_stage_is_refused() {
    let f = Fixture::new(false);
    let sink = f.sink(options());
    let txn = f.prepare(&sink, 1, 0, (0, 10));
    let own = staged_at(&txn);
    let (folder, name) = own.rsplit_once('/').unwrap();
    let table = f.catalog.metadata().location().to_owned();
    // The right name outside the table, also in a folder whose name only starts like the table's;
    // another query's name; the name of this query's file for another table with the same
    // `write.data.path`; a name of no stream.
    let other_query = name.replace(&format!("{:032x}", QUERY.0), &format!("{:032x}", 8));
    assert_ne!(other_query, name);
    let other_table = name.replace(&names::table_id(&f.catalog.metadata()), &"0".repeat(32));
    assert_ne!(other_table, name);
    let foreign = [
        format!("{table}-other/data/{name}"),
        format!("{folder}/{other_query}"),
        format!("{folder}/{other_table}"),
        format!("{folder}/part-0.parquet"),
    ];
    for to in foreign {
        let path = local_path(&to);
        std::fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        std::fs::copy(local_path(&own), &path).unwrap();
        let changed = renamed(&txn, &to);
        let error = f
            .commit(&sink, 0, true, std::slice::from_ref(&changed))
            .unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivIcebergCommitConflict,
            "{to}"
        );
        assert!(
            error.to_string().contains("not a file that this"),
            "{error}"
        );
        assert_eq!(f.snapshots(), 0);
        // Giving the transaction up does not delete it either.
        let sink_id = SinkId::default_single();
        let aborted = f
            .env
            .rt
            .block_on(sink.abort(QUERY, &sink_id, vec![changed]));
        aborted.unwrap();
        assert!(std::fs::exists(&path).unwrap(), "{to}");
    }
    f.commit(&sink, 0, true, &[txn]).unwrap();
    assert_eq!(f.rows(), expected(0..10));
}

/// `base` after an `ALTER TABLE` that added `field`.
fn with_field(base: &TableMetadata, field: NestedField) -> TableMetadata {
    let fields = base.current_schema().as_struct().fields().iter().cloned();
    with_fields(base, fields.chain([Arc::new(field)]).collect())
}

/// `base` after `ALTER TABLE` statements that left it with `fields`.
fn with_fields(base: &TableMetadata, fields: Vec<NestedFieldRef>) -> TableMetadata {
    let schema = iceberg::spec::Schema::builder()
        .with_fields(fields)
        .build()
        .unwrap();
    base.clone()
        .into_builder(None)
        .add_current_schema(schema)
        .unwrap()
        .build()
        .unwrap()
        .metadata
}

#[test]
fn a_schema_change_under_the_request_is_checked_before_the_files_land() {
    let int = Type::Primitive(PrimitiveType::Int);
    for (field, fits) in [
        (NestedField::optional(99, "extra", int.clone()), true),
        (NestedField::required(99, "extra", int), false),
    ] {
        let f = Fixture::new(false);
        let sink = f.sink(options());
        let txn = f.prepare(&sink, 1, 0, (0, 10));
        // The change lands after the sink checked the files, before the catalog applies the
        // request. It moves no branch.
        let (catalog, once) = (Arc::clone(&f.catalog), AtomicBool::new(false));
        *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
            if !once.swap(true, Ordering::SeqCst) {
                let (metadata, location) = catalog.state();
                catalog.restore((with_field(&metadata, field.clone()), location));
            }
        }));
        let done = f.commit(&sink, 0, false, &[txn]);
        if fits {
            assert_eq!(done.unwrap(), StreamCommitOutcome::Committed);
            assert_eq!(f.snapshots(), 1);
        } else {
            let error = done.unwrap_err();
            assert!(error.to_string().contains("extra"), "{error}");
            assert_eq!(f.snapshots(), 0);
        }
    }
}

#[test]
fn a_changed_schema_takes_the_files_only_when_they_still_fit() {
    let base = Fixture::new(false).catalog.metadata();
    let schema_id = base.current_schema_id();
    let spec_id = base.default_partition_spec_id();
    let with = |field| with_field(&base, field);
    let int = Type::Primitive(PrimitiveType::Int);
    assert_eq!(compat::incompatible(&base, schema_id, spec_id), None);
    let optional = with(NestedField::optional(99, "extra", int.clone()));
    assert_eq!(compat::incompatible(&optional, schema_id, spec_id), None);
    let required = with(NestedField::required(99, "extra", int));
    let reason = compat::incompatible(&required, schema_id, spec_id).unwrap();
    assert!(reason.contains("extra"), "{reason}");
}

/// The table's columns with `name` (field 3) replaced by `instead`.
fn without_name(base: &TableMetadata, instead: Vec<NestedField>) -> TableMetadata {
    let fields = base.current_schema().as_struct().fields().iter();
    let kept = fields.filter(|f| f.id != 3).cloned();
    with_fields(
        base,
        kept.chain(instead.into_iter().map(Arc::new)).collect(),
    )
}

fn text(id: i32, name: &str) -> NestedField {
    NestedField::optional(id, name, Type::Primitive(PrimitiveType::String))
}

/// The files hold the values of field 3. Under a new column of that name they would read as NULL.
#[test]
fn a_name_that_became_another_column_does_not_take_the_files() {
    let base = Fixture::new(false).catalog.metadata();
    let schema_id = base.current_schema_id();
    let spec_id = base.default_partition_spec_id();
    let said = |instead| compat::incompatible(&without_name(&base, instead), schema_id, spec_id);
    for instead in [
        // Dropped and added again.
        vec![text(99, "name")],
        vec![text(99, "NAME")],
        // Renamed, and a new column under the old name.
        vec![text(3, "old_name"), text(99, "name")],
    ] {
        let reason = said(instead.clone()).unwrap_or_default();
        assert!(reason.contains("another one"), "{instead:?}: {reason}");
    }
    assert_eq!(said(vec![text(3, "label")]), None, "renamed");
    assert_eq!(said(vec![]), None, "dropped");
    assert_eq!(said(vec![text(3, "name"), text(99, "NAME")]), None, "kept");

    let nested = |id| {
        let inner = Arc::new(text(id, "a"));
        NestedField::optional(50, "s", Type::Struct(StructType::new(vec![inner])))
    };
    let before = with_field(&base, nested(51));
    let after = without_s(&before, nested(52));
    let reason = compat::incompatible(&after, before.current_schema_id(), spec_id).unwrap();
    assert!(reason.contains("another one"), "{reason}");
}

/// `base` with its column 50 replaced by `instead`.
fn without_s(base: &TableMetadata, instead: NestedField) -> TableMetadata {
    let fields = base.current_schema().as_struct().fields().iter();
    let kept = fields.filter(|f| f.id != 50).cloned();
    with_fields(base, kept.chain([Arc::new(instead)]).collect())
}

/// A column is dropped and added again between the checkpoint and the restart.
#[test]
fn a_restart_names_the_option_that_leaves_replaced_columns_out() {
    let f = Fixture::new(false);
    let first = f.sink(options());
    let txn = f.prepare(&first, 1, 0, (0, 10));
    let (metadata, location) = f.catalog.state();
    f.catalog
        .restore((without_name(&metadata, vec![text(99, "name")]), location));

    let second = f.restarted();
    f.recover(&second, 2, None, std::slice::from_ref(&txn));
    let error = f
        .commit(&second, 0, true, std::slice::from_ref(&txn))
        .unwrap_err()
        .to_string();
    assert!(error.contains("another one"), "{error}");
    assert!(error.contains("onIncompatibleGroup"), "{error}");
    assert_eq!(f.snapshots(), 0);

    let skipping = f.sink(StreamSinkOptions {
        skip_incompatible: true,
        ..options()
    });
    let done = f.commit(&skipping, 0, true, &[txn]).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    let metadata = f.catalog.metadata();
    let summary = &metadata
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties;
    assert_eq!(summary.get("added-data-files"), None, "{summary:?}");
}

/// A run that recovered knows its first epoch before any checkpoint of its own is released, so a
/// crash in that epoch leaves no file behind.
#[test]
fn a_crash_in_the_first_epoch_after_a_restart_leaves_no_files() {
    let f = Fixture::new(false);
    let first = f.sink(options());
    let done = f.prepare(&first, 1, 0, (0, 10));
    f.commit(&first, 0, false, &[done]).unwrap();

    let second = f.sink(options());
    assert_eq!(f.recover(&second, 2, Some(0), &[]), LeftStaged::default());
    let ctx = StreamTaskContext {
        first_epoch: EpochId(1),
        ..context(2)
    };
    let mut writer = second.writer(&ctx).unwrap();
    f.env.rt.block_on(async {
        writer.write(&Batch::new(range(10, 20))).await.unwrap();
        writer.prepare(EpochId(1)).await.unwrap()
    });
    assert_eq!(f.files(), 2);

    let third = f.sink(options());
    assert_eq!(f.recover(&third, 3, Some(0), &[]), LeftStaged::default());
    assert_eq!(f.files(), 1);
    assert_eq!(f.rows(), expected(0..10));
}
