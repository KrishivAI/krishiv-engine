// SPDX-License-Identifier: Apache-2.0
//! The view sink over a table that records its commits, with real staged files in an in-memory
//! object store.

use std::collections::BTreeMap;

use arrow_array::{Array as _, Int32Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_exec::mv_table::{
    DeltaAttempt, MetadataChange, MvSink, MvTable, OwnCommit, SinkWriter, StoredWriter,
};
use krishiv_exec::{OperatorId, TaskContext};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_types::stream::{EpochId, TaskId};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::checkpoint_file::WriterId;
use crate::local::tests::runtime;
use crate::sink::TxnPayload;

const TABLE: &str = "table-1";
const QUERY: QueryId = QueryId(7);
const WRITER: WriterId = WriterId([3; 16]);

fn sink_id() -> SinkId {
    SinkId::parse("mv").unwrap()
}

fn v(version: u64) -> TableVersion {
    TableVersion::Delta { version }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]))
}

type R<'a> = (Option<i64>, &'a str, i64);

fn batch(rows: &[R<'_>]) -> Batch {
    let keys = Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
    let values = StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>());
    let data = RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(values)]).unwrap();
    let weights = Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>());
    Batch::with_weights(data, Weights::Column(weights)).unwrap()
}

fn text(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let k = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let v = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..b.num_rows() {
            let k = if k.is_valid(i) {
                k.value(i).to_string()
            } else {
                "NULL".to_owned()
            };
            out.push(format!("{k}:{}", v.value(i)));
        }
    }
    out.sort();
    out
}

/// A table that answers `check` with `found` (clean when `None`) and records its writes.
#[derive(Default)]
struct Table {
    own: Mutex<Option<OwnCommit>>,
    found: Option<TableCheck>,
    writes: Mutex<Vec<String>>,
}

impl Table {
    fn land(&self, commit: &MvCommit, what: String) -> SinkCommit {
        self.writes.lock().unwrap().push(what);
        let version = v(100 + commit.epoch());
        *self.own.lock().unwrap() =
            Some(OwnCommit::new(version.clone(), commit.epoch(), Vec::new()));
        SinkCommit::Committed { version }
    }

    fn writes(&self) -> Vec<String> {
        self.writes.lock().unwrap().clone()
    }
}

impl MvTable for Table {
    fn check<'a>(
        &'a self,
        since: TableVersion,
        _own: &'a SinkMark,
        table_id: &'a str,
    ) -> BoxFuture<'a, Result<TableCheck>> {
        assert_eq!(table_id, TABLE);
        let found = self.found.clone();
        async move { Ok(found.unwrap_or(TableCheck::Clean { head: since })) }.boxed()
    }

    fn newest_own_commit<'a>(
        &'a self,
        _own: &'a SinkMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>>> {
        let own = self.own.lock().unwrap().clone();
        async move { Ok(own) }.boxed()
    }
}

impl MvSink for Table {
    fn append<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        _head: TableVersion,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion>> {
        unreachable!("the view sink never appends")
    }

    fn overwrite<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<SinkCommit>> {
        assert!(rows.iter().all(|b| b.schema() == schema));
        let done = match &self.found {
            Some(found) => SinkCommit::NotClean(found.clone()),
            None => self.land(commit, format!("= {}", text(&rows).join(" "))),
        };
        async move { Ok(done) }.boxed()
    }

    fn apply_delta<'a>(
        &'a self,
        commit: &'a MvCommit,
        _table_id: &'a str,
        head: TableVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, Result<DeltaAttempt>> {
        let (del, ins) = (text(delta.retractions()), text(delta.inserts()));
        let what = format!("{head:?} -{} +{}", del.join(" "), ins.join(" "));
        let done = self.land(commit, what);
        async move { Ok(DeltaAttempt::Done(done)) }.boxed()
    }

    fn admit_fence<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        async { Ok(()) }.boxed()
    }
}

struct Setup {
    root: CheckpointRoot,
    table: Arc<Table>,
    spec: MvSinkSpec,
}

fn delta() -> MvWrite {
    MvWrite::Delta { checked: v(3) }
}

fn setup(write: MvWrite, table: Table) -> Setup {
    setup_with(write, table, 1 << 26)
}

fn setup_with(write: MvWrite, table: Table, limit: usize) -> Setup {
    let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("views/mv"));
    let table = Arc::new(table);
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let spec = MvSinkSpec {
        mv: "`cat`.`db`.`mv`".to_owned(),
        sink_id: sink_id(),
        key: Some(vec![0]),
        schema: schema(),
        target: MvTarget {
            table_id: TABLE.to_owned(),
            sink: Arc::clone(&table) as Arc<dyn MvSink>,
        },
        root: root.clone(),
        write,
        source_versions: BTreeMap::new(),
        lineage: None,
        max_attempts: None,
        check: None,
        memory: ConsumerHandle::register(pool, "view_commit", None),
    };
    Setup { root, table, spec }
}

fn task(partition: u32, generation: u32, writer: WriterId) -> StreamTaskContext {
    let (query, executor) = runtime();
    StreamTaskContext {
        released: Default::default(),
        first_epoch: EpochId(0),
        query: QUERY,
        task: TaskId {
            fragment: 1,
            partition,
        },
        generation,
        writer,
        conf: Arc::new(BTreeMap::new()),
        key_groups: 0..128,
        exec: Arc::new(TaskContext::for_stream(
            query,
            executor,
            OperatorId(1),
            "view_sink_test",
        )),
    }
}

async fn prepared(
    sink: &MvStreamSink,
    ctx: &StreamTaskContext,
    epoch: u64,
    rows: &[R<'_>],
) -> PreparedTxn {
    let mut writer = sink.writer(ctx).unwrap();
    writer.write(&batch(rows)).await.unwrap();
    writer.prepare(EpochId(epoch)).await.unwrap()
}

fn key(epoch: u64) -> StreamCommit {
    StreamCommit {
        query_id: QUERY,
        sink_id: sink_id(),
        c: EpochId(epoch),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    }
}

async fn names(root: &CheckpointRoot) -> Vec<String> {
    root.list(&staged::dir(&sink_id())).await.unwrap()
}

#[tokio::test]
async fn a_change_of_several_tasks_is_one_merge_of_its_net_rows() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    // k=1 updated, k=2 taken away by one task and added again as it was by the other.
    let a = [(Some(1), "a", -1), (Some(2), "b", -1), (None, "n", 1)];
    let b = [(Some(1), "c", 1), (Some(2), "b", 1)];
    let txns = vec![
        prepared(&sink, &task(0, 1, WRITER), 4, &a).await,
        prepared(&sink, &task(1, 1, WRITER), 4, &b).await,
    ];
    assert!(s.table.writes().is_empty(), "staged rows are not visible");
    let done = sink.commit(key(4), txns).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    let head = v(3);
    assert_eq!(s.table.writes(), [format!("{head:?} -1:a +1:c NULL:n")]);
    let report = sink.take_report().unwrap();
    assert_eq!(report.commit, SinkCommit::Committed { version: v(104) });
    let counts = report.counts.unwrap();
    assert_eq!(
        (counts.updated, counts.inserted, counts.deleted, report.rows),
        (1, 1, 0, 3)
    );
    assert_eq!(sink.take_report(), None);
    assert_eq!(
        sink.spec.memory.held(),
        0,
        "the commit gives its memory back"
    );
}

#[tokio::test]
async fn a_change_without_rows_is_skipped() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let mut writer = sink.writer(&task(0, 1, WRITER)).unwrap();
    let empty = writer.prepare(EpochId(4)).await.unwrap();
    assert!(!empty.has_file_actions);
    let undone = [(Some(1), "a", 1), (Some(1), "a", -1)];
    let net_zero = prepared(&sink, &task(1, 1, WRITER), 4, &undone).await;
    assert!(net_zero.has_file_actions);
    let done = sink.commit(key(4), vec![empty, net_zero]).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::SkippedEmpty);
    assert!(s.table.writes().is_empty());
}

#[tokio::test]
async fn an_overwrite_writes_every_copy_in_the_views_types() {
    let mut s = setup(MvWrite::Overwrite, Table::default());
    s.spec.key = None;
    let sink = MvStreamSink::new(s.spec);
    // The query gives INT keys; the table has BIGINT.
    let ints = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("v", DataType::Utf8, true),
    ]);
    let data = RecordBatch::try_new(
        Arc::new(ints),
        vec![
            Arc::new(Int32Array::from(vec![5, 6])),
            Arc::new(StringArray::from(vec!["x", "y"])),
        ],
    )
    .unwrap();
    let mut writer = sink.writer(&task(0, 1, WRITER)).unwrap();
    writer.write(&Batch::new(data)).await.unwrap();
    writer.write(&batch(&[(Some(5), "x", 2)])).await.unwrap();
    let txn = writer.prepare(EpochId(0)).await.unwrap();
    sink.commit(key(0), vec![txn]).await.unwrap();
    assert_eq!(s.table.writes(), ["= 5:x 5:x 5:x 6:y"]);
    assert_eq!(sink.take_report().unwrap().rows, 4);
}

#[tokio::test]
async fn an_overwrite_without_rows_still_commits_and_one_that_takes_rows_away_does_not() {
    let s = setup(MvWrite::Overwrite, Table::default());
    let sink = MvStreamSink::new(s.spec);
    sink.commit(key(0), Vec::new()).await.unwrap();
    assert_eq!(s.table.writes(), ["= "]);
    let txn = prepared(&sink, &task(0, 1, WRITER), 1, &[(Some(1), "a", -1)]).await;
    let e = sink.commit(key(1), vec![txn]).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivMvTableStateMismatch);
    assert_eq!(s.table.writes().len(), 1);
}

#[tokio::test]
async fn a_full_file_is_written_out_and_the_next_one_begins() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let ctx = task(0, 1, WRITER);
    let mut writer = Writer::new(&ctx, s.root.clone(), sink_id(), schema()).with_file_bytes(1);
    for i in 0..3 {
        writer.write(&batch(&[(Some(i), "r", 1)])).await.unwrap();
        assert_eq!(names(&s.root).await.len(), usize::try_from(i).unwrap() + 1);
    }
    let txn = writer.prepare(EpochId(0)).await.unwrap();
    assert_eq!(StagedTxn::of(&txn).unwrap().files.len(), 3);
    let next = writer.prepare(EpochId(1)).await.unwrap();
    assert_eq!(StagedTxn::of(&next).unwrap(), StagedTxn::default());
    sink.commit(key(0), vec![txn]).await.unwrap();
    assert!(s.table.writes()[0].ends_with("+0:r 1:r 2:r"));
}

#[tokio::test]
async fn a_replay_does_not_need_the_staged_files() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let txn = prepared(&sink, &task(0, 1, WRITER), 4, &[(Some(1), "a", 1)]).await;
    sink.commit(key(4), vec![txn.clone()]).await.unwrap();
    sink.abort(QUERY, &sink_id(), vec![txn.clone()])
        .await
        .unwrap();
    assert!(names(&s.root).await.is_empty());
    let again = sink.commit(key(4), vec![txn]).await.unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    assert_eq!(s.table.writes().len(), 1);
    assert_eq!(sink.take_report().unwrap().rows, 0);
}

/// A group whose first epochs an earlier run committed applies the later ones only.
#[tokio::test]
async fn epochs_the_table_holds_are_left_out_of_a_merge() {
    let table = Table {
        own: Mutex::new(Some(
            OwnCommit::new(v(9), 4, Vec::new()).with_table_id(TABLE),
        )),
        ..Table::default()
    };
    let s = setup(delta(), table);
    let sink = MvStreamSink::new(s.spec);
    let ctx = task(0, 1, WRITER);
    let txns = vec![
        prepared(&sink, &ctx, 4, &[(Some(1), "old", 1)]).await,
        prepared(&sink, &task(1, 1, WRITER), 5, &[(Some(2), "new", 1)]).await,
    ];
    sink.commit(key(5), txns).await.unwrap();
    assert!(s.table.writes()[0].ends_with("- +2:new"));
}

#[tokio::test]
async fn a_commit_of_another_run_is_no_replay() {
    let ours = SinkWriter::new(None, 1, 1).unwrap();
    let theirs = SinkWriter::new(None, 2, 1).unwrap();
    let own = OwnCommit::new(v(9), 4, Vec::new())
        .with_table_id(TABLE)
        .with_writer(Some(StoredWriter::Text(theirs.to_text())));
    let table = Table {
        own: Mutex::new(Some(own)),
        ..Table::default()
    };
    let mut s = setup(delta(), table);
    s.spec.lineage = Some(SinkLineage::new(ours));
    let sink = MvStreamSink::new(s.spec);
    assert!(sink.enforces_writer_token());
    let e = sink.commit(key(4), Vec::new()).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSinkWriterConflict);
}

#[tokio::test]
async fn a_table_that_is_not_clean_is_an_error() {
    let foreign = TableCheck::ModifiedExternally {
        head: v(5),
        version: v(4),
        writer: None,
    };
    let changed = |change| TableCheck::MetadataChanged {
        head: v(5),
        version: v(4),
        change,
        writer: None,
    };
    for (write, found, class) in [
        (
            delta(),
            foreign,
            ErrorClass::KrishivMvConcurrentExternalWrite,
        ),
        (
            delta(),
            TableCheck::HistoryExpired { head: v(5) },
            ErrorClass::KrishivMvTableHistoryExpired,
        ),
        (
            delta(),
            changed(MetadataChange::Schema),
            ErrorClass::KrishivMvConcurrentExternalWrite,
        ),
        (
            delta(),
            changed(MetadataChange::TableReplaced),
            ErrorClass::KrishivMvTableMetadataUnsupported,
        ),
        (
            MvWrite::Overwrite,
            changed(MetadataChange::TableReplaced),
            ErrorClass::KrishivMvTableMetadataUnsupported,
        ),
    ] {
        let table = Table {
            found: Some(found.clone()),
            ..Table::default()
        };
        let s = setup(write, table);
        let sink = MvStreamSink::new(s.spec);
        let txn = prepared(&sink, &task(0, 1, WRITER), 4, &[(Some(1), "a", 1)]).await;
        let e = sink.commit(key(4), vec![txn]).await.unwrap_err();
        assert_eq!(e.error_class(), class, "{found:?}");
        assert!(s.table.writes().is_empty());
        let report = sink.take_report().unwrap();
        assert_eq!(report.commit, SinkCommit::NotClean(found));
        assert_eq!((report.counts, report.rows), (None, 0));
    }
}

#[derive(Debug)]
struct AtMost(usize);

impl CommitCheck for AtMost {
    fn check<'a>(&'a self, rows: &'a [Batch]) -> BoxFuture<'a, Result<()>> {
        let n: usize = rows.iter().map(Batch::num_rows).sum();
        async move {
            if n > self.0 {
                return Err(internal(format!("{n} rows are too many")));
            }
            Ok(())
        }
        .boxed()
    }
}

#[tokio::test]
async fn the_check_sees_the_net_rows_and_can_stop_the_commit() {
    let mut s = setup(delta(), Table::default());
    s.spec.check = Some(Arc::new(AtMost(1)));
    let sink = MvStreamSink::new(s.spec);
    let ctx = task(0, 1, WRITER);
    let net_one = [(Some(1), "a", 1), (Some(2), "b", 1), (Some(2), "b", -1)];
    let txn = prepared(&sink, &ctx, 4, &net_one).await;
    sink.commit(key(4), vec![txn]).await.unwrap();
    let two = [(Some(3), "a", 1), (Some(4), "b", 1)];
    let txn = prepared(&sink, &task(1, 1, WRITER), 5, &two).await;
    let e = sink.commit(key(5), vec![txn]).await.unwrap_err();
    assert!(e.to_string().contains("2 rows are too many"), "{e}");
    assert_eq!(s.table.writes().len(), 1);
    assert_eq!(sink.take_report(), None, "nothing reached the table");
}

#[tokio::test]
async fn a_lost_or_damaged_file_commits_nothing() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let txn = prepared(&sink, &task(0, 1, WRITER), 4, &[(Some(1), "a", 1)]).await;
    let path = format!(
        "{}/{}",
        staged::dir(&sink_id()),
        StagedTxn::of(&txn).unwrap().files[0].name
    );
    let mut bytes = s.root.get(&path).await.unwrap().unwrap().to_vec();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    s.root.delete(&path).await.unwrap();
    let e = sink.commit(key(4), vec![txn.clone()]).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivStreamStagedFileMissing);
    s.root.create(&path, bytes).await.unwrap();
    let e = sink.commit(key(4), vec![txn]).await.unwrap_err();
    assert!(e.to_string().contains("does not have the"), "{e}");
    assert!(s.table.writes().is_empty());
    assert_eq!(sink.spec.memory.held(), 0);
}

#[tokio::test]
async fn a_change_larger_than_the_memory_commits_nothing() {
    let s = setup_with(delta(), Table::default(), 1 << 12);
    let sink = MvStreamSink::new(s.spec);
    let rows: Vec<R<'_>> = (0..2_000).map(|i| (Some(i), "some text", 1)).collect();
    let txn = prepared(&sink, &task(0, 1, WRITER), 4, &rows).await;
    let e = sink.commit(key(4), vec![txn]).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    assert!(s.table.writes().is_empty());
}

#[tokio::test]
async fn a_transaction_of_another_form_is_refused() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let good = prepared(&sink, &task(0, 1, WRITER), 4, &[(Some(1), "a", 1)]).await;
    let mut newer = good.clone();
    newer.format_version = 2;
    let mut none = good.clone();
    none.payload = TxnPayload::None;
    let mut outside = good;
    let json = br#"{"files":[{"name":"../../epochs/3.json","rows":1,"crc32c":0}]}"#;
    outside.payload = TxnPayload::Inline(Arc::from(&json[..]));
    for (txn, says) in [
        (newer, "format version 2"),
        (none, "no list"),
        (outside, "epochs/3.json"),
    ] {
        let e = sink.commit(key(4), vec![txn.clone()]).await.unwrap_err();
        assert!(e.to_string().contains(says), "{e}");
        assert!(
            sink.abort(QUERY, &sink_id(), vec![txn]).await.is_err(),
            "{says}"
        );
    }
}

#[tokio::test]
async fn recovery_deletes_only_what_no_manifest_and_no_other_root_needs() {
    let s = setup(delta(), Table::default());
    let sink = MvStreamSink::new(s.spec);
    let other_root = WriterId::random();
    let row = [(Some(1), "a", 1)];
    let kept = prepared(&sink, &task(0, 2, WRITER), 4, &row).await;
    let _under_floor = prepared(&sink, &task(1, 1, WRITER), 4, &row).await;
    let _unnamed = prepared(&sink, &task(2, 2, WRITER), 5, &row).await;
    let _other = prepared(&sink, &task(3, 2, other_root), 5, &row).await;
    let _live = prepared(&sink, &task(4, 3, WRITER), 5, &row).await;
    let foreign = format!("{}/notes.txt", staged::dir(&sink_id()));
    s.root.create(&foreign, vec![1]).await.unwrap();
    let keep = [kept];
    let writers = BTreeSet::from([WRITER]);
    let cleanup = StagedCleanup {
        generation: 3,
        writer: WRITER,
        committed_through: None,
        closed_through: None,
        floor: Some((1, EpochId(4))),
        keep: &keep,
        writers: &writers,
    };
    let left = sink.recover(QUERY, &sink_id(), cleanup).await.unwrap();
    let mut stay: Vec<String> = names(&s.root).await;
    stay.sort();
    let has = |part: &str| stay.iter().any(|n| n.contains(part));
    assert_eq!(stay.len(), 5, "{stay:?}");
    assert!(has("-p0-") && has("-p1-") && has("-p3-") && has("-p4-") && has("notes.txt"));
    assert_eq!(left.files, 1);
    let other = stay.iter().find(|n| n.contains("-p3-")).unwrap();
    assert_eq!(left.bytes, StagedName::parse(other).unwrap().bytes);
}
