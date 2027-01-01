// SPDX-License-Identifier: Apache-2.0
//! The reader over checkpoints whose state the deduplication operator itself wrote.

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType as ArrowType, Field, Fields, TimeUnit};
use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_state::{MemoryBackend, StateBackend, StateOperatorId};
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::*;

mod goldens;

use crate::context::StreamTaskContext;
use crate::dedup::{DedupKeyPart, DedupKind, DedupTime, StreamDedup, StreamDedupSpec};
use crate::log_entry::{EntryHeader, StartBody};
use crate::manifest::tests::sample;
use crate::operator::{EmitStep, EmitTrigger, StreamStateOp as _};
use crate::plan_check::{LINEAGE_VERSION, OperatorDescriptor};
use crate::state_layout::test_layout;

const SECOND: i64 = 1_000_000;
const OPERATOR: StateOperatorId = StateOperatorId(3);
const WITHIN: DedupKind = DedupKind::WithinWatermark {
    delay_us: 10 * SECOND,
};

/// A key column, an event time in seconds.
type Row<'a> = (Option<&'a str>, Option<i64>);

fn time_type() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn field(name: &str, data_type: DataType) -> StructField {
    StructField::new(name, data_type, true)
}

/// The input: `k`, `t`, and `w`, the tumbling window of ten seconds that holds `t`.
fn input(rows: &[Row<'_>]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|r| r.0).collect();
    let times = |of: fn(i64) -> i64| -> ArrayRef {
        let times: TimestampMicrosecondArray =
            (rows.iter()).map(|r| r.1.map(|t| of(t) * SECOND)).collect();
        Arc::new(times.with_timezone("UTC"))
    };
    let bounds: Fields = ["start", "end"]
        .map(|name| Field::new(name, time_type(), true))
        .to_vec()
        .into();
    let window = StructArray::new(
        bounds.clone(),
        vec![
            times(|t| t - t.rem_euclid(10)),
            times(|t| t - t.rem_euclid(10) + 10),
        ],
        None,
    );
    let schema = Schema::new(vec![
        Field::new("k", ArrowType::Utf8, true),
        Field::new("t", time_type(), true),
        Field::new("w", ArrowType::Struct(bounds), false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(keys), times(|t| t), Arc::new(window)],
    )
    .expect("a batch")
}

/// Which columns are the key.
#[derive(Clone, Copy, PartialEq)]
enum Keys {
    K,
    KAndTime,
    KAndWindow,
}

fn key_parts(keys: Keys) -> (Vec<DedupKeyPart>, Vec<StructField>) {
    let part = |ordinal, field, data_type| DedupKeyPart {
        ordinal,
        field,
        data_type,
    };
    let time = DataType::Timestamp;
    match keys {
        Keys::K => (
            vec![part(0, None, DataType::String)],
            vec![field("k", DataType::String)],
        ),
        Keys::KAndTime => (
            vec![part(0, None, DataType::String), part(1, None, time.clone())],
            vec![field("k", DataType::String), field("t", time)],
        ),
        Keys::KAndWindow => (
            vec![
                part(0, None, DataType::String),
                part(2, Some(0), time.clone()),
                part(2, Some(1), time.clone()),
            ],
            // Each part has the nullability of the window.
            vec![
                field("k", DataType::String),
                StructField::new("w.start", time.clone(), false),
                StructField::new("w.end", time, false),
            ],
        ),
    }
}

/// The operator as a checkpoint stores it.
fn stored(keys: Keys, kind: DedupKind) -> StoredOperator {
    let (parts, fields) = key_parts(keys);
    let types: Vec<_> = parts.into_iter().map(|p| p.data_type).collect();
    let names = StreamDedup::state_names(&types, kind).expect("the names");
    let (kind, value) = match kind {
        DedupKind::Keys => (OperatorKind::Dedupe, vec![]),
        DedupKind::WithinWatermark { .. } => (
            OperatorKind::DedupeWithinWatermark,
            vec![StructField::new("expiresAtMicros", DataType::Long, false)],
        ),
    };
    let mut descriptor = OperatorDescriptor::new(kind, fields, value);
    let schemas = (descriptor.states.remove(OperatorDescriptor::DEFAULT_STATE)).expect("the state");
    for name in &names {
        descriptor.states.insert(name.clone(), schemas.clone());
    }
    StoredOperator {
        ordinal: 0,
        lineage_version: LINEAGE_VERSION,
        descriptor,
        places: test_layout(&names).states,
        ttl: None,
    }
}

/// The snapshot of the task of `groups` after it saw `rows`, taken at `epoch`.
async fn written(
    backend: &Arc<dyn StateBackend>,
    shape: (Keys, DedupKind),
    groups: Range<u32>,
    epoch: u64,
    rows: &[Row<'_>],
) -> Vec<StateSnapshot> {
    let step = Step {
        late_us: i64::MIN,
        evict_us: i64::MIN,
        rows,
    };
    let mut snapshots = written_by_epoch(backend, shape, groups, epoch, &[step]).await;
    snapshots.remove(0)
}

/// What one epoch brings: its watermarks and its rows.
struct Step<'a> {
    late_us: i64,
    evict_us: i64,
    rows: &'a [Row<'a>],
}

/// The snapshots of the task of `groups` at the end of each epoch, from epoch `first` on.
async fn written_by_epoch(
    backend: &Arc<dyn StateBackend>,
    (keys, kind): (Keys, DedupKind),
    groups: Range<u32>,
    first: u64,
    steps: &[Step<'_>],
) -> Vec<Vec<StateSnapshot>> {
    let (parts, _) = key_parts(keys);
    let types: Vec<_> = parts.iter().map(|p| p.data_type.clone()).collect();
    let op = StreamDedup::new(StreamDedupSpec {
        operator: OPERATOR,
        schema: input(&[]).schema(),
        layout: test_layout(&StreamDedup::state_names(&types, kind).expect("the names")),
        time: Some(DedupTime {
            ordinal: if keys == Keys::KAndWindow { 2 } else { 1 },
            window: keys == Keys::KAndWindow,
        }),
        keys: parts,
        kind,
        backend: Arc::clone(backend),
        restore: None,
    })
    .expect("an operator");
    let ctx = StreamTaskContext {
        query: QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: groups.start,
        },
        generation: 0,
        writer: WriterId([1; 16]),
        conf: Arc::default(),
        key_groups: groups,
        released: crate::released::ReleasedThrough::default(),
        exec: standalone_task_context().expect("a context"),
    };
    let mut local = op.local_state(&ctx).await.expect("a task");
    let mut snapshots = Vec::new();
    for (epoch, step) in (first..).map(EpochId).zip(steps) {
        let start = EmitTrigger::EpochStart(Arc::new(EpochContext {
            epoch,
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: step.late_us,
                for_eviction_us: step.evict_us,
            },
        }));
        op.emit(&start, &mut local).await.expect("an epoch");
        let batch = Batch::new(input(step.rows));
        (op.prefetch(0, &batch, 1 << 20, &mut local).await).expect("a prefetch");
        op.process(0, &batch, &mut local).expect("a batch");
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch,
            kind: BarrierKind::Checkpoint,
        });
        match op.emit(&barrier, &mut local).await.expect("a barrier") {
            EmitStep::Done(Some(taken)) => snapshots.push(taken),
            _ => panic!("a checkpoint gives snapshots"),
        }
    }
    snapshots
}

fn manifest(
    epoch: u64,
    operator: StoredOperator,
    state: Vec<StateSnapshot>,
    ranges: u32,
) -> Manifest {
    let mut m = sample();
    m.query_id = QueryId(1);
    m.generation = 0;
    m.epoch = EpochId(epoch);
    m.operators = BTreeMap::from([(OPERATOR, operator)]);
    m.state = BTreeMap::from([(OPERATOR, state)]);
    m.key_group_ranges = ranges;
    m.next_state_slot = 9;
    m
}

/// A manifest of `epoch` with an operator that has no state yet.
fn empty(epoch: u64) -> Manifest {
    manifest(epoch, stored(Keys::K, DedupKind::Keys), vec![], 4)
}

/// A checkpoint folder being written.
struct Folder {
    store: Arc<InMemory>,
    log: CheckpointLog,
    headers: Vec<EntryHeader>,
}

impl Folder {
    async fn new() -> Self {
        Self::on(Arc::new(InMemory::new())).await
    }

    async fn on(store: Arc<InMemory>) -> Self {
        let log = CheckpointLog::new(root(&store), WriterId([1; 16]));
        let mut folder = Self {
            store,
            log,
            headers: vec![],
        };
        folder.start(None).await;
        folder
    }

    fn slot(&self) -> u64 {
        self.headers.len() as u64
    }

    async fn add(&mut self, header: EntryHeader, body: EntryBody) {
        let created = self.log.create_entry(self.slot(), &header, &body).await;
        assert!(created.expect("an entry"));
        self.headers.push(header);
    }

    /// A start, which goes back to the checkpoint of `rollback`.
    async fn start(&mut self, rollback: Option<u64>) {
        let mut header = EntryHeader::start(self.headers.last(), Some(self.slot() + 1), 0);
        if let Some(epoch) = rollback {
            header = header.with_rollback(self.slot(), epoch, self.slot() + 1);
        }
        let body = EntryBody::Start(StartBody {
            update_id: None,
            expected_checkpoint: None,
        });
        self.add(header, body).await;
    }

    async fn checkpoint(&mut self, manifest: Manifest) {
        let last = self.headers.last().expect("a start");
        let header = EntryHeader::checkpoint(last, last.token, 0, manifest.epoch);
        self.add(header, EntryBody::Checkpoint(Box::new(manifest)))
            .await;
    }

    async fn commit(&self, epoch: u64) {
        (self.log.create_marker(EpochId(epoch)).await).expect("a marker");
    }

    async fn plan(&self, options: &[(&str, &str)]) -> Result<StateRead> {
        let given = GivenOptions::parse(options.iter().copied())?;
        StateRead::plan(root(&self.store), "memory:/c", given).await
    }

    async fn batch(&self, options: &[(&str, &str)]) -> std::result::Result<i64, String> {
        let read = self.plan(options).await;
        read.map(|r| r.options().batch_id).map_err(|e| chain(&e))
    }

    /// Every file and its bytes.
    async fn files(&self) -> BTreeMap<String, Bytes> {
        files(&self.store).await
    }
}

async fn files(store: &InMemory) -> BTreeMap<String, Bytes> {
    let mut found = BTreeMap::new();
    let listed: Vec<_> = store.list(None).try_collect().await.expect("a listing");
    for file in listed {
        let got = store.get(&file.location).await.expect("a file");
        found.insert(file.location.to_string(), got.bytes().await.expect("bytes"));
    }
    found
}

fn root(store: &Arc<InMemory>) -> CheckpointRoot {
    CheckpointRoot::new(Arc::clone(store) as Arc<dyn ObjectStore>, Path::from("c"))
}

/// The error and its causes.
fn chain(error: &KrishivError) -> String {
    let mut text = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        text = format!("{text} <- {cause}");
        source = cause.source();
    }
    text
}

fn cell(array: &dyn Array, row: usize) -> String {
    if array.is_null(row) {
        return "null".to_owned();
    }
    match array.data_type() {
        ArrowType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        ArrowType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        ArrowType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        ArrowType::Timestamp(..) => {
            let time = array.as_primitive::<TimestampMicrosecondType>().value(row);
            format!("{}s", time / SECOND)
        }
        ArrowType::Null => "null".to_owned(),
        ArrowType::Struct(_) => {
            let fields = array.as_struct().columns().iter();
            let fields: Vec<_> = fields.map(|c| cell(c, row)).collect();
            format!("{{{}}}", fields.join(","))
        }
        other => panic!("a column of {other}"),
    }
}

/// The rows of `partition`, as `key value`.
async fn partition(
    read: &StateRead,
    source: &Arc<dyn SnapshotSource>,
    partition: u32,
) -> Result<Vec<String>> {
    let exec = standalone_task_context()?;
    let batches: Vec<Batch> = read
        .open(partition, source, Arc::clone(exec.query().pool()))
        .try_collect()
        .await?;
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.data();
        assert_eq!(batch.schema(), read.schema());
        for row in 0..batch.num_rows() {
            assert_eq!(cell(batch.column(2), row), partition.to_string());
            rows.push(format!(
                "{} {}",
                cell(batch.column(0), row),
                cell(batch.column(1), row)
            ));
        }
    }
    Ok(rows)
}

async fn all(read: &StateRead, source: &Arc<dyn SnapshotSource>) -> Vec<String> {
    let mut rows = Vec::new();
    for p in 0..read.partitions() {
        rows.extend(partition(read, source, p).await.expect("rows"));
    }
    rows.sort();
    rows
}

fn memory() -> (Arc<dyn StateBackend>, Arc<dyn SnapshotSource>) {
    let backend = Arc::new(MemoryBackend::new());
    (Arc::clone(&backend) as _, backend)
}

#[tokio::test]
async fn each_kind_of_deduplication_shows_sparks_columns() {
    let rows = [(Some("a"), Some(1)), (Some("b"), Some(2)), (None, Some(3))];
    let window = "struct<k:string,w:struct<start:timestamp,end:timestamp>>";
    let cases = [
        (
            (Keys::K, DedupKind::Keys),
            ("struct<k:string>", "struct<__dummy__:void>"),
            ["{a} {null}", "{b} {null}", "{null} {null}"],
        ),
        (
            (Keys::KAndTime, DedupKind::Keys),
            ("struct<k:string,t:timestamp>", "struct<__dummy__:void>"),
            ["{a,1s} {null}", "{b,2s} {null}", "{null,3s} {null}"],
        ),
        (
            (Keys::KAndWindow, DedupKind::Keys),
            (window, "struct<__dummy__:void>"),
            [
                "{a,{0s,10s}} {null}",
                "{b,{0s,10s}} {null}",
                "{null,{0s,10s}} {null}",
            ],
        ),
        (
            (Keys::K, WITHIN),
            ("struct<k:string>", "struct<expiresAtMicros:bigint>"),
            ["{a} {11000000}", "{b} {12000000}", "{null} {13000000}"],
        ),
    ];
    for (shape, (key, value), expected) in cases {
        let (backend, source) = memory();
        let state = written(&backend, shape, 0..KEY_GROUPS, 2, &rows).await;
        let mut folder = Folder::new().await;
        folder
            .checkpoint(manifest(2, stored(shape.0, shape.1), state, 3))
            .await;
        folder.commit(2).await;
        let read = folder.plan(&[]).await.expect("a plan");
        let columns = read.columns();
        let types: Vec<_> = (columns.iter())
            .map(|c| (c.name(), c.data_type().simple_string()))
            .collect();
        let expect_type = |name, t: &str| (name, t.to_owned());
        assert_eq!(
            types,
            [
                expect_type("key", key),
                expect_type("value", value),
                expect_type("partition_id", "int")
            ]
        );
        assert_eq!(read.partitions(), 3);
        assert_eq!(all(&read, &source).await, expected);
    }
}

#[tokio::test]
async fn the_partitions_of_a_rescaled_query_split_its_rows() {
    let names: Vec<String> = (0..200).map(|i| format!("k{i:03}")).collect();
    let rows: Vec<Row<'_>> = names.iter().map(|n| (Some(n.as_str()), Some(1))).collect();
    let shape = (Keys::K, DedupKind::Keys);
    let (backend, source) = memory();
    let whole = written(&backend, shape, 0..KEY_GROUPS, 1, &rows).await;
    let plan = |state: Vec<StateSnapshot>, ranges| {
        let options = GivenOptions::parse([]).and_then(|o| o.resolve("c", Some(1)));
        let operator = stored(shape.0, shape.1);
        StateRead::of_manifest(
            options.expect("options"),
            &manifest(1, operator, state, ranges),
        )
        .expect("a plan")
    };
    let two = plan(whole, 2);
    let mut halves = Vec::new();
    let mut state = Vec::new();
    for p in 0..2 {
        let half = partition(&two, &source, p).await.expect("rows");
        assert!(!half.is_empty() && half.len() < 200);
        let keys: Vec<&str> = (half.iter())
            .map(|r| r.trim_start_matches('{').split('}').next().expect("a key"))
            .collect();
        let mine: Vec<Row<'_>> = keys.iter().map(|k| (Some(*k), Some(1))).collect();
        // Each half is a task of its own now: the operator refuses a key of another task.
        state.extend(written(&backend, shape, key_group_range(p, 2), 1, &mine).await);
        halves.push(half);
    }
    // In any order, as a checkpoint may name them.
    state.reverse();
    let one = plan(state.clone(), 1);
    let mut rows = halves.concat();
    rows.sort();
    assert_eq!(rows.len(), 200);
    assert_eq!(all(&one, &source).await, rows);
    assert_eq!(all(&plan(state.clone(), 7), &source).await, rows);

    let options = GivenOptions::parse([]).and_then(|o| o.resolve("c", Some(1)));
    let lost = manifest(1, stored(shape.0, shape.1), state[..1].to_vec(), 2);
    let error = StateRead::of_manifest(options.expect("options"), &lost).expect_err("a refusal");
    assert!(
        chain(&error).contains("key group 0 exactly once"),
        "{}",
        chain(&error)
    );
}

#[test]
fn snapshots_that_overlap_are_refused() {
    let state = sample().state.into_values().next().expect("snapshots");
    assert!(check_cover(&state).is_ok());
    let twice: Vec<_> = state.iter().chain(&state[1..]).cloned().collect();
    assert!(chain(&check_cover(&twice).expect_err("a refusal")).contains("key group 2048"));
}

#[tokio::test]
async fn a_read_reports_memory_it_cannot_have() {
    let names: Vec<String> = (0..2000).map(|i| format!("{i:0100}")).collect();
    let rows: Vec<Row<'_>> = names.iter().map(|n| (Some(n.as_str()), Some(1))).collect();
    let shape = (Keys::K, DedupKind::Keys);
    let (backend, source) = memory();
    let state = written(&backend, shape, 0..KEY_GROUPS, 1, &rows).await;
    let mut folder = Folder::new().await;
    (folder.checkpoint(manifest(1, stored(shape.0, shape.1), state, 1))).await;
    folder.commit(1).await;
    let read = folder.plan(&[]).await.expect("a plan");
    let exec = limited_task_context(64 << 10).expect("a context");
    let mut found = read.open(0, &source, Arc::clone(exec.query().pool()));
    let error = found.next().await.expect("an item").expect_err("no memory");
    assert!(error.to_string().contains("MEMORY"), "{error}");
}

#[tokio::test]
async fn a_lost_state_file_is_an_error_and_not_the_end() {
    let (backend, _) = memory();
    let shape = (Keys::K, DedupKind::Keys);
    let state = written(&backend, shape, 0..KEY_GROUPS, 1, &[(Some("a"), Some(1))]).await;
    let mut folder = Folder::new().await;
    (folder.checkpoint(manifest(1, stored(shape.0, shape.1), state, 1))).await;
    folder.commit(1).await;
    let read = folder.plan(&[]).await.expect("a plan");
    // Another backend, which has no such snapshot.
    let (_, other) = memory();
    let error = partition(&read, &other, 0).await.expect_err("an error");
    let error = chain(&error);
    assert!(error.contains("CANNOT_LOAD_STATE_STORE"), "{error}");
    assert!(error.contains("batch 1"), "{error}");
}

#[tokio::test]
async fn an_operator_without_state_has_no_rows() {
    let mut folder = Folder::new().await;
    folder.checkpoint(empty(0)).await;
    folder.commit(0).await;
    let read = folder.plan(&[]).await.expect("a plan");
    assert_eq!(read.partitions(), 4);
    assert_eq!(all(&read, &memory().1).await, [""; 0]);
}

#[tokio::test]
async fn the_batch_is_committed_has_a_checkpoint_and_is_never_an_older_one() {
    let mut folder = Folder::new().await;
    let none = folder.batch(&[]).await.expect_err("no batch");
    assert!(none.contains("STDS_COMMITTED_BATCH_UNAVAILABLE"), "{none}");
    for epoch in [2, 4, 7, 8] {
        folder.checkpoint(empty(epoch)).await;
    }
    for epoch in [2, 7] {
        folder.commit(epoch).await;
    }
    assert_eq!(folder.batch(&[]).await, Ok(7));
    assert_eq!(folder.batch(&[("batchId", "4")]).await, Ok(4));
    for (batch, class) in [
        ("8", "STDS_COMMITTED_BATCH_UNAVAILABLE"),
        ("1", "STDS_COMMITTED_BATCH_UNAVAILABLE"),
        ("5", "STDS_OFFSET_LOG_UNAVAILABLE"),
    ] {
        let error = (folder.batch(&[("batchId", batch)]).await).expect_err("a refusal");
        assert!(error.contains(class), "{batch}: {error}");
        assert!(
            error.contains(&format!("batch {batch} ")),
            "{batch}: {error}"
        );
    }
}

#[tokio::test]
async fn a_batch_that_was_rolled_back_is_gone_until_it_runs_again() {
    let mut folder = Folder::new().await;
    for epoch in [1, 2, 3] {
        folder.checkpoint(empty(epoch)).await;
        folder.commit(epoch).await;
    }
    folder.start(Some(1)).await;
    assert_eq!(folder.batch(&[]).await, Ok(1));
    let error = (folder.batch(&[("batchId", "3")]).await).expect_err("a refusal");
    assert!(error.contains("rolled back"), "{error}");
    let mut again = empty(2);
    again.bad_records = 77;
    folder.checkpoint(again).await;
    assert_eq!(folder.batch(&[]).await, Ok(2));
    // A later start that goes nowhere keeps the rollback.
    folder.start(None).await;
    assert!(folder.batch(&[("batchId", "3")]).await.is_err());
}

#[tokio::test]
async fn a_damaged_checkpoint_is_named_and_an_older_state_is_not_shown_for_it() {
    let mut folder = Folder::new().await;
    for epoch in [1, 2] {
        folder.checkpoint(empty(epoch)).await;
        folder.commit(epoch).await;
    }
    let path = Path::from("c").join("log").join("2.json");
    let mut bytes = folder.files().await[path.as_ref()].to_vec();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    folder
        .store
        .put(&path, bytes.into())
        .await
        .expect("a write");
    for options in [&[][..], &[("batchId", "2")]] {
        let error = folder.batch(options).await.expect_err("a refusal");
        assert!(error.contains("log/2.json"), "{error}");
    }
    assert_eq!(folder.batch(&[("batchId", "1")]).await, Ok(1));
}

#[tokio::test]
async fn a_damaged_marker_leaves_the_one_before() {
    let mut folder = Folder::new().await;
    for epoch in [1, 2] {
        folder.checkpoint(empty(epoch)).await;
        folder.commit(epoch).await;
    }
    let path = Path::from("c").join("commits").join("2");
    (folder.store.put(&path, "{".into()).await).expect("a write");
    assert_eq!(folder.batch(&[]).await, Ok(1));
}

#[tokio::test]
async fn a_checkpoint_of_apache_spark_or_of_a_newer_build_is_refused() {
    let store = Arc::new(InMemory::new());
    (store.put(&Path::from("c/offsets/0"), "v1\n{}".into()).await).expect("a write");
    let error = StateRead::plan(root(&store), "c", GivenOptions::parse([]).expect("options"))
        .await
        .expect_err("a refusal");
    assert!(error.to_string().contains("Apache Spark"), "{error}");

    let mut folder = Folder::new().await;
    let mut newer = empty(1);
    newer.plan_features.insert("from_the_future".to_owned());
    folder.checkpoint(newer).await;
    folder.commit(1).await;
    let error = folder.batch(&[]).await.expect_err("a refusal");
    assert!(error.contains("from_the_future"), "{error}");
}

#[tokio::test]
async fn the_options_are_checked_against_the_operator() {
    let mut folder = Folder::new().await;
    let other = |ordinal, kind| StoredOperator {
        ordinal,
        ..StoredOperator {
            descriptor: OperatorDescriptor::new(kind, vec![], vec![]),
            places: test_layout(&[OperatorDescriptor::DEFAULT_STATE]).states,
            ..stored(Keys::K, DedupKind::Keys)
        }
    };
    let mut m = empty(1);
    let kinds = [
        OperatorKind::SymmetricHashJoin,
        OperatorKind::TransformWithState,
    ];
    for (i, kind) in (1..).zip(kinds) {
        let mut operator = other(i, kind);
        for place in operator.places.values_mut() {
            place.slot.0 = 8 + u16::try_from(i).expect("small");
        }
        m.operators.insert(StateOperatorId(3 + i), operator);
    }
    m.next_operator_id = 9;
    m.next_state_slot = 20;
    folder.checkpoint(m).await;
    folder.commit(1).await;
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[("operatorId", "3")], "STDS_FAILED_TO_READ_STATE_SCHEMA"),
        // Spark takes a store's name for a state variable's.
        (
            &[("storeName", "left")],
            "Providing state variable names is only supported with the transformWithState operator. Found \
             operator=dedupe.",
        ),
        (&[("joinSide", "left")], "STDS_FAILED_TO_READ_STATE_SCHEMA"),
        (
            &[("stateVarName", "v")],
            "Providing state variable names is only supported with the transformWithState operator. Found \
             operator=dedupe. Please remove this option and re-run the query.",
        ),
        (
            &[("readRegisteredTimers", "true")],
            "Providing readRegisteredTimers=true is only supported",
        ),
        (&[("operatorId", "1")], "symmetricHashJoin"),
        (&[("operatorId", "2")], "STDS_REQUIRED_OPTION_UNSPECIFIED"),
        (
            &[("operatorId", "2"), ("stateVarName", "v")],
            "transformWithStateExec",
        ),
        (
            &[("readChangeFeed", "true"), ("changeStartBatchId", "0")],
            "readChangeFeed",
        ),
        (
            &[("snapshotStartBatchId", "0"), ("snapshotPartitionId", "0")],
            "snapshotStartBatchId",
        ),
    ];
    for (options, part) in cases {
        let error = folder.batch(options).await.expect_err("a refusal");
        assert!(error.contains(part), "{options:?}: {error}");
    }
}

/// The durable backend, over the store that holds the log too.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_read_of_a_durable_checkpoint_changes_no_file() {
    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};

    let store = Arc::new(InMemory::new());
    let state_store = StateStore::for_tests(Arc::clone(&store) as Arc<dyn ObjectStore>);
    let options = SlateDbOptions::default();
    let backend = Arc::new(SlateDbBackend::new(
        state_store,
        Path::from("c/state"),
        &options,
    ));
    let shape = (Keys::K, WITHIN);
    let writer = Arc::clone(&backend) as Arc<dyn StateBackend>;
    let rows = [(Some("a"), Some(1)), (Some("b"), Some(2))];
    let state = written(&writer, shape, 0..KEY_GROUPS, 1, &rows).await;
    let mut folder = Folder::on(Arc::clone(&store)).await;
    (folder.checkpoint(manifest(1, stored(shape.0, shape.1), state, 2))).await;
    folder.commit(1).await;
    let before = files(&store).await;
    let read = folder.plan(&[]).await.expect("a plan");
    let source = backend as Arc<dyn SnapshotSource>;
    assert_eq!(
        all(&read, &source).await,
        ["{a} {11000000}", "{b} {12000000}"]
    );
    assert!(
        files(&store).await == before,
        "the read changed the checkpoint"
    );
}
