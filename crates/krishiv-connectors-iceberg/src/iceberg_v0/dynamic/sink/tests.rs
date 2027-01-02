// SPDX-License-Identifier: Apache-2.0
//! Tests of the whole sink, from a task's rows to the snapshot in a catalog in memory.

use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field};
use krishiv_common::error::ErrorClass;
use krishiv_common::secret::OptionValue;
use krishiv_exec::testing::standalone_task_context;
use krishiv_kernels::cast::FixedOffset;
use krishiv_memory::{SpillConfig, SpillManager};
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, TaskId};

use super::super::committer::tests::{Setup, key, sink_id, snapshot};
use super::super::task::Epoch;
use super::*;

/// Static, as its runtimes must not be dropped in a test's own.
pub(super) static TASK: LazyLock<StreamTaskContext> = LazyLock::new(|| StreamTaskContext {
    query: QueryId(5),
    task: TaskId {
        fragment: 0,
        partition: 0,
    },
    generation: 1,
    writer: WriterId([1; 16]),
    conf: Arc::default(),
    key_groups: 0..1,
    released: krishiv_stream::ReleasedThrough::default(),
    first_epoch: EpochId(0),
    exec: standalone_task_context().unwrap(),
});

pub(super) struct Spill {
    _dir: tempfile::TempDir,
    pub(super) manager: SpillManager,
}

impl Spill {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::Permissions::from_mode(0o700);
            std::fs::set_permissions(dir.path(), mode).unwrap();
        }
        let config = SpillConfig {
            dir: dir.path().to_path_buf(),
            ..SpillConfig::default()
        };
        Self {
            manager: SpillManager::open(&config).unwrap(),
            _dir: dir,
        }
    }
}

pub(super) fn schema(name: ArrowType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("Target", name, true),
        Field::new("id", ArrowType::Int64, true),
        Field::new("x", ArrowType::Int32, true),
        Field::new("name", ArrowType::Utf8, true),
    ]))
}

pub(super) fn options(more: &[(&str, &str)]) -> DynamicOptions {
    let needed = [
        ("dynamicTableColumn", "target"),
        ("dynamicNamespace", "lake.db"),
    ];
    let given = needed.iter().chain(more);
    let given: BTreeMap<_, _> = given
        .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
        .collect();
    DynamicOptions::parse(&given, true).unwrap().options
}

fn start(setup: &Setup, spill: &Spill) -> Start {
    let folder = setup.world.env.at("cp/sinks/s");
    Start {
        query: QueryId(5),
        id: sink_id(),
        options: options(&[]),
        schema: schema(ArrowType::Utf8),
        tables: Arc::clone(&setup.names) as Arc<dyn SinkTables>,
        io: setup.world.storage.io.clone(),
        folder: setup.world.storage.paths.locate(&folder).unwrap(),
        case_sensitive: false,
        dialect: ReadDialect::Current,
        wap: WriteBranchRequest::default(),
        grammar: TypeGrammar::default(),
        zone: Arc::new(FixedOffset(0)),
        spill: Some(spill.manager.scope().unwrap()),
        token: None,
        scope: None,
    }
}

/// One row for `db.t` per id.
fn rows(ids: std::ops::Range<i64>) -> Batch {
    let count = usize::try_from(ids.end - ids.start).unwrap();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["t"; count])),
        Arc::new(Int64Array::from_iter_values(ids)),
        Arc::new(Int32Array::from(vec![7; count])),
        Arc::new(StringArray::from(vec!["n"; count])),
    ];
    Batch::new(RecordBatch::try_new(schema(ArrowType::Utf8), columns).unwrap())
}

pub(super) fn epoch(number: u64) -> Epoch {
    Epoch {
        number,
        at_micros: 0,
    }
}

fn refusal(start: Start) -> KrishivError {
    DynamicSink::new(start).map(|_| ()).unwrap_err()
}

#[test]
fn the_rows_of_two_groups_are_two_snapshots() {
    let (setup, spill) = (Setup::new(), Spill::new());
    let sink = DynamicSink::new(start(&setup, &spill)).unwrap();
    let closed = Arc::clone(&setup.closed) as Arc<dyn ClosedGroups>;
    setup.run(sink.open_run(1, closed, false)).unwrap();
    let mut writer = sink.task_writer(&TASK).unwrap();
    // A task's writer is polled on the compute runtime, not on the one for I/O.
    let compute = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for (number, ids) in [(1, 0..3), (2, 3..5)] {
        writer.start_epoch(epoch(number)).unwrap();
        let txn = compute.block_on(async {
            writer.write(&rows(ids)).await.unwrap();
            writer.prepare(EpochId(number)).await.unwrap()
        });
        let done = setup.run(sink.commit(key(number, false), vec![txn]));
        assert_eq!(done.unwrap(), StreamCommitOutcome::Committed);
        setup.closed.0.store(number + 1, Ordering::SeqCst);
        let group = key(number, false);
        let closed = sink.coordinator().closed(&group, EpochId(number));
        setup.run(closed).unwrap();
    }
    let history = setup.world.catalog.history();
    assert_eq!(history, [snapshot(2, "2"), snapshot(1, "3")]);
    assert_eq!(sink.coordinator().metrics()["deferredTables"], "0");
}

#[test]
fn a_task_of_another_query_gets_no_writer() {
    let (setup, spill) = (Setup::new(), Spill::new());
    let mut start = start(&setup, &spill);
    start.query = QueryId(6);
    let sink = DynamicSink::new(start).unwrap();
    let error = sink.task_writer(&TASK).map(|_| ()).unwrap_err();
    assert!(error.to_string().contains("got a task of query"));
}

#[test]
fn a_column_that_an_option_names_must_be_there_once_and_as_a_string() {
    let (setup, spill) = (Setup::new(), Spill::new());
    let refused = |change: &dyn Fn(&mut Start)| {
        let mut start = start(&setup, &spill);
        change(&mut start);
        let error = refusal(start);
        let class = ErrorClass::KrishivInvalidFormatOptionValue;
        assert_eq!(error.error_class(), class);
        error.to_string()
    };
    let missing = refused(&|start| start.case_sensitive = true);
    assert!(missing.contains("no such column"), "{missing}");
    let number = refused(&|start| start.schema = schema(ArrowType::Int64));
    assert!(number.contains("not a string column"), "{number}");
    let twice = refused(&|start| {
        let field = |name| Field::new(name, ArrowType::Utf8, true);
        start.schema = Arc::new(Schema::new(vec![field("target"), field("TARGET")]));
    });
    assert!(twice.contains("more than one"), "{twice}");
    let shape_b = [
        ("dynamicPayloadColumn", "id"),
        ("dynamicSchemaColumn", "name"),
    ];
    let payload = refused(&|start| start.options = options(&shape_b));
    assert!(payload.contains("dynamicPayloadColumn"), "{payload}");

    // Names that differ in letter case are one column, or two in a case-sensitive session.
    for (payload, schemas) in [("TARGET", "name"), ("name", "TARGET"), ("name", "NAME")] {
        let named = [
            ("dynamicPayloadColumn", payload),
            ("dynamicSchemaColumn", schemas),
        ];
        let same = refused(&|start| start.options = options(&named));
        let reason = "another option names the same column";
        assert!(same.contains(reason), "{same}");
    }
    let mut start = start(&setup, &spill);
    let field = |name| Field::new(name, ArrowType::Utf8, true);
    let fields = ["target", "TARGET", "name"].map(field);
    start.schema = Arc::new(Schema::new(fields.to_vec()));
    start.options = options(&[
        ("dynamicPayloadColumn", "TARGET"),
        ("dynamicSchemaColumn", "name"),
    ]);
    start.case_sensitive = true;
    DynamicSink::new(start).unwrap();
}

#[test]
fn a_process_that_cannot_spill_is_refused() {
    let (setup, spill) = (Setup::new(), Spill::new());
    let mut start = start(&setup, &spill);
    start.spill = None;
    let error = refusal(start).to_string();
    assert!(error.contains("krishiv.spill.dir"), "{error}");
}

/// Counts the calls that run at once.
#[derive(Debug, Default)]
struct Slow {
    now: AtomicUsize,
    most: AtomicUsize,
}

#[async_trait]
impl SinkTables for Slow {
    async fn open(&self, _: &[String], _: &str) -> Result<NamedTable> {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.now.fetch_sub(1, Ordering::SeqCst);
        Ok(NamedTable::Missing)
    }

    async fn create_table(&self, _: &[String], _: &str, _: &Value) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }

    async fn create_namespace(&self, _: &[String]) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }
}

#[tokio::test]
async fn the_catalog_gets_no_more_calls_at_once_than_the_option_allows() {
    let slow = Arc::new(Slow::default());
    let gated = Gated {
        tables: Arc::clone(&slow) as Arc<dyn SinkTables>,
        gate: Arc::new(CatalogGate::new(2)),
    };
    let calls = (0..8).map(|_| gated.open(&[], "t"));
    for answer in futures::future::join_all(calls).await {
        answer.unwrap();
    }
    assert_eq!(slow.most.load(Ordering::SeqCst), 2);
}
