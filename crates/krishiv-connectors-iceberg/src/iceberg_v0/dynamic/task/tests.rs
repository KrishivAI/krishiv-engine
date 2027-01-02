// SPDX-License-Identifier: Apache-2.0
//! Tests of one task of the dynamic sink, with real files and a catalog in memory.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use arrow_array::Int64Array;
use arrow_schema::Field;
use iceberg::TableCreation;
use iceberg::spec::{NestedField, TableMetadataBuilder, UnboundPartitionSpec};
use krishiv_kernels::cast::FixedOffset;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_types::TypeGrammar;
use krishiv_types::stream::{QueryId, SinkId};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::super::super::provider_tests::{Env, env};
use super::super::super::sink_tests::local_path;
use super::super::super::types::{new_schema, spark_schema};
use super::super::clean::{Bounds, TouchedId, orphans};
use super::super::evolve::Rules;
use super::super::payload::PayloadKind;
use super::super::records::tests::Sink;
use super::super::resolve::Found;
use super::*;

const WRITER: WriterId = WriterId([0xab; 16]);
const RULES: Rules = Rules {
    case_sensitive: false,
    max_columns: 100,
};

/// Tables by name, lower case. A change adds columns; a column of another type is a conflict.
pub(crate) struct Tables {
    folder: String,
    registered: Registered,
    tables: Mutex<HashMap<String, TableMetadata>>,
}

impl Tables {
    /// A table with these columns. One that is not nullable is `required`, which
    /// [`new_schema`] never writes.
    fn create(&self, name: &str, columns: &StructType) {
        let optional = new_schema(columns).unwrap();
        let fields = optional.as_struct().fields().iter().zip(columns.fields());
        let fields = fields.map(|(field, column)| {
            let mut field = NestedField::clone(field);
            field.required = !column.nullable();
            Arc::new(field)
        });
        let schema = iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name(name.to_owned())
            .location(format!("{}/{name}", self.folder))
            .schema(schema)
            .partition_spec(UnboundPartitionSpec::default())
            .build();
        let made = TableMetadataBuilder::from_table_creation(creation)
            .unwrap()
            .build()
            .unwrap();
        let mut tables = self.tables.lock().unwrap();
        tables.insert(name.to_owned(), made.metadata);
    }
}

#[async_trait::async_trait]
impl Loader for Arc<Tables> {
    type Table = OpenTable;

    async fn load(&self, name: &Target) -> Result<Option<Found<OpenTable>>, KrishivError> {
        let tables = self.tables.lock().unwrap();
        let found = tables.get(&name.table.to_lowercase());
        Ok(found.map(|metadata| Found {
            uuid: metadata.uuid().to_string(),
            schema: metadata.current_schema().as_struct().clone(),
            refused: None,
            table: OpenTable {
                metadata: Arc::new(metadata.clone()),
                registered: self.registered.clone(),
                target: None,
                branch: "main".to_owned(),
            },
        }))
    }
}

#[async_trait::async_trait]
impl Changer for Arc<Tables> {
    async fn change(&self, name: &Target, rows: &StructType) -> Result<(), Refusal> {
        let key = name.table.to_lowercase();
        let old = self.tables.lock().unwrap().get(&key).cloned();
        let Some(old) = old else {
            self.create(&key, rows);
            return Ok(());
        };
        let mut columns = spark_schema(old.current_schema())
            .unwrap()
            .fields()
            .to_vec();
        for field in rows.fields() {
            match columns.iter().find(|c| c.name() == field.name()) {
                Some(c) if c.data_type() == field.data_type() => {}
                Some(_) => {
                    let path = [field.name().to_owned()];
                    let error = Conflict::new(&path, "one type", "another").into_error(&key);
                    return Err(Refusal::Conflict(error));
                }
                None => columns.push(field.clone()),
            }
        }
        // Flat columns, and new ones only at the end: the old ones keep their ids.
        let changed = old
            .into_builder(None)
            .add_current_schema(new_schema(&StructType::new(columns)).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let mut tables = self.tables.lock().unwrap();
        tables.insert(key, changed.metadata);
        Ok(())
    }
}

/// Spilled runs kept in memory.
#[derive(Clone)]
pub(crate) struct VecRuns;

impl Runs for VecRuns {
    type Writer = Vec<RecordBatch>;
    type Run = Vec<RecordBatch>;
    type Reader = std::vec::IntoIter<RecordBatch>;

    async fn create(&self, _: SchemaRef) -> Result<Self::Writer, KrishivError> {
        Ok(Vec::new())
    }

    async fn put(&self, to: &mut Self::Writer, rows: &RecordBatch) -> Result<(), KrishivError> {
        to.push(rows.clone());
        Ok(())
    }

    async fn close(&self, writer: Self::Writer) -> Result<Self::Run, KrishivError> {
        Ok(writer)
    }

    async fn read(&self, run: Self::Run) -> Result<Self::Reader, KrishivError> {
        Ok(run.into_iter())
    }

    async fn next(&self, from: &mut Self::Reader) -> Result<Option<RecordBatch>, KrishivError> {
        Ok(from.next())
    }

    fn release(&self, _: &mut Self::Reader) {}
}

type TestResolver = Resolver<Arc<Tables>, Arc<Tables>>;
type TestTask = Task<Arc<Tables>, Arc<Tables>, VecRuns>;

pub(crate) struct World {
    pub(crate) env: Env,
    pub(crate) sink: Sink,
    pub(crate) tables: Arc<Tables>,
}

impl World {
    pub(crate) fn new() -> Self {
        let env = env();
        let tables = Arc::new(Tables {
            folder: format!("file://{}/dynamic", env.dir.path().display()),
            registered: env.reg.registered().unwrap(),
            tables: Mutex::default(),
        });
        Self {
            env,
            sink: Sink::new(),
            tables,
        }
    }

    fn folders(&self) -> Folders {
        let id = TouchedId {
            generation: 3,
            task: 2,
            attempt: 5,
            n: 0,
        };
        let sink = SinkId::parse("s1").unwrap();
        Folders::new(self.sink.records.clone(), QueryId(5), &sink, WRITER, id)
    }

    /// What a task gets, with the dead-letter table `db.dead` when asked.
    pub(crate) fn parts(&self, dead_letter: bool) -> (Arc<TestResolver>, Arc<Settings>) {
        let dead_letter = dead_letter.then(|| Target {
            namespace: vec!["db".to_owned()],
            table: "dead".to_owned(),
        });
        let (loader, changer) = (Arc::clone(&self.tables), Arc::clone(&self.tables));
        let resolver = Resolver::new(
            loader,
            changer,
            RULES,
            dead_letter.clone(),
            Duration::from_secs(3600),
        );
        let settings = Arc::new(Settings {
            router: Router::new(vec!["db".to_owned()], 1, dead_letter.clone()),
            dead_letter,
            in_flight: 4,
            partition_id: 2,
            attempt_id: 5,
            write_id: "w".to_owned(),
            folders: self.folders(),
            json: JsonOptions::default(),
            zone: Arc::new(FixedOffset(0)),
        });
        (Arc::new(resolver), settings)
    }

    /// A task that keeps `max_open` files open.
    fn task(&self, input: Input, dead_letter: bool, max_open: usize) -> TestTask {
        let (resolver, settings) = self.parts(dead_letter);
        let epoch = Epoch {
            number: 7,
            at_micros: 1_000_000,
        };
        Task::new(
            resolver,
            input,
            settings,
            epoch,
            VecRuns,
            max_open,
            consumer(),
        )
    }

    /// Writes `batches` in one task.
    fn run(
        &self,
        mut task: TestTask,
        batches: &[RecordBatch],
    ) -> Result<Vec<Staged>, KrishivError> {
        self.env.rt.block_on(async {
            for batch in batches {
                task.write(batch).await?;
            }
            Ok(task.finish(7).await?.0)
        })
    }

    /// The Parquet files that the tables' folders hold.
    pub(crate) fn files(&self) -> Vec<PathBuf> {
        let mut folders = vec![self.env.dir.path().to_path_buf()];
        let mut found = Vec::new();
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    found.push(path);
                }
            }
        }
        found
    }
}

pub(crate) fn consumer() -> Arc<ConsumerHandle> {
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    ConsumerHandle::register(pool, "dynamic", None)
}

/// Rows `(t string, id long)`: the table's name and one value.
pub(crate) fn typed(rows: &[(Option<&str>, Option<i64>)]) -> RecordBatch {
    let names: StringArray = rows.iter().map(|(name, _)| *name).collect();
    let ids: Int64Array = rows.iter().map(|(_, id)| *id).collect();
    let schema = Schema::new(vec![
        Field::new("t", ArrowType::Utf8, true),
        Field::new("id", ArrowType::Int64, true),
    ]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(names), Arc::new(ids)]).unwrap()
}

pub(crate) fn typed_input() -> Input {
    Input::typed(&typed(&[]).schema(), 0).unwrap()
}

/// Rows `(t, payload, schema)`, all strings.
fn payloads(rows: &[[&str; 3]]) -> RecordBatch {
    let column = |at: usize| -> ArrayRef {
        Arc::new(
            rows.iter()
                .map(|row| Some(row[at]))
                .collect::<StringArray>(),
        )
    };
    let columns = [
        ("t", column(0)),
        ("payload", column(1)),
        ("schema", column(2)),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn payload_input() -> Input {
    let zone = Arc::new(FixedOffset(0));
    let reader = PayloadReader::new(PayloadKind::Json, RULES, TypeGrammar::default(), zone);
    Input::payload(&payloads(&[]).schema(), 0, 1, 2, reader).unwrap()
}

/// The values of `column` in a table's files as text, sorted.
fn values(staged: &Staged, column: &str) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for file in &staged.files.files {
        let file = std::fs::File::open(local_path(file.location())).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let column = text(batch.column_by_name(column).unwrap()).unwrap();
            let column = column.as_string::<i32>();
            out.extend(column.iter().map(|v| v.map(str::to_owned)));
        }
    }
    out.sort();
    out
}

fn some<const N: usize>(values: [&str; N]) -> Vec<Option<String>> {
    values.map(|v| Some(v.to_owned())).to_vec()
}

fn by_table(staged: Vec<Staged>) -> BTreeMap<String, Staged> {
    let count = staged.len();
    let tables: BTreeMap<_, _> = staged
        .into_iter()
        .map(|s| (s.table.table.clone(), s))
        .collect();
    assert_eq!(tables.len(), count, "a table with two sections");
    tables
}

fn long_columns(nullable: bool) -> StructType {
    StructType::new([StructField::new("id", DataType::Long, nullable)])
}

#[test]
fn each_row_goes_to_the_table_it_names() {
    // One open file makes the task hold back the second table's rows.
    for max_open in [8, 1] {
        let world = World::new();
        let task = world.task(typed_input(), false, max_open);
        let batches = [
            typed(&[(Some("a"), Some(1)), (Some("b"), Some(2))]),
            typed(&[]),
            typed(&[(Some("b"), Some(3)), (Some("a"), Some(4))]),
        ];
        let staged = by_table(world.run(task, &batches).unwrap());
        assert_eq!(staged.len(), 2);
        assert_eq!(values(&staged["a"], "id"), some(["1", "4"]));
        assert_eq!(values(&staged["b"], "id"), some(["2", "3"]));
        for table in staged.values() {
            let files = &table.files;
            assert_eq!((files.epoch, files.rows), (7, 2));
            let sizes: u64 = files.files.iter().map(StagedFile::size).sum();
            assert_eq!(table.volume.bytes, sizes);
            // Iceberg's `write.target-file-size-bytes` when the table does not set it.
            assert_eq!(table.volume.target, 512 * 1024 * 1024);
        }
    }
}

#[test]
fn two_names_of_one_table_share_their_section() {
    let world = World::new();
    let task = world.task(typed_input(), false, 8);
    let batch = typed(&[
        (Some("a"), Some(1)),
        (Some("A"), Some(2)),
        (Some("`a`"), Some(3)),
    ]);
    let staged = world.run(task, &[batch]).unwrap();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0].table.table, "a");
    assert_eq!(values(&staged[0], "id"), some(["1", "2", "3"]));
}

#[test]
fn a_table_that_changes_in_the_epoch_gets_a_section_per_schema() {
    let world = World::new();
    let task = world.task(payload_input(), false, 8);
    let batches = [
        payloads(&[["a", r#"{"id":1}"#, "id BIGINT"]]),
        payloads(&[["a", r#"{"id":2,"v":"x"}"#, "id BIGINT, v STRING"]]),
        // The first row type again: now a row of the changed table.
        payloads(&[["a", r#"{"id":3}"#, "id BIGINT"]]),
    ];
    let staged = world.run(task, &batches).unwrap();
    assert_eq!(staged.len(), 2);
    assert_eq!(staged[0].uuid, staged[1].uuid);
    assert_ne!(staged[0].files.schema_id, staged[1].files.schema_id);
    assert_eq!(values(&staged[0], "id"), some(["1"]));
    assert_eq!(values(&staged[1], "id"), some(["2", "3"]));
    assert_eq!(values(&staged[1], "v"), [None, Some("x".to_owned())]);
}

#[test]
fn refused_rows_go_to_the_dead_letter_table() {
    let world = World::new();
    world.tables.create("strict", &long_columns(false));
    let task = world.task(typed_input(), true, 8);
    let batch = typed(&[
        (Some("strict"), Some(1)),
        (None, Some(2)),
        (Some("strict"), None),
        (Some("a.b.c"), Some(4)),
        (Some("DEAD"), Some(5)),
        (Some("a"), Some(6)),
    ]);
    let staged = by_table(world.run(task, &[batch]).unwrap());
    assert_eq!(staged.len(), 3);
    assert_eq!(values(&staged["strict"], "id"), some(["1"]));
    assert_eq!(values(&staged["a"], "id"), some(["6"]));
    let dead = &staged["dead"];
    assert_eq!(dead.files.rows, 4);
    assert_eq!(values(dead, "epoch"), some(["7", "7", "7", "7"]));
    let names = ["DEAD", "a.b.c", "strict"].map(|n| Some(n.to_owned()));
    assert_eq!(values(dead, "table_name")[1..], names);
    assert_eq!(values(dead, "table_name")[0], None);
    let payloads = values(dead, "payload");
    for id in ["2", "4", "5"] {
        let row = Some(format!(r#"{{"id":{id}}}"#));
        assert!(payloads.contains(&row), "{payloads:?}");
    }
    assert!(values(dead, "reason").iter().all(Option::is_some));
}

#[test]
fn a_type_the_table_cannot_take_refuses_the_rows_of_its_group_only() {
    let world = World::new();
    world.tables.create("a", &long_columns(true));
    let task = world.task(payload_input(), true, 8);
    let batch = payloads(&[
        ["a", r#"{"id":1}"#, "id BIGINT"],
        ["a", r#"{"id":"x"}"#, "id STRING"],
        ["a", "{", "id BIGINT"],
        ["a", r#"{"id":4}"#, "no schema ("],
    ]);
    let staged = by_table(world.run(task, &[batch]).unwrap());
    assert_eq!(values(&staged["a"], "id"), some(["1"]));
    let payloads = some(["{", r#"{"id":"x"}"#, r#"{"id":4}"#]);
    assert_eq!(values(&staged["dead"], "payload"), payloads);
}

#[test]
fn without_a_dead_letter_table_a_refused_row_fails_the_query() {
    let world = World::new();
    world.tables.create("strict", &long_columns(false));
    for (name, id) in [(None, Some(1)), (Some("strict"), None)] {
        let task = world.task(typed_input(), false, 8);
        let error = world.run(task, &[typed(&[(name, id)])]).unwrap_err();
        let class = error.error_class().name();
        assert_eq!(class, "KRISHIV_STREAM_DYNAMIC_SCHEMA_CONFLICT", "{error}");
    }
}

#[test]
fn recovery_finds_the_files_of_a_crashed_epoch_by_the_record() {
    let world = World::new();
    let task = world.task(typed_input(), true, 8);
    let rows = [(Some("a"), Some(1)), (Some("b"), Some(2)), (None, Some(3))];
    let staged = world.run(task, &[typed(&rows)]).unwrap();
    let files = staged.iter().flat_map(|s| &s.files.files);
    let files: Vec<_> = files.map(StagedFile::location).collect();
    assert_eq!(files.len(), 3);

    let found = world.sink.run(world.sink.records.touched_before(4));
    let records = found.unwrap().records;
    // The tables of the batch, then the dead-letter table.
    assert_eq!(records.len(), 2);
    let folders: Vec<_> = records.values().flat_map(|t| &t.folders).collect();
    assert_eq!(folders.len(), 3);
    let bounds = |committed_through| Bounds {
        generation: 4,
        committed_through,
        floor: None,
    };
    let orphans = |bounds| {
        let prefixes = folders.iter().map(|f| f.prefix.as_str());
        let mut found: Vec<_> = prefixes
            .flat_map(|p| {
                let files = files.iter().copied();
                orphans(bounds, p, files, &HashSet::new(), &BTreeSet::from([WRITER])).own
            })
            .collect();
        found.sort_unstable();
        found
    };
    let mut all = files.clone();
    all.sort_unstable();
    assert_eq!(orphans(bounds(Some(6))), all);
    assert!(orphans(bounds(Some(7))).is_empty());
}

#[test]
fn a_dropped_task_deletes_its_files() {
    let world = World::new();
    let mut task = world.task(typed_input(), false, 1);
    // Files of a few rows are created when they are closed, so `a` is made to roll.
    world.tables.create("a", &long_columns(true));
    {
        let mut tables = world.tables.tables.lock().unwrap();
        let table = tables.remove("a").unwrap();
        let small = [("write.target-file-size-bytes".to_owned(), "1".to_owned())];
        let table = table
            .into_builder(None)
            .set_properties(small.into())
            .unwrap();
        tables.insert("a".to_owned(), table.build().unwrap().metadata);
    }
    let rows: Vec<_> = (0..5_000).map(|i| (Some("a"), Some(i))).collect();
    world.env.rt.block_on(task.write(&typed(&rows))).unwrap();
    assert!(!world.files().is_empty());
    drop(task);
    for _ in 0..1_000 {
        if world.files().is_empty() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("still there: {:?}", world.files());
}
