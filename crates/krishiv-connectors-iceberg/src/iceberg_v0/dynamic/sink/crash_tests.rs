// SPDX-License-Identifier: Apache-2.0
//! The kill points of the design's recovery chapter, over 20 tables at once. The process ends at
//! the point, another one starts on the same checkpoint folder, and every row has to be in its
//! table once. The tables are in a catalog in memory, with real data files on disk.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType as ArrowType;
use futures::future::{Either, join, join3, select};
use iceberg::spec::Manifest;
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_kernels::cast::FixedOffset;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_types::batch::Batch;
use krishiv_types::stream::EpochId;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio::sync::Semaphore;

use super::super::super::append_tests::MAX;
use super::super::super::commit::CommitTable;
use super::super::super::provider_tests::{Env, env, ixn_schema};
use super::super::super::scan::read_manifest_files;
use super::super::super::storage::{Registered, StorageRegistration};
use super::super::committer::tests::{key, sink_id};
use super::super::table::tests::{Answer, Catalog, ClosedBelow};
use super::tests::{Spill, TASK, epoch, options, schema};
use super::*;
use crate::{IcebergMetadata, IcebergTable};

const TABLES: usize = 20;
/// Each writes one row to each table in each epoch.
const TASKS: u32 = 2;

struct LakeTable {
    catalog: Arc<Catalog>,
    location: String,
}

/// The tables of `db` by name. It does not hold the runtime, which a task must not drop.
struct Names {
    reg: Arc<StorageRegistration>,
    tables: BTreeMap<String, LakeTable>,
}

impl fmt::Debug for Names {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Names")
    }
}

#[async_trait]
impl SinkTables for Names {
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable> {
        assert_eq!(namespace, ["db"]);
        let Some(table) = self.tables.get(name) else {
            return Ok(NamedTable::Missing);
        };
        let metadata = serde_json::to_value(table.catalog.now()).unwrap();
        let opened = IcebergTable::from_metadata(
            &self.reg,
            &IcebergMetadata::from_json(metadata)?,
            &table.location,
            namespace,
            name,
            &Config::new(),
        )?;
        let opened = opened.with_committer(Arc::clone(&table.catalog) as Arc<dyn CommitTable>);
        Ok(NamedTable::Table(Box::new(opened)))
    }

    async fn create_table(&self, _: &[String], _: &str, _: &Value) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }

    async fn create_namespace(&self, _: &[String]) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }
}

/// What outlives a process: the catalog, the files and the checkpoint folder.
struct Lake {
    names: Arc<Names>,
    closed: Arc<ClosedBelow>,
    storage: Registered,
    spill: Spill,
    env: Env,
}

/// One run of the query.
struct Process<'a> {
    lake: &'a Lake,
    generation: u32,
    sink: DynamicSink,
}

fn writer(generation: u32) -> WriterId {
    WriterId([u8::try_from(generation).unwrap(); 16])
}

/// The rows of `number` that `task` writes: one for each of `tables` tables.
fn rows(number: u64, task: u32, tables: usize) -> Batch {
    let names = (0..tables).map(|at| Some(format!("t{at:02}")));
    let id = i64::try_from(number).unwrap() * 10 + i64::from(task);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(names.collect::<StringArray>()),
        Arc::new(Int64Array::from(vec![id; tables])),
        Arc::new(Int32Array::from(vec![7; tables])),
        Arc::new(StringArray::from(vec!["n"; tables])),
    ];
    Batch::new(RecordBatch::try_new(schema(ArrowType::Utf8), columns).unwrap())
}

impl Lake {
    fn new() -> Self {
        Self::with(TABLES)
    }

    fn with(tables: usize) -> Self {
        let env = env();
        let table = |at| {
            let name = format!("t{at:02}");
            let made = env.create(&name, ixn_schema(), None);
            let catalog = Catalog::new(&format!("db.{name}"), made.metadata().clone());
            let table = LakeTable {
                catalog: Arc::new(catalog),
                location: made.metadata_location().unwrap().to_owned(),
            };
            (name, table)
        };
        Self {
            names: Arc::new(Names {
                reg: Arc::clone(&env.reg),
                tables: (0..tables).map(table).collect(),
            }),
            closed: Arc::new(ClosedBelow(AtomicU64::new(0))),
            storage: env.reg.registered().unwrap(),
            spill: Spill::new(),
            env,
        }
    }

    fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.env.rt.block_on(work)
    }

    fn catalogs(&self) -> impl Iterator<Item = (usize, &Catalog)> {
        let tables = self.names.tables.values();
        tables.map(|table| table.catalog.as_ref()).enumerate()
    }

    /// Scripts the answers of each table, by its number.
    fn script<const N: usize>(&self, answers: impl Fn(usize) -> [Answer; N]) {
        for (at, catalog) in self.catalogs() {
            catalog.script(answers(at));
        }
    }

    /// Every table, by its number, got as many requests as `wanted` says since the last start.
    async fn requested(&self, wanted: impl Fn(usize) -> usize) {
        let waiting = async {
            for (at, catalog) in self.catalogs() {
                while catalog.requests.load(Ordering::SeqCst) < wanted(at) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(20), waiting).await;
        waited.expect("a table got no request");
    }

    fn start(&self, generation: u32) -> Process<'_> {
        self.start_with(generation, &[])
    }

    fn start_with(&self, generation: u32, more: &[(&str, &str)]) -> Process<'_> {
        for (_, catalog) in self.catalogs() {
            catalog.requests.store(0, Ordering::SeqCst);
        }
        let folder = self.env.at("cp/sinks/s");
        let sink = DynamicSink::new(Start {
            query: QueryId(5),
            id: sink_id(),
            options: options(more),
            schema: schema(ArrowType::Utf8),
            tables: Arc::clone(&self.names) as Arc<dyn SinkTables>,
            io: self.storage.io.clone(),
            folder: self.storage.paths.locate(&folder).unwrap(),
            case_sensitive: false,
            dialect: ReadDialect::Current,
            wap: WriteBranchRequest::default(),
            grammar: TypeGrammar::default(),
            zone: Arc::new(FixedOffset(0)),
            spill: Some(self.spill.manager.scope().unwrap()),
            token: None,
            scope: None,
        });
        let sink = sink.unwrap();
        let closed = Arc::clone(&self.closed) as Arc<dyn ClosedGroups>;
        self.run(sink.open_run(generation, closed, generation > 1))
            .unwrap();
        Process {
            lake: self,
            generation,
            sink,
        }
    }

    fn local(&self, url: &str) -> PathBuf {
        let root = self.env.at("");
        self.env.dir.path().join(url.strip_prefix(&root).unwrap())
    }

    /// The data files that the newest snapshot of `catalog` reads.
    fn live(&self, catalog: &Catalog) -> Vec<PathBuf> {
        self.live_on(catalog, "main")
    }

    fn live_on(&self, catalog: &Catalog, branch: &str) -> Vec<PathBuf> {
        let io = self.env.reg.file_io();
        let metadata = catalog.now();
        let Some(snapshot) = metadata.snapshot_for_ref(branch) else {
            return Vec::new();
        };
        self.run(async {
            let list = read_manifest_files(&io, snapshot.manifest_list(), 2, MAX).await;
            let mut files = Vec::new();
            for manifest in list.unwrap() {
                let input = io.new_input(&manifest.manifest_path).unwrap();
                let bytes = input.read().await.unwrap();
                let (entries, _) = Manifest::parse_avro(&bytes).unwrap().into_parts();
                let live = entries.iter().filter(|entry| entry.is_alive());
                files.extend(live.map(|entry| self.local(entry.file_path())));
            }
            files
        })
    }

    /// Every table has the rows of `epochs`, each once.
    fn check(&self, epochs: &[i64]) {
        self.check_on("main", epochs);
    }

    fn check_on(&self, branch: &str, epochs: &[i64]) {
        let tasks = 0..i64::from(TASKS);
        let wanted = epochs
            .iter()
            .flat_map(|e| tasks.clone().map(move |t| e * 10 + t));
        let wanted: Vec<i64> = wanted.collect();
        for (at, catalog) in self.catalogs() {
            assert_eq!(
                catalog.unused(),
                0,
                "table {at} did not get to its kill point"
            );
            let files = self.live_on(catalog, branch);
            let mut ids: Vec<i64> = files.iter().flat_map(|file| ids(file)).collect();
            ids.sort_unstable();
            assert_eq!(ids, wanted, "table {at}");
        }
    }

    /// No data file is left that no table reads.
    fn check_no_orphans(&self) {
        let live = self.catalogs().flat_map(|(_, catalog)| self.live(catalog));
        let live: BTreeSet<PathBuf> = live.collect();
        let mut found = BTreeSet::new();
        let mut folders = vec![self.env.dir.path().to_path_buf()];
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    found.insert(path);
                }
            }
        }
        assert_eq!(found, live);
    }
}

fn ids(file: &Path) -> Vec<i64> {
    let file = std::fs::File::open(file).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let batches = reader.build().unwrap().map(std::result::Result::unwrap);
    let ids = batches.flat_map(|batch| {
        let ids = batch.column_by_name("id").unwrap();
        ids.as_primitive::<Int64Type>().values().to_vec()
    });
    ids.collect()
}

impl Process<'_> {
    /// The tasks write the rows of `number` and stage them.
    fn prepare(&self, number: u64) -> Vec<PreparedTxn> {
        // A task's writer is polled on the compute runtime, not on the one for I/O.
        let compute = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let tables = self.lake.names.tables.len();
        let staged = (0..TASKS).map(|task| {
            let mut ctx = TASK.clone();
            ctx.task.partition = task;
            ctx.generation = self.generation;
            ctx.writer = writer(self.generation);
            let mut writer = self.sink.task_writer(&ctx).unwrap();
            writer.start_epoch(epoch(number)).unwrap();
            compute.block_on(async {
                writer.write(&rows(number, task, tables)).await.unwrap();
                writer.prepare(EpochId(number)).await.unwrap()
            })
        });
        staged.collect()
    }

    fn commit(&self, group: u64, recovered: bool, txns: &[PreparedTxn]) -> Result<()> {
        let committed = self.sink.commit(key(group, recovered), txns.to_vec());
        let outcome = self.lake.run(committed)?;
        assert_eq!(outcome, StreamCommitOutcome::Committed);
        Ok(())
    }

    /// Writes and commits epoch `number` as a group of its own.
    fn epoch(&self, number: u64) {
        let txns = self.prepare(number);
        self.commit(number, false, &txns).unwrap();
    }

    /// The marker of `group` is written. The manifests from epoch 1 are kept.
    fn close(&self, group: u64) {
        self.lake.closed.0.store(group + 1, Ordering::SeqCst);
        let key = key(group, false);
        let closed = self.sink.coordinator().closed(&key, EpochId(1));
        self.lake.run(closed).unwrap();
    }

    /// The process ends in the commit of group 1, when each table for which `asked` is true got a
    /// request.
    fn killed_in_commit(
        self,
        recovered: bool,
        txns: &[PreparedTxn],
        asked: impl Fn(usize) -> bool,
    ) {
        self.lake.run(async {
            let commit = self.sink.commit(key(1, recovered), txns.to_vec());
            let point = self.lake.requested(|at| usize::from(asked(at)));
            let ended = select(commit, Box::pin(point)).await;
            assert!(matches!(ended, Either::Right(_)), "the commit ended first");
        });
    }

    fn recover(&self, keep: &[PreparedTxn]) {
        let writers: BTreeSet<WriterId> = (1..=self.generation).map(writer).collect();
        let cleanup = StagedCleanup {
            generation: self.generation,
            writer: writer(self.generation),
            committed_through: None,
            closed_through: None,
            floor: None,
            keep,
            writers: &writers,
        };
        let id = sink_id();
        let left = self.sink.recover(QueryId(5), &id, cleanup);
        assert_eq!(self.lake.run(left).unwrap(), LeftStaged::default());
    }
}

/// The next process finds `txns` in the manifest of epoch 1, and the query goes on.
fn recovers(lake: &Lake, txns: &[PreparedTxn]) {
    recovers_at(lake, 1, txns);
}

fn recovers_at(lake: &Lake, epoch: u32, txns: &[PreparedTxn]) {
    let (first, second) = (i64::from(epoch), i64::from(epoch) + 1);
    let next = lake.start(2);
    next.commit(u64::from(epoch), true, txns).unwrap();
    lake.check(&[first]);
    next.recover(txns);
    next.close(u64::from(epoch));
    next.epoch(u64::from(epoch) + 1);
    lake.check(&[first, second]);
    lake.check_no_orphans();
}

/// The epochs of a query can start at 0.
#[test]
fn the_first_epoch_can_have_the_number_zero() {
    let lake = Lake::new();
    let txns = lake.start(1).prepare(0);
    recovers_at(&lake, 0, &txns);

    // It was committed, and its marker is not there yet.
    let lake = Lake::new();
    let first = lake.start(1);
    let txns = first.prepare(0);
    first.commit(0, false, &txns).unwrap();
    drop(first);
    recovers_at(&lake, 0, &txns);
}

/// Each table has its own folder below a `write.data.path` that they share, so the cleanup of one
/// leaves the files of the others.
#[test]
fn tables_with_one_data_path_keep_each_other_s_files() {
    for in_manifest in [true, false] {
        let lake = Lake::new();
        for (_, catalog) in lake.catalogs() {
            catalog.set("write.data.path", &lake.env.at("shared"));
        }
        let txns = lake.start(1).prepare(1);
        if in_manifest {
            recovers(&lake, &txns);
            continue;
        }
        let next = lake.start(2);
        next.epoch(1);
        next.recover(&[]);
        lake.check(&[1]);
        lake.check_no_orphans();
    }
}

/// The files wait for the branch that they were written for, also when the next run writes
/// another one.
#[test]
fn a_deferred_group_goes_to_the_branch_it_was_written_for() {
    let lake = Lake::new();
    let first = lake.start(1);
    first.epoch(1);
    first.close(1);
    drop(first);
    let down = |down| {
        for (_, catalog) in lake.catalogs() {
            catalog.down.store(down, Ordering::SeqCst);
        }
    };
    for (_, catalog) in lake.catalogs() {
        catalog.branch("audit");
    }
    let second = lake.start_with(2, &[("branch", "audit")]);
    let txns = second.prepare(2);
    down(true);
    second.commit(2, false, &txns).unwrap();
    second.close(2);
    drop(second);
    down(false);

    let third = lake.start(3);
    third.epoch(3);
    let left = third.sink.coordinator().settle(Settle::Finish);
    assert_eq!(lake.run(left).unwrap(), Vec::<String>::new());
    lake.check_on("audit", &[1, 2]);
    lake.check(&[1, 3]);
}

/// A commit and its loads are calls to the catalog as well as the opening of a table.
#[test]
fn a_table_s_own_calls_wait_for_the_catalog_s_gate() {
    let lake = Lake::with(1);
    let gate = Arc::new(CatalogGate::new(1));
    let gated = Gated {
        tables: Arc::clone(&lake.names) as Arc<dyn SinkTables>,
        gate: Arc::clone(&gate),
    };
    lake.run(async {
        let opened = gated.open(&["db".to_owned()], "t00").await.unwrap();
        let NamedTable::Table(table) = opened else {
            panic!("no table");
        };
        let table = table.committer.unwrap();
        let wait = Duration::from_millis(50);
        let call = gate.enter().await;
        assert!(tokio::time::timeout(wait, table.load(false)).await.is_err());
        let located = table.load_located(false);
        assert!(tokio::time::timeout(wait, located).await.is_err());
        let commit = table.commit(Vec::new(), Vec::new());
        assert!(tokio::time::timeout(wait, commit).await.is_err());
        drop(call);
        table.load(false).await.unwrap();
        let commit = table.commit(Vec::new(), Vec::new()).await;
        assert!(matches!(commit, CommitOutcome::Committed(_)));
    });
    let (_, catalog) = lake.catalogs().next().unwrap();
    assert_eq!(catalog.requests.load(Ordering::SeqCst), 1);
}

/// The branch of a load by `dialect`, with what the table and the session say.
fn branch_of(
    lake: &Lake,
    dialect: ReadDialect,
    option: Option<&str>,
    wap: Option<&str>,
) -> Result<String> {
    let rules = LoadRules {
        required: None,
        dialect,
        branch: WriteBranchRequest {
            option: option.map(str::to_owned),
            wap_branch: wap.map(str::to_owned),
            ..WriteBranchRequest::default()
        },
    };
    let tables = Arc::clone(&lake.names) as Arc<dyn SinkTables>;
    let catalog = SinkCatalog::new(tables, None, rules);
    let found = lake.run(Loader::load(&catalog, &t00()))?;
    Ok(found.unwrap().table.branch)
}

fn t00() -> Target {
    Target {
        namespace: vec!["db".to_owned()],
        table: "t00".to_owned(),
    }
}

#[test]
fn a_table_with_write_audit_publish_gets_the_session_s_branch() {
    let lake = Lake::with(1);
    let (_, catalog) = lake.catalogs().next().unwrap();
    let (current, legacy) = (ReadDialect::Current, ReadDialect::Legacy);
    for dialect in [current, legacy] {
        let branch = |option, wap| branch_of(&lake, dialect, option, wap).unwrap();
        assert_eq!(branch(None, None), "main");
        assert_eq!(branch(None, Some("audit")), "main");
        assert_eq!(branch(Some("b"), Some("audit")), "b");
    }
    catalog.set("write.wap.enabled", "true");
    for dialect in [current, legacy] {
        let branch = |option, wap| branch_of(&lake, dialect, option, wap).unwrap();
        assert_eq!(branch(None, None), "main");
        assert_eq!(branch(None, Some("audit")), "audit");
    }
    let both = (Some("b"), Some("audit"));
    assert_eq!(branch_of(&lake, current, both.0, both.1).unwrap(), "b");
    let error = branch_of(&lake, legacy, both.0, both.1).unwrap_err();
    assert!(error.to_string().contains("WAP branch"), "{error}");
}

#[test]
fn a_table_without_the_required_property_is_refused() {
    let lake = Lake::with(1);
    let (_, catalog) = lake.catalogs().next().unwrap();
    let rules = LoadRules {
        required: Some(("owner".to_owned(), "stream".to_owned())),
        dialect: ReadDialect::Current,
        branch: WriteBranchRequest::default(),
    };
    let tables = Arc::clone(&lake.names) as Arc<dyn SinkTables>;
    let sink = SinkCatalog::new(tables, None, rules);
    let refused = || {
        let found = lake.run(Loader::load(&sink, &t00())).unwrap().unwrap();
        found.refused.map(|error| error.to_string())
    };
    let missing = refused().unwrap();
    assert!(missing.contains("does not have the property"), "{missing}");
    catalog.set("owner", "other");
    assert!(refused().is_some());
    catalog.set("owner", "stream");
    assert_eq!(refused(), None);
}

#[test]
fn killed_before_the_manifest_the_epoch_is_written_again_and_its_files_go() {
    let lake = Lake::new();
    drop(lake.start(1).prepare(1));
    let next = lake.start(2);
    next.epoch(1);
    next.recover(&[]);
    lake.check(&[1]);
    lake.check_no_orphans();
}

#[test]
fn killed_after_the_manifest_every_table_gets_the_group() {
    let lake = Lake::new();
    let txns = lake.start(1).prepare(1);
    recovers(&lake, &txns);
}

#[test]
fn killed_after_the_intents_every_table_gets_the_group() {
    let lake = Lake::new();
    let first = lake.start(1);
    let txns = first.prepare(1);
    lake.script(|_| [Answer::Killed { applied: false }]);
    first.killed_in_commit(false, &txns, |_| true);
    lake.check(&[]);
    recovers(&lake, &txns);
}

#[test]
fn killed_when_some_tables_have_the_group_the_others_get_it() {
    let lake = Lake::new();
    let first = lake.start(1);
    let txns = first.prepare(1);
    for (at, catalog) in lake.catalogs() {
        match at % 4 {
            // Committed and answered.
            0 => {}
            1 => catalog.script([Answer::Killed { applied: false }]),
            2 => catalog.script([Answer::Killed { applied: true }]),
            // The sink asks again, and is killed then.
            _ => catalog.script([Answer::Conflict, Answer::Killed { applied: false }]),
        }
    }
    first.killed_in_commit(false, &txns, |_| true);
    recovers(&lake, &txns);
}

#[test]
fn a_compaction_on_top_and_a_second_crash_write_no_row_twice() {
    let lake = Lake::new();
    let first = lake.start(1);
    let txns = first.prepare(1);
    lake.script(|at| {
        [Answer::Killed {
            applied: at % 2 == 0,
        }]
    });
    first.killed_in_commit(false, &txns, |_| true);
    let compact = |landed: &dyn Fn(usize) -> bool| {
        let tables = lake.catalogs().filter(|(at, _)| landed(*at));
        tables.for_each(|(_, catalog)| catalog.compact());
    };
    compact(&|at| at % 2 == 0);

    let second = lake.start(2);
    for (at, catalog) in lake.catalogs().filter(|(at, _)| at % 2 == 1) {
        catalog.script([Answer::Killed {
            applied: at % 4 == 1,
        }]);
    }
    second.killed_in_commit(true, &txns, |at| at % 2 == 1);
    compact(&|at| at % 4 != 3);

    let third = lake.start(3);
    third.commit(1, true, &txns).unwrap();
    lake.check(&[1]);
    third.epoch(2);
    lake.check(&[1, 2]);
}

/// The query goes back behind two committed groups. `kept`: their transactions are still in a
/// manifest and are committed again, as one group; otherwise both epochs are written again.
fn falls_back(kept: bool) {
    let lake = Lake::new();
    let first = lake.start(1);
    let mut txns = Vec::new();
    for number in [1, 2] {
        let staged = first.prepare(number);
        first.commit(number, false, &staged).unwrap();
        first.close(number);
        txns.extend(staged);
        for (_, catalog) in lake.catalogs().filter(|(at, _)| at % 2 == 0) {
            catalog.compact();
        }
    }
    drop(first);

    let second = lake.start(2);
    if kept {
        second.commit(2, true, &txns).unwrap();
    } else {
        second.epoch(1);
        second.epoch(2);
    }
    lake.check(&[1, 2]);
    second.epoch(3);
    lake.check(&[1, 2, 3]);
}

#[test]
fn a_fall_back_behind_two_groups_drops_what_their_manifest_holds() {
    falls_back(true);
}

#[test]
fn a_fall_back_behind_two_groups_drops_their_epochs_when_they_run_again() {
    falls_back(false);
}

#[test]
fn a_deferred_group_goes_in_once_with_and_without_its_marker() {
    for marker in [false, true] {
        let lake = Lake::new();
        let first = lake.start(1);
        let txns = first.prepare(1);
        let down = |down| {
            for (_, catalog) in lake.catalogs().filter(|(at, _)| at % 2 == 1) {
                catalog.down.store(down, Ordering::SeqCst);
            }
        };
        down(true);
        first.commit(1, false, &txns).unwrap();
        let waiting = |process: &Process<'_>| {
            let metrics = process.sink.coordinator().metrics();
            metrics["deferredTables"].clone()
        };
        assert_eq!(waiting(&first), "10");
        if marker {
            first.close(1);
        }
        drop(first);
        down(false);

        let second = lake.start(2);
        assert_eq!(waiting(&second), "10");
        if !marker {
            second.commit(1, true, &txns).unwrap();
            lake.check(&[1]);
        }
        second.epoch(2);
        assert_eq!(waiting(&second), "0");
        lake.check(&[1, 2]);
    }
}

/// Both coordinators send their request for group 1 to every table. `old_first`: the one of the
/// older process arrives first.
fn two_coordinators(old_first: bool) {
    let lake = Lake::new();
    let old = lake.start(1);
    let txns = old.prepare(1);
    let new = lake.start(2);
    let gates = [(); 2].map(|()| Arc::new(Semaphore::new(0)));
    lake.script(|_| [0, 1].map(|at| Answer::Held(Arc::clone(&gates[at]))));
    let (older, newer) = lake.run(async {
        let older = old.sink.commit(key(1, false), txns.clone());
        let newer = async {
            lake.requested(|_| 1).await;
            new.sink.commit(key(1, true), txns.clone()).await
        };
        let order = async {
            lake.requested(|_| 2).await;
            let (first, second) = if old_first { (0, 1) } else { (1, 0) };
            gates[first].add_permits(TABLES);
            // Until each table has its snapshot.
            while lake.catalogs().any(|(_, c)| c.history().is_empty()) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            gates[second].add_permits(TABLES);
        };
        let (older, newer, ()) = join3(older, newer, order).await;
        (older, newer)
    });
    if old_first {
        older.unwrap();
    } else {
        let class = older.unwrap_err().error_class();
        assert_eq!(class, ErrorClass::KrishivSinkWriterFencedReplaced);
    }
    newer.unwrap();
    lake.check(&[1]);
    new.epoch(2);
    lake.check(&[1, 2]);
}

#[test]
fn an_old_coordinator_that_lands_first_has_written_the_group() {
    two_coordinators(true);
}

#[test]
fn an_old_coordinator_that_lands_last_writes_nothing() {
    two_coordinators(false);
}

#[test]
fn a_request_that_lands_after_its_timeout_counts_once() {
    // After the second request.
    let lake = Lake::new();
    let process = lake.start(1);
    lake.script(|_| [Answer::Late]);
    process.epoch(1);
    let landed: usize = lake.catalogs().map(|(_, c)| c.deliver()).sum();
    assert_eq!(landed, 0);
    lake.check(&[1]);

    // Before it.
    let lake = Lake::new();
    let process = lake.start(1);
    let txns = process.prepare(1);
    let gate = Arc::new(Semaphore::new(0));
    lake.script(|_| [Answer::Late, Answer::Held(Arc::clone(&gate))]);
    let commit = process.sink.commit(key(1, false), txns);
    let late = async {
        lake.requested(|_| 2).await;
        let landed: usize = lake.catalogs().map(|(_, c)| c.deliver()).sum();
        gate.add_permits(TABLES);
        landed
    };
    let (committed, landed) = lake.run(join(commit, late));
    committed.unwrap();
    assert_eq!(landed, TABLES);
    lake.check(&[1]);
}

#[test]
fn a_group_whose_marks_are_gone_is_refused_and_not_written_again() {
    // With all of the sink's records, without the intents, and without their floor.
    let removals = [None, Some("intents"), Some("intents/floor")];
    for (number, removed) in [0, 1].into_iter().flat_map(|n| removals.map(|r| (n, r))) {
        let lake = Lake::new();
        let first = lake.start(1);
        let txns = first.prepare(number);
        first.commit(number, false, &txns).unwrap();
        drop(first);
        for (_, catalog) in lake.catalogs() {
            catalog.compact();
            catalog.expire();
        }
        if let Some(removed) = removed {
            let folder = lake.env.dir.path().join("cp/sinks/s").join(removed);
            std::fs::remove_dir_all(folder).unwrap();
        }
        let second = lake.start(2);
        let error = second.commit(number, true, &txns).unwrap_err();
        let class = ErrorClass::KrishivStreamCommitMarkLost;
        assert_eq!(error.error_class(), class, "{number} {removed:?}: {error}");
        lake.check(&[i64::try_from(number).unwrap()]);
    }
}

/// Five groups, each killed up to three times after a random time. Meanwhile tables conflict, do
/// not answer, cannot be reached, are compacted, and get late requests. The last step of a killed process
/// may still run when the next one starts.
fn random_kills(seed: u64, tables: usize) {
    // xorshift64*
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut random = |below: u64| {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % below
    };
    let lake = Lake::with(tables);
    // Up to 60 ms for 20 tables: some kills come after the commit.
    let longest = 3 * u64::try_from(tables).unwrap();
    let mut generation = 1;
    let mut process = lake.start(generation);
    for group in 1..=5 {
        let txns = process.prepare(group);
        let kills = random(4);
        for kill in 0..kills {
            for (_, catalog) in lake.catalogs() {
                catalog.down.store(random(8) == 0, Ordering::SeqCst);
                match random(8) {
                    0 => catalog.script([Answer::Killed { applied: false }]),
                    1 => catalog.script([Answer::Killed { applied: true }]),
                    2 => catalog.script([Answer::Conflict, Answer::Killed { applied: true }]),
                    3 => catalog.script([Answer::Late, Answer::Killed { applied: false }]),
                    4 => catalog.script([Answer::Late]),
                    5 => catalog.script([Answer::Dropped]),
                    _ => {}
                }
            }
            let after = Duration::from_millis(random(longest));
            lake.run(async {
                let commit = process.sink.commit(key(group, kill > 0), txns.clone());
                let ended = select(commit, Box::pin(tokio::time::sleep(after))).await;
                if let Either::Left((outcome, _)) = ended {
                    outcome.unwrap_or_else(|e| panic!("seed {seed}, group {group}: {e}"));
                }
            });
            drop(process);
            for (_, catalog) in lake.catalogs() {
                catalog.unscripted();
                if random(2) == 0 {
                    catalog.deliver();
                }
                if random(4) == 0 && !catalog.history().is_empty() {
                    catalog.compact();
                }
            }
            generation += 1;
            process = lake.start(generation);
        }
        for (_, catalog) in lake.catalogs() {
            catalog.down.store(random(8) == 0, Ordering::SeqCst);
        }
        let committed = process.commit(group, kills > 0, &txns);
        committed.unwrap_or_else(|e| panic!("seed {seed}, group {group}: {e}"));
        process.close(group);
        for (_, catalog) in lake.catalogs().filter(|_| random(4) == 0) {
            catalog.deliver();
        }
    }
    for (_, catalog) in lake.catalogs() {
        catalog.down.store(false, Ordering::SeqCst);
    }
    process.epoch(6);
    let late: usize = lake.catalogs().map(|(_, c)| c.deliver()).sum();
    assert_eq!(late, 0, "seed {seed}");
    lake.check(&[1, 2, 3, 4, 5, 6]);
}

#[test]
fn kills_at_random_times_lose_and_repeat_no_row() {
    for seed in 1..=10 {
        random_kills(seed, TABLES);
    }
}

/// The load of the design's part 2. Run in a release build, one at a time:
/// `cargo nextest run --release -p krishiv-connectors-iceberg -j 1 --run-ignored only -E 'test(load_)'`
#[test]
#[ignore = "load test: a release build and a quiet machine"]
fn load_a_burst_of_700_tables_is_committed_within_30_seconds() {
    let lake = Lake::with(700);
    let process = lake.start(1);
    let txns = process.prepare(1);
    let started = Instant::now();
    process.commit(1, false, &txns).unwrap();
    let took = started.elapsed();
    lake.check(&[1]);
    assert!(took < Duration::from_secs(30), "{took:?}");
}

/// A recovered group that every second table has already. The trigger of the design is two minutes:
/// a recovery that takes longer never catches up.
#[test]
#[ignore = "load test: a release build and a quiet machine"]
fn load_2500_recovered_tables_are_decided_within_a_trigger() {
    let lake = Lake::with(2_500);
    let first = lake.start(1);
    let txns = first.prepare(1);
    for (_, catalog) in lake.catalogs().filter(|(at, _)| at % 2 == 1) {
        catalog.down.store(true, Ordering::SeqCst);
    }
    first.commit(1, false, &txns).unwrap();
    drop(first);
    for (_, catalog) in lake.catalogs() {
        catalog.down.store(false, Ordering::SeqCst);
    }
    let next = lake.start(2);
    let started = Instant::now();
    next.commit(1, true, &txns).unwrap();
    let took = started.elapsed();
    lake.check(&[1]);
    assert!(took < Duration::from_mins(2), "{took:?}");
}

/// `KRISHIV_SOAK_SECS` sets how long; an hour when it is not set.
#[test]
#[ignore = "load test: runs for an hour"]
fn load_kills_at_random_times_over_2500_tables() {
    let seconds = std::env::var("KRISHIV_SOAK_SECS").map_or(3_600, |s| s.parse().unwrap());
    let end = Instant::now() + Duration::from_secs(seconds);
    let mut seed = 1_000;
    while Instant::now() < end {
        random_kills(seed, 2_500);
        seed += 1;
    }
}
