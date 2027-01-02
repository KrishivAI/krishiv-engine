// SPDX-License-Identifier: Apache-2.0
//! Scans dealt by [`ScanDealer`] over several tasks: every row is read exactly
//! once, and the rows come in the order one task gives them, for relations of
//! many batches and for folders of files of different sizes.

#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array as _, Int32Array, ListArray, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysicalPlan, ScanDeal, ScanSplits, TaskSpec, WorkerContext, exchange_schemas, instantiate_task,
};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTable, PhysicalPlanner as _, PlanningContext,
    ProviderStatistics, TableProvider, TableProviderResolver,
};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, Scheduler, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::csv::CsvFormat;
use krishiv_io::{FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, RelationStore, TreePool};
use krishiv_plan::analyzer::testing::{OneCatalog, block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, BoxFuture, Catalog, DefaultAnalyzer, MemoryCatalog, NameForm, ResolutionConf,
    TableColumn, TableIdent, TableMeta,
};
use krishiv_plan::{
    Canonical, Plan, ReadSource, Scan, SourceId, TableRead, TableVersionSpec, TimeTravel,
};
use krishiv_scheduler::{ScanDealer, StageRunner, StageSplits as _, fragment, streaming_scans};
use krishiv_types::batch::Batch;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

/// The tables, by name and `VERSION AS OF`: `t` is a relation of many batches
/// (version 1 holds other rows), `f` a folder of files of different sizes and
/// `whole` a memory table without a relation, which nothing can deal.
#[derive(Debug)]
struct Tables(BTreeMap<(String, Option<String>), Entry>);

#[derive(Debug, Clone)]
struct Entry {
    provider: Arc<dyn TableProvider>,
    /// The deal of a relation; files give their own.
    relation: Option<ScanDeal>,
}

impl Tables {
    fn entry(&self, scan: &Scan) -> &Entry {
        let ReadSource::Table {
            name, time_travel, ..
        } = &scan.source
        else {
            panic!("not a table: {:?}", scan.source);
        };
        let version = time_travel.as_ref().map(|t| match t {
            TimeTravel::Resolved(Canonical::Snapshot(v)) => v.to_string(),
            other => panic!("not a version: {other:?}"),
        });
        &self.0[&(name.last().unwrap().clone(), version)]
    }

    /// How `scan` is dealt, as a driver decides it.
    fn deal(&self, scan: &Scan) -> Option<ScanDeal> {
        let entry = self.entry(scan);
        entry
            .relation
            .clone()
            .or_else(|| entry.provider.scan().unwrap().deal())
    }
}

impl TableProviderResolver for Tables {
    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>, KrishivError> {
        Ok(Arc::clone(&self.entry(scan).provider))
    }
}

struct Fixture {
    rt: tokio::runtime::Runtime,
    executor: Arc<TokioExecutor>,
    tables: Arc<Tables>,
    worker: WorkerContext,
    pool: Arc<dyn MemoryPool>,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", ArrowType::Int32, true)]))
}

/// `ids` in batches of 1, 2, 3, 1, 2, 3, ... rows.
fn batches(ids: &[i32]) -> Vec<Batch> {
    let mut rest = ids;
    let mut out = Vec::new();
    while !rest.is_empty() {
        let (head, tail) = rest.split_at((out.len() % 3 + 1).min(rest.len()));
        rest = tail;
        let column = Arc::new(Int32Array::from(head.to_vec()));
        out.push(Batch::new(
            RecordBatch::try_new(schema(), vec![column]).unwrap(),
        ));
    }
    out
}

fn fixture() -> Fixture {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let relations = RelationStore::new();
    let leased = |ids: &[i32]| {
        let batches = batches(ids);
        let lease = relations.insert(&schema(), &batches).unwrap();
        Entry {
            relation: Some(ScanDeal::Batches {
                relation: lease.reference(),
                batches: lease.batches(),
            }),
            provider: Arc::new(MemoryTable::new(schema(), batches).with_relation(lease)),
        }
    };
    // Descending ids: an order that no sort or ascending merge gives by luck.
    let now: Vec<i32> = (0..50).rev().collect();
    let before: Vec<i32> = (100..120).rev().collect();
    let whole: Vec<i32> = (200..230).rev().collect();
    let files = Entry {
        provider: Arc::new(folder(&rt)),
        relation: None,
    };
    let undealt = Entry {
        provider: Arc::new(MemoryTable::new(schema(), batches(&whole))),
        relation: None,
    };
    let tables = Arc::new(Tables(BTreeMap::from([
        (("t".to_owned(), None), leased(&now)),
        (("t".to_owned(), Some("1".to_owned())), leased(&before)),
        (("f".to_owned(), None), files),
        (("whole".to_owned(), None), undealt),
    ])));
    Fixture {
        rt,
        executor: TokioExecutor::new(&ExecutorConfig::default()).unwrap(),
        worker: WorkerContext::new(Arc::clone(&tables) as _).with_relations(relations),
        tables,
        pool: TreePool::new(&MemoryConfig::default()),
    }
}

/// Seven CSV files of 1 to 40 rows, ids 1000 to 1106, the larger ones cut into
/// several splits.
fn folder(rt: &tokio::runtime::Runtime) -> FileTable {
    let store = Arc::new(InMemory::new());
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("mem://bucket");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let mut next = 1000;
    let mut files = Vec::new();
    for (i, rows) in [5, 40, 1, 17, 3, 29, 12].into_iter().enumerate() {
        let body: String = (next..next + rows).map(|id| format!("{id}\n")).collect();
        next += rows;
        let path = Path::from(format!("f{i}.csv"));
        rt.block_on(store.put(&path, body.into())).unwrap();
        let meta = rt.block_on(store.head(&path)).unwrap();
        files.push(FileRef::from_meta(id.clone(), &meta));
    }
    let mut config = Config::new();
    config
        .set("spark.sql.files.maxPartitionBytes", "48")
        .unwrap();
    config.set("spark.sql.files.openCostInBytes", "8").unwrap();
    let format: Arc<dyn FileFormat> = Arc::new(CsvFormat);
    let options = FormatOptions::defaults(CsvFormat.options());
    rt.block_on(FileTable::open(
        format,
        sched.context(),
        schema(),
        files,
        options,
        &config,
        2,
    ))
    .unwrap()
}

/// A catalog with time travel: `VERSION AS OF n` answers snapshot `n` with the table's columns, and
/// [`Tables`] picks the rows by that snapshot.
struct Versioned(MemoryCatalog);

impl Catalog for Versioned {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn epoch(&self) -> u64 {
        self.0.epoch()
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let canonical = match read {
            TableRead::Spec(TableVersionSpec::Version(v)) => {
                Canonical::Snapshot(v.parse().unwrap())
            }
            _ => Canonical::Current,
        };
        Box::pin(async move {
            let found = self.0.load_table(id, TableRead::Current, form).await?;
            Ok(found.map(|meta| TableMeta { canonical, ..meta }))
        })
    }
}

impl Fixture {
    fn plan(&self, sql: &str) -> PhysicalPlan {
        let mut catalog = MemoryCatalog::new("spark_catalog");
        for table in ["t", "f", "whole"] {
            let id = TableColumn {
                name: "id".to_owned(),
                data_type: krishiv_types::DataType::Integer,
                nullable: true,
                char_varchar: None,
            };
            catalog = catalog.with_table(&["default"], table, vec![id], None);
        }
        let mut ctx = context(
            MemoryCatalog::new("spark_catalog"),
            ResolutionConf::default(),
        );
        ctx.catalogs = Arc::new(OneCatalog(
            Arc::new(Versioned(catalog)),
            vec!["default".to_owned()],
        ));
        let options = krishiv_sql::ParserOptions::default();
        let plan = krishiv_sql::parse_and_lower(sql, &options, SourceId(0)).unwrap();
        let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).unwrap().plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats).unwrap();
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::new(Config::new()));
        DefaultPlanner.plan(&plan, &cx).unwrap()
    }

    /// The deal of every scan of `plan` that has one.
    fn dealer(&self, plan: &PhysicalPlan) -> ScanDealer {
        ScanDealer::new(
            plan.roots()
                .flat_map(streaming_scans)
                .filter_map(|scan| Some((scan.id, self.tables.deal(&scan.scan)?)))
                .collect(),
        )
    }

    fn query(&self) -> Arc<QueryContext> {
        QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            self.pool.child("q", None),
        )
    }

    /// `plan`'s ids through `scheduler`, in stream order.
    fn run(&self, scheduler: &dyn Scheduler, plan: &PhysicalPlan) -> Vec<i32> {
        let query = self.query();
        self.rt.block_on(async {
            let stream = scheduler
                .submit(plan.clone(), self.worker.clone(), Arc::clone(&query))
                .await
                .unwrap();
            let batches: Vec<_> = stream.map(|b| b.unwrap().into_parts().0).collect().await;
            query.finished().await;
            ids(&batches)
        })
    }

    /// The ids one task reads of `plan`, in stream order.
    fn task(&self, plan: &PhysicalPlan, spec: &TaskSpec) -> Vec<i32> {
        let node = instantiate_task(plan, &self.worker, spec).unwrap();
        let runner = QueryRunner::new(Arc::clone(&self.executor) as _);
        let query = self.query();
        self.rt.block_on(async {
            let stream = runner.execute(node, Arc::clone(&query)).await.unwrap();
            let batches: Vec<_> = stream.map(|b| b.unwrap().into_parts().0).collect().await;
            query.finished().await;
            ids(&batches)
        })
    }

    /// `sql`'s ids from one task, and from stages of `tasks` dealt tasks.
    /// `dealt` says whether the first stage is dealt at all.
    fn both(&self, sql: &str, tasks: u32, dealt: bool) -> (Vec<i32>, Vec<i32>) {
        let plan = self.plan(sql);
        let dealer = self.dealer(&plan);
        let schemas = exchange_schemas(&plan, &self.worker).unwrap();
        let stages = fragment(&plan, &schemas).unwrap();
        assert!(stages.len() > 1, "{sql}: no exchange, so nothing is dealt");
        let splits = dealer.splits(&stages[0].plan, tasks).unwrap();
        assert_eq!(splits.is_some(), dealt, "{sql}");
        let one = QueryRunner::new(Arc::clone(&self.executor) as _);
        let many = StageRunner::new(Arc::clone(&self.executor) as _, tasks)
            .unwrap()
            .with_splits(Arc::new(dealer));
        (self.run(&one, &plan), self.run(&many, &plan))
    }
}

/// The ids of the first column: an `INT`, or an array of them.
fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut out = Vec::new();
    for batch in batches {
        let column = batch.column(0);
        if let Some(lists) = column.as_any().downcast_ref::<ListArray>() {
            for list in lists.iter().flatten() {
                let list = list.as_any().downcast_ref::<Int32Array>().unwrap().clone();
                out.extend(list.iter().flatten());
            }
        } else {
            let ints = column.as_any().downcast_ref::<Int32Array>().unwrap();
            out.extend(ints.iter().flatten());
        }
    }
    out
}

fn sorted(mut ids: Vec<i32>) -> Vec<i32> {
    ids.sort_unstable();
    ids
}

/// `GROUP BY` puts the scans below a hash exchange; `count(*)` turns a row read
/// twice into another number, so it is checked next to the ids.
#[test]
fn every_row_is_read_exactly_once() {
    let f = fixture();
    let now: Vec<i32> = (0..50).collect();
    let before: Vec<i32> = (100..120).collect();
    let whole: Vec<i32> = (200..230).collect();
    let files: Vec<i32> = (1000..1107).collect();
    let cases = [
        ("SELECT id FROM t", vec![&now], true),
        ("SELECT id FROM f", vec![&files], true),
        (
            "SELECT id FROM t UNION ALL SELECT id FROM f",
            vec![&now, &files],
            true,
        ),
        // One scan that cannot be dealt keeps its whole stage on one task.
        (
            "SELECT id FROM t UNION ALL SELECT id FROM whole",
            vec![&now, &whole],
            false,
        ),
        (
            "SELECT id FROM t UNION ALL SELECT id FROM t VERSION AS OF 1",
            vec![&now, &before],
            true,
        ),
    ];
    for (from, want, dealt) in cases {
        let want: Vec<i32> = want.into_iter().flatten().copied().collect();
        let list = format!("SELECT explode(collect_list(id)) FROM ({from}) GROUP BY id % 7");
        let count = format!("SELECT CAST(count(*) AS INT) FROM ({from}) GROUP BY id % 1");
        for tasks in [1, 2, 3, 8, 200] {
            let (one, many) = f.both(&list, tasks, dealt);
            assert_eq!(sorted(one), want, "{from}, one task");
            assert_eq!(sorted(many), want, "{from}, {tasks} tasks");
            let (_, many) = f.both(&count, tasks, dealt);
            let rows = i32::try_from(want.len()).unwrap();
            assert_eq!(many, [rows], "{from}, {tasks} tasks");
        }
    }
}

/// The tasks' rows one after another are the rows of a one-task scan, and an
/// attempt run again from the same deal reads the same rows.
#[test]
fn a_task_run_again_reads_the_same_rows() {
    let f = fixture();
    for sql in [
        "SELECT id FROM t",
        "SELECT id FROM f",
        "SELECT id FROM t VERSION AS OF 1",
    ] {
        let plan = f.plan(sql);
        let whole = f.task(&plan, &TaskSpec::whole());
        for tasks in [1, 3, 8] {
            let dealt = f.dealer(&plan).splits(&plan, tasks).unwrap().unwrap();
            let mut rows = Vec::new();
            for (task, scans) in (0..tasks).zip(dealt) {
                let spec = TaskSpec {
                    partition: task,
                    partitions: tasks,
                    scans,
                    ..TaskSpec::whole()
                };
                let first = f.task(&plan, &spec);
                assert_eq!(f.task(&plan, &spec), first, "{sql}, task {task}/{tasks}");
                rows.extend(first);
            }
            assert_eq!(rows, whole, "{sql}, {tasks} tasks");
        }
    }
}

/// Without `ORDER BY` the rows come as one task gives them.
#[test]
fn rows_keep_the_order_of_one_task() {
    let f = fixture();
    for table in ["t", "f"] {
        for sql in [
            format!("SELECT id FROM {table} LIMIT 1000"),
            format!("SELECT id FROM {table} LIMIT 20"),
            format!("SELECT id FROM {table} LIMIT 20 OFFSET 5"),
            format!("SELECT collect_list(id) FROM {table}"),
        ] {
            for tasks in [3, 8] {
                let (one, many) = f.both(&sql, tasks, true);
                assert!(!one.is_empty(), "{sql}");
                assert_eq!(many, one, "{sql}, {tasks} tasks");
            }
        }
    }
}

/// A task with nothing to read gets an empty entry: without one it would read
/// the whole scan.
#[test]
fn a_task_without_rows_has_an_empty_entry() {
    let f = fixture();
    for table in ["t", "f"] {
        let plan = f.plan(&format!("SELECT id FROM {table}"));
        let dealt = f.dealer(&plan).splits(&plan, 200).unwrap().unwrap();
        assert_eq!(dealt.len(), 200);
        let last = dealt.last().unwrap().values().next().unwrap();
        assert!(
            match last {
                ScanSplits::Files { partitions, .. } => partitions.is_empty(),
                ScanSplits::Batches { range, .. } => range.is_empty(),
                // Neither table is a connector's.
                ScanSplits::Connector(_) => false,
            },
            "{table}: {last:?}"
        );
    }
}

/// A reduce task reads the one partition of `repartition(1)` with several drivers: to its
/// functions it is still one partition, numbered 0.
#[test]
fn one_partition_of_a_distributed_plan_has_one_partition_id() {
    let f = fixture();
    let plan = f.plan(
        "SELECT spark_partition_id() FROM (SELECT /*+ REPARTITION(1) */ id FROM range(0, 8000, 1, 8))",
    );
    let many = StageRunner::new(Arc::clone(&f.executor) as _, 4).unwrap();
    assert_eq!(f.run(&many, &plan), vec![0; 8000]);
}
