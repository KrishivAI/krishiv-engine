// SPDX-License-Identifier: Apache-2.0
//! Shared plans across stages: the body runs once, as a stage, and every
//! stage that reads it sees the same rows, dealt to its tasks or whole.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Array as _, ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{Partitioning, PhysicalPlan, ScanDeal, WorkerContext};
use krishiv_exec::planner::{
    DefaultPlanner, MemoryTable, PhysicalPlanner as _, PlanningContext, ProviderStatistics,
    TableProvider, TableProviderResolver,
};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, Scheduler, TokioExecutor,
    WorkloadClass,
};
use krishiv_memory::{MemoryConfig, MemoryPool, RelationStore, TreePool};
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Plan, ReadSource, Scan, SourceId};
use krishiv_scheduler::{
    ScanDealer, Stage, StageRunner, fragment, plan_data_schemas, stage_tasks, streaming_scans,
};
use krishiv_types::batch::Batch;

/// `t(id, k)` with 60 rows and `u(id, k)` with 12, in small batches; counts
/// how often a scan of `t` is opened.
#[derive(Debug)]
struct Tables {
    tables: BTreeMap<String, (Arc<dyn TableProvider>, ScanDeal)>,
    opened: AtomicU64,
}

impl Tables {
    fn entry(&self, scan: &Scan) -> &(Arc<dyn TableProvider>, ScanDeal) {
        let ReadSource::Table { name, .. } = &scan.source else {
            panic!("not a table: {:?}", scan.source);
        };
        &self.tables[name.last().unwrap()]
    }
}

impl TableProviderResolver for Tables {
    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>, KrishivError> {
        if matches!(&scan.source, ReadSource::Table { name, .. } if name.last().unwrap() == "t") {
            self.opened.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Arc::clone(&self.entry(scan).0))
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
    Arc::new(Schema::new(vec![
        Field::new("id", ArrowType::Int32, true),
        Field::new("k", ArrowType::Int32, true),
    ]))
}

fn fixture() -> Fixture {
    let relations = RelationStore::new();
    let table = |rows: i32, groups: i32| {
        let ids: Vec<i32> = (0..rows).rev().collect();
        let batches: Vec<Batch> = ids
            .chunks(3)
            .map(|c| {
                let id = Int32Array::from(c.to_vec());
                let k = Int32Array::from_iter_values(c.iter().map(|i| i % groups));
                Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(id), Arc::new(k)]).unwrap())
            })
            .collect();
        let lease = relations.insert(&schema(), &batches).unwrap();
        let deal = ScanDeal::Batches {
            relation: lease.reference(),
            batches: lease.batches(),
        };
        let provider = MemoryTable::new(schema(), batches).with_relation(lease);
        (Arc::new(provider) as Arc<dyn TableProvider>, deal)
    };
    let tables = Arc::new(Tables {
        tables: BTreeMap::from([
            ("t".to_owned(), table(60, 7)),
            ("u".to_owned(), table(12, 5)),
        ]),
        opened: AtomicU64::new(0),
    });
    Fixture {
        rt: tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap(),
        executor: TokioExecutor::new(&ExecutorConfig::default()).unwrap(),
        worker: WorkerContext::new(Arc::clone(&tables) as _).with_relations(relations),
        tables,
        pool: TreePool::new(&MemoryConfig::default()),
    }
}

impl Fixture {
    /// `sql` planned with its CTEs shared, as a session plans it.
    fn plan(&self, sql: &str) -> PhysicalPlan {
        let mut catalog = MemoryCatalog::new("spark_catalog");
        for table in ["t", "u"] {
            let column = |name: &str| TableColumn {
                name: name.to_owned(),
                data_type: krishiv_types::DataType::Integer,
                nullable: true,
                char_varchar: None,
            };
            catalog =
                catalog.with_table(&["default"], table, vec![column("id"), column("k")], None);
        }
        let ctx = context(catalog, ResolutionConf::default());
        let options = krishiv_sql::ParserOptions::default();
        let plan = krishiv_sql::parse_and_lower(sql, &options, SourceId(0)).unwrap();
        let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).unwrap().plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats).unwrap();
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::new(Config::new()));
        let plan = DefaultPlanner.plan(&plan, &cx).unwrap();
        assert!(!plan.shared().is_empty(), "{sql}: nothing is shared");
        plan
    }

    fn dealer(&self, plan: &PhysicalPlan) -> ScanDealer {
        ScanDealer::new(
            plan.roots()
                .flat_map(streaming_scans)
                .map(|scan| (scan.id, self.tables.entry(&scan.scan).1.clone()))
                .collect(),
        )
    }

    /// The rows of `plan` as text, sorted, and how often `t` was opened.
    fn run(&self, scheduler: &dyn Scheduler, plan: &PhysicalPlan) -> (Vec<String>, u64) {
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            self.pool.child("q", None),
        );
        let before = self.tables.opened.load(Ordering::Relaxed);
        let batches: Vec<RecordBatch> = self.rt.block_on(async {
            let stream = scheduler
                .submit(plan.clone(), self.worker.clone(), Arc::clone(&query))
                .await
                .unwrap();
            let batches = stream.map(|b| b.unwrap().into_parts().0).collect().await;
            query.finished().await;
            batches
        });
        let mut rows: Vec<String> = batches.iter().flat_map(text).collect();
        rows.sort();
        (rows, self.tables.opened.load(Ordering::Relaxed) - before)
    }

    fn one(&self, plan: &PhysicalPlan) -> (Vec<String>, u64) {
        self.run(&QueryRunner::new(Arc::clone(&self.executor) as _), plan)
    }

    /// `plan` in stages of `tasks` tasks, its scans dealt when `deal`.
    fn stages(&self, plan: &PhysicalPlan, tasks: u32, deal: bool) -> (Vec<String>, u64) {
        let mut runner = StageRunner::new(Arc::clone(&self.executor) as _, tasks).unwrap();
        if deal {
            runner = runner.with_splits(Arc::new(self.dealer(plan)));
        }
        self.run(&runner, plan)
    }

    /// `sql` gives the same rows in one process and in stages.
    fn same(&self, sql: &str) -> PhysicalPlan {
        let plan = self.plan(sql);
        let (want, _) = self.one(&plan);
        assert!(!want.is_empty(), "{sql}");
        for (tasks, deal) in [(1, false), (4, false), (4, true), (8, true)] {
            let (got, _) = self.stages(&plan, tasks, deal);
            assert_eq!(got, want, "{sql}: {tasks} tasks, dealt: {deal}");
        }
        plan
    }
}

/// Each row of `batch`, its cells parted by `|`.
fn text(batch: &RecordBatch) -> Vec<String> {
    let cell = |c: &ArrayRef, r: usize| {
        if c.is_null(r) {
            return "NULL".to_owned();
        }
        let any = c.as_any();
        if let Some(a) = any.downcast_ref::<Int32Array>() {
            a.value(r).to_string()
        } else if let Some(a) = any.downcast_ref::<Int64Array>() {
            a.value(r).to_string()
        } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
            a.value(r).to_string()
        } else {
            panic!("a column of {}", c.data_type())
        }
    };
    (0..batch.num_rows())
        .map(|r| {
            let cells: Vec<String> = batch.columns().iter().map(|c| cell(c, r)).collect();
            cells.join("|")
        })
        .collect()
}

fn cut(plan: &PhysicalPlan) -> Vec<Stage> {
    let schemas = plan_data_schemas(plan).unwrap();
    fragment(plan, &schemas.exchanges).unwrap()
}

/// The body is read by two stages (a hash exchange on each join side) and
/// scans its table as often as one process does.
#[test]
fn a_body_read_by_two_stages_runs_once() {
    let f = fixture();
    let plan = f.plan(
        "WITH r AS (SELECT id, k, rand() AS v FROM t) \
         SELECT a.k, a.n, b.s FROM (SELECT k, count(*) AS n FROM r GROUP BY k) a \
         JOIN (SELECT k, count(DISTINCT v) AS s FROM r GROUP BY k) b ON a.k = b.k",
    );
    let stages = cut(&plan);
    let readers = stages.iter().filter(|s| reads_kept(s)).count();
    assert!(readers >= 2, "{readers} stages read the body");
    let (want, once) = f.one(&plan);
    let (got, opened) = f.stages(&plan, 4, false);
    assert_eq!((got, opened), (want, once));
}

fn reads_kept(s: &Stage) -> bool {
    s.inputs
        .iter()
        .any(|i| matches!(i.partitioning, Partitioning::Kept { .. }))
}

/// Both sides of the self-join, in different stages, see the values of one
/// run.
#[test]
fn two_stages_see_the_same_random_values() {
    let f = fixture();
    let plan = f.plan(
        "WITH r AS (SELECT id, rand() AS v FROM t) \
         SELECT x.id, x.v = y.v FROM (SELECT id, max(v) AS v FROM r GROUP BY id) x \
         JOIN (SELECT id, min(v) AS v FROM r GROUP BY id) y ON x.id = y.id",
    );
    for deal in [false, true] {
        let (rows, _) = f.stages(&plan, 4, deal);
        assert_eq!(rows.len(), 60);
        assert!(rows.iter().all(|r| r.ends_with("|true")), "{rows:?}");
    }
}

/// A stage that reads a body has as many tasks as the body, and each
/// partition is read once by each source.
#[test]
fn a_shared_read_is_dealt_to_the_tasks_of_its_stage() {
    let f = fixture();
    let plan = f.plan(
        "WITH r AS (SELECT id, k, rand() AS v FROM t) \
         SELECT k, count(*), count(DISTINCT v) FROM \
         (SELECT k, v FROM r UNION ALL SELECT k, v FROM r) GROUP BY k",
    );
    let stages = cut(&plan);
    let tasks = stage_tasks(&stages, 8, Some(&f.dealer(&plan))).unwrap();
    let mut dealt = 0;
    for stage in &stages {
        for input in stage.inputs.iter().filter(|i| i.dealt) {
            let of = &tasks[stage.id];
            assert!(of.len() > 1, "stage {} runs one task", stage.id);
            let read: Vec<u32> = of
                .iter()
                .flat_map(|t| t.exchanges[&input.exchange].reduce.clone())
                .collect();
            let written = u32::try_from(tasks[input.stage].len()).unwrap();
            assert_eq!(read, (0..written).collect::<Vec<_>>());
            dealt += 1;
        }
    }
    assert!(dealt > 0, "no shared read is dealt");
    let (want, _) = f.one(&plan);
    for deal in [false, true] {
        assert_eq!(f.stages(&plan, 8, deal).0, want);
    }
}

/// The places a body may be read from: a subquery, a build side with no
/// exchange, the build of a broadcast, an ordered body, a recursive CTE.
#[test]
fn a_body_gives_the_rows_of_one_process_wherever_it_is_read() {
    let f = fixture();
    // `count(DISTINCT v)` and `v` compared with itself: no value of `rand()`
    // is in the results, only whether the reads agree.
    for sql in [
        // In a subquery, beside a streaming read.
        "WITH r AS (SELECT id, k, rand() AS v FROM t) \
         SELECT id, k FROM r WHERE v <= (SELECT max(v) FROM r)",
        "WITH r AS (SELECT id, k, rand() AS v FROM t) \
         SELECT count(*) FROM r WHERE v IN (SELECT v FROM r)",
        // The build side of a nested-loop join.
        "WITH r AS (SELECT id, k, rand() AS v FROM u) \
         SELECT x.id, y.id FROM r x JOIN r y ON x.id < y.id",
        "WITH r AS (SELECT id, k, rand() AS v FROM u) \
         SELECT t.id, y.id FROM t LEFT JOIN r y ON t.id < y.id \
         UNION ALL SELECT id, k FROM r",
        // A broadcast build.
        "WITH r AS (SELECT id, k, rand() AS v FROM u) \
         SELECT /*+ BROADCAST(y) */ t.id, y.k FROM t JOIN r y ON t.id = y.id \
         UNION ALL SELECT id, k FROM r",
        // In order.
        "WITH r AS (SELECT id, rand() AS v FROM t ORDER BY id DESC LIMIT 9) \
         SELECT id FROM r UNION ALL SELECT id FROM r",
        // In a recursive CTE.
        "WITH RECURSIVE r AS (SELECT id, k, rand() AS v FROM u), \
         c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c JOIN r ON r.id = c.n WHERE n < 6) \
         SELECT n, (SELECT count(*) FROM r) FROM c",
    ] {
        f.same(sql);
    }
}

/// A body that reads another one, which the query also reads.
#[test]
fn a_body_reads_another_body() {
    let f = fixture();
    let plan = f.same(
        "WITH a AS (SELECT id, k, rand() AS v FROM t), \
         b AS (SELECT k, count(*) AS n, max(v) AS m, rand() AS w FROM a GROUP BY k) \
         SELECT a.id, x.n, x.w = y.w FROM a JOIN b x ON a.k = x.k JOIN b y ON a.k = y.k \
         WHERE a.v <= x.m",
    );
    assert_eq!(plan.shared().len(), 2);
}
