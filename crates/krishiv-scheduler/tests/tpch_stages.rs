// SPDX-License-Identifier: Apache-2.0
//! The 22 TPC-H queries over the SF 0.01 Parquet fixture, run as stages of
//! tasks over a local shuffle ([`StageRunner`], 4 reduce partitions per
//! hash exchange) and on one worker ([`QueryRunner`]): the same rows
//! (design P2-T176 unit 1).

#![expect(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, ScanId, ScanSplits, SpillScopes, SplitFileRef, WorkerContext,
};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTables, PhysicalPlanner, PlanningContext, ProviderStatistics,
};
use krishiv_exec::testing::{BlockingGate, Break, Buffer, RangeSource, Scan};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, Scheduler, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, MetadataNeeds, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillScope, TreePool};
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    AnalysisContext, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Expr, LogicalPlan, Plan, PlanNode, SourceId};
use krishiv_scheduler::{StageRunner, StageSplits, TableDealer, fragment};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;

const TABLES: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

struct Tpch {
    ctx: AnalysisContext,
    tables: Arc<MemoryTables>,
    config: Arc<Config>,
    /// Each table's files, for dealing scans to tasks.
    files: BTreeMap<String, Vec<SplitFileRef>>,
}

/// Deals the scans of a stage's streaming pipeline (probe sides, not
/// builds or subqueries) to its tasks in byte ranges of 64 KiB, as the
/// coordinator would (P2-T178).
/// A query pool smaller than a task's own build of `orders`, so that build
/// spills. One task's build spills at 2 and 3 MiB and fits at 8; at 4 to 6
/// MiB the query can fail instead (`ops/queue-opus-b1.md`, arbitration
/// finding of 2026-11-06), and 3 MiB keeps clear of that window.
const SMALL_POOL: usize = 3 << 20;

fn dealer(files: &BTreeMap<String, Vec<SplitFileRef>>) -> TableDealer {
    TableDealer::new(
        files.clone(),
        SplitConfig {
            max_partition_bytes: 64 << 10,
            open_cost_in_bytes: 0,
            min_partition_num: 1,
            max_partition_num: None,
        },
    )
}

fn tpch(rt: &tokio::runtime::Runtime) -> Tpch {
    let dir = repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("file://");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let io = sched.context();
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let options = FormatOptions::defaults(ParquetFormat.options());
    let mut config = Config::new();
    config.set("spark.sql.ansi.enabled", "true").unwrap();
    let mut catalog = MemoryCatalog::new("spark_catalog");
    let mut tables = MemoryTables::new();
    let mut listed = BTreeMap::new();
    for t in TABLES {
        let path = object_store::path::Path::from(format!("{t}.parquet").as_str());
        let meta = rt
            .block_on(object_store::ObjectStoreExt::head(store.as_ref(), &path))
            .unwrap();
        let files = vec![FileRef::from_meta(id.clone(), &meta)];
        listed.insert(
            format!("spark_catalog.default.{t}"),
            files.iter().map(SplitFileRef::from_file_ref).collect(),
        );
        let file_schema = rt
            .block_on(io.read_metadata(
                format.as_ref(),
                &files[0],
                MetadataNeeds::default(),
                &options,
            ))
            .unwrap()
            .schema();
        let mut columns = Vec::new();
        let mut fields = Vec::new();
        for f in file_schema.fields() {
            let data_type = krishiv_types::DataType::from_arrow_field(f).unwrap();
            fields.push(data_type.to_arrow_field(f.name(), f.is_nullable()));
            columns.push(TableColumn {
                name: f.name().clone(),
                data_type,
                nullable: f.is_nullable(),
                char_varchar: None,
            });
        }
        catalog = catalog.with_table(&["default"], t, columns, None);
        let table = rt
            .block_on(FileTable::open(
                Arc::clone(&format),
                io.clone(),
                Arc::new(arrow_schema::Schema::new(fields)),
                files,
                options.clone(),
                &config,
                12,
            ))
            .unwrap();
        tables = tables.with_table(&["spark_catalog", "default", t], Arc::new(table));
    }
    Tpch {
        ctx: context(
            catalog,
            ResolutionConf {
                ansi: true,
                ..ResolutionConf::default()
            },
        ),
        tables: Arc::new(tables),
        config: Arc::new(config),
        files: listed,
    }
}

impl Tpch {
    fn plan(&self, q: usize) -> Result<PhysicalPlan, KrishivError> {
        let text = std::fs::read_to_string(repo().join(format!("bench/queries/tpch/q{q:02}.sql")))
            .unwrap();
        self.plan_sql(&text, Arc::clone(&self.config))
    }

    fn plan_sql(&self, text: &str, config: Arc<Config>) -> Result<PhysicalPlan, KrishivError> {
        let plan =
            krishiv_sql::parse_and_lower(text, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .map_err(KrishivError::from)?;
        let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &self.ctx))?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, config);
        DefaultPlanner.plan(&plan, &cx)
    }
}

/// `plan`'s rows through `scheduler`, as text, sorted unless the plan
/// orders them.
fn run(
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
) -> Result<Vec<String>, KrishivError> {
    run_with(scheduler, plan, worker, pool, id, ExecConfig::default())
}

/// [`run`] with the query's settings `config`.
fn run_with(
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
    config: ExecConfig,
) -> Result<Vec<String>, KrishivError> {
    let query = QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        config,
        pool.child(&format!("q{id}"), None),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let batches: Vec<RecordBatch> = rt.block_on(async {
        let mut stream = scheduler
            .submit(plan.clone(), worker.clone(), Arc::clone(&query))
            .await?;
        let mut out = Vec::new();
        while let Some(b) = stream.next().await {
            out.push(b?.into_parts().0);
        }
        query.finished().await;
        Ok::<_, KrishivError>(out)
    })?;
    let mut rows = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| format!("{:?}", c.slice(r, 1)))
                .collect();
            rows.push(cells.join(" | "));
        }
    }
    Ok(rows)
}

#[test]
fn tpch_sf0_01_on_stages_equals_one_worker() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4).unwrap();
    let split = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let only: Option<usize> = std::env::var("KRISHIV_TPCH_QUERY")
        .ok()
        .map(|q| q.parse().unwrap());
    let mut failed = Vec::new();
    let mut cut = 0;
    for q in 1..=22 {
        if only.is_some_and(|o| o != q) {
            continue;
        }
        let plan = tpch.plan(q).unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        let worker =
            WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
        let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
        cut += fragment(&plan, &schemas).unwrap().len() - 1;
        let want = run(&plain, &plan, &worker, &root, 1).unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        for (runner, name) in [(&stages, "whole scans"), (&split, "dealt scans")] {
            let got = match run(runner, &plan, &worker, &root, 2) {
                Ok(rows) => rows,
                Err(e) => {
                    failed.push(format!("q{q:02} ({name}): {e}"));
                    continue;
                }
            };
            let (mut got_s, mut want_s) = (got.clone(), want.clone());
            got_s.sort();
            want_s.sort();
            if got_s != want_s {
                failed.push(format!(
                    "q{q:02} ({name}): {} rows vs {}\n  got  {:?}\n  want {:?}",
                    got.len(),
                    want.len(),
                    got.first(),
                    want.first()
                ));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    // The suite crosses stages: every query has at least one exchange.
    assert!(only.is_some() || cut >= 22, "{cut} cuts");
    // Dealt scans run several tasks per stage: their broadcast joins read
    // one table built once per query (design P2-T177 unit 3), and its
    // memory is back once the query ended.
    assert!(
        only.is_some() || split.shared_builds() > 0,
        "no broadcast build was shared"
    );
    assert_eq!(root.reserved(), 0, "memory still held after the queries");
}

/// Nested keys cross a hash exchange by key-group hash version 2: map tasks
/// over dealt scans and 4 reduce tasks give one worker's groups. A key with
/// a collation inside it routes by its comparison key, so spellings that
/// differ only in case, which every map task sees, meet in one task.
#[test]
fn nested_keys_group_and_join_alike_on_stages_and_one_worker() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let cased = "CASE WHEN l_orderkey % 2 = 0 THEN l_shipmode ELSE lower(l_shipmode) END \
                 COLLATE UTF8_LCASE";
    // The query and its rows: 7 ship modes, 4 pairs of return flag and line
    // status, 25 nations.
    let cases = [
        (
            "SELECT count(*), sum(l_quantity) FROM lineitem GROUP BY array(l_shipmode, NULL)"
                .to_owned(),
            7,
        ),
        (
            "SELECT count(*), sum(l_quantity) FROM lineitem \
             GROUP BY named_struct('f', l_returnflag, 's', array(l_linestatus))"
                .to_owned(),
            4,
        ),
        (
            format!("SELECT count(*), sum(l_quantity) FROM lineitem GROUP BY array({cased})"),
            7,
        ),
        (
            format!(
                "SELECT count(*), sum(l_quantity) FROM lineitem \
                 GROUP BY named_struct('m', array({cased}))"
            ),
            7,
        ),
        (
            "SELECT /*+ SHUFFLE_HASH(c) */ n_name, count(*) FROM nation n JOIN customer c \
             ON named_struct('k', array(n.n_nationkey)) = named_struct('k', array(c.c_nationkey)) \
             GROUP BY n_name"
                .to_owned(),
            25,
        ),
    ];
    let mut failed = Vec::new();
    for (sql, rows) in cases {
        let plan = tpch
            .plan_sql(&sql, Arc::clone(&tpch.config))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
        let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
        assert!(fragment(&plan, &schemas).unwrap().len() > 1, "{sql}");
        let mut want = run(&plain, &plan, &worker, &root, 1).unwrap();
        want.sort();
        assert_eq!(want.len(), rows, "{sql}");
        match run(&stages, &plan, &worker, &root, 2) {
            Ok(mut got) => {
                got.sort();
                if got != want {
                    failed.push(format!("{sql}: {} rows vs {rows}", got.len()));
                }
            }
            Err(e) => failed.push(format!("{sql}: {e}")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    assert_eq!(root.reserved(), 0, "memory still held after the queries");
}

/// Scopes from one spill manager, counted.
#[derive(Debug)]
struct Counted {
    manager: SpillManager,
    made: AtomicUsize,
}

impl SpillScopes for Counted {
    fn scope(&self) -> Result<SpillScope, KrishivError> {
        self.made.fetch_add(1, Ordering::Relaxed);
        Ok(self.manager.scope()?)
    }
}

/// Under a 16 MiB pool the exchange writers' buffers spill as frames to
/// the query's spill directory, and the rows still match. A worker with a
/// scope factory (as a session's) spills its shuffle and its tasks into one
/// scope per query.
#[test]
fn stages_under_a_16_mib_pool_match() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let stages = StageRunner::new(Arc::clone(&executor) as _, 8)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let big: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let small: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(16 << 20),
        ..MemoryConfig::default()
    });
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let scopes = Arc::new(Counted {
        manager: SpillManager::open(&SpillConfig {
            dir: dir.path().join("scopes"),
            ..SpillConfig::default()
        })
        .unwrap(),
        made: AtomicUsize::new(0),
    });
    let queries = [3, 9, 13, 18];
    for q in queries {
        let plan = tpch.plan(q).unwrap();
        let worker =
            WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
        let mut want = run(&plain, &plan, &worker, &big, 1).unwrap();
        let factory = WorkerContext::new(Arc::clone(&tpch.tables) as _)
            .with_spill_scopes(Arc::clone(&scopes) as _);
        let mut got =
            run(&stages, &plan, &factory, &small, 2).unwrap_or_else(|e| panic!("q{q:02}: {e}"));
        want.sort();
        got.sort();
        assert_eq!(got, want, "q{q:02}");
    }
    assert_eq!(scopes.made.load(Ordering::Relaxed), queries.len());
    assert_eq!(small.reserved(), 0);
}

/// Scopes that can never be made: a spill directory below a regular file.
#[derive(Debug)]
struct Unusable(std::path::PathBuf);

impl SpillScopes for Unusable {
    fn scope(&self) -> Result<SpillScope, KrishivError> {
        let manager = SpillManager::open(&SpillConfig {
            dir: self.0.clone(),
            ..SpillConfig::default()
        })?;
        Ok(manager.scope()?)
    }
}

/// RS-29: a spill directory that cannot be made does not fail a query that never spills; its
/// shuffle stays in memory and the rows match the plain runner's.
#[test]
fn an_unusable_spill_directory_does_not_fail_a_query_that_never_spills() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let plan = tpch.plan(3).unwrap();
    let worker =
        WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
    let mut want = run(&plain, &plan, &worker, &pool, 1).unwrap();
    let file = dir.path().join("a_file");
    std::fs::write(&file, b"x").unwrap();
    let broken = WorkerContext::new(Arc::clone(&tpch.tables) as _)
        .with_spill_scopes(Arc::new(Unusable(file.join("spill"))) as _);
    let mut got = run(&stages, &plan, &broken, &pool, 2).unwrap_or_else(|e| panic!("{e}"));
    want.sort();
    got.sort();
    assert_eq!(got, want);
    assert_eq!(pool.reserved(), 0);
}

/// Deals as [`dealer`] does, but task 1 of every dealt stage reads a file
/// that does not exist.
#[derive(Debug)]
struct Failing(TableDealer);

impl StageSplits for Failing {
    fn splits(
        &self,
        fragment: &PhysicalPlan,
        tasks: u32,
    ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, KrishivError> {
        let mut dealt = self.0.splits(fragment, tasks)?;
        if let Some(task) = dealt.as_mut().and_then(|d| d.get_mut(1)) {
            for splits in task.values_mut() {
                if let ScanSplits::Files { files, .. } = splits {
                    let moved: Vec<SplitFileRef> = files
                        .iter()
                        .map(|f| SplitFileRef {
                            path: object_store::path::Path::from("missing.parquet"),
                            ..f.clone()
                        })
                        .collect();
                    *files = Arc::from(moved);
                }
            }
        }
        Ok(dealt)
    }
}

fn submit_and_drain(
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    query: &Arc<QueryContext>,
    before: impl FnOnce(),
) -> Result<usize, KrishivError> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let submitted = scheduler.submit(plan.clone(), worker.clone(), Arc::clone(query));
        before();
        let mut stream = submitted.await?;
        let mut rows = 0;
        while let Some(b) = stream.next().await {
            rows += b?.num_rows();
        }
        query.finished().await;
        Ok(rows)
    })
}

#[test]
fn a_failing_map_task_ends_its_stage_and_frees_its_memory() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(Failing(dealer(&tpch.files))));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let plan = tpch.plan(1).unwrap();
    let query = QueryContext::new(
        QueryId(5),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child("q5", None),
    );
    let e = submit_and_drain(&stages, &plan, &worker, &query, || {}).unwrap_err();
    assert_ne!(
        e.error_class(),
        krishiv_common::error::ErrorClass::OperationCanceled,
        "{e}"
    );
    // Every task has released its memory when `submit` fails, and the
    // query carries the error.
    assert_eq!(root.reserved(), 0);
    assert!(query.error().is_some());
}

#[test]
fn a_cancel_before_the_stages_run_ends_the_query() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4).unwrap();
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let plan = tpch.plan(5).unwrap();
    let query = QueryContext::new(
        QueryId(6),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child("q6", None),
    );
    let e = submit_and_drain(&stages, &plan, &worker, &query, || {
        stages.cancel(QueryId(6));
    })
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        krishiv_common::error::ErrorClass::OperationCanceled,
        "{e}"
    );
    assert_eq!(root.reserved(), 0);
    // The runner forgets the query: a later cancel of its id is a no-op.
    stages.cancel(QueryId(6));
    assert_eq!(stages.running_queries(), 0);
}

#[test]
fn a_submission_dropped_unpolled_is_forgotten() {
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(7),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child("q7", None),
    );
    let submitted = stages.submit(
        tpch.plan(1).unwrap(),
        WorkerContext::new(Arc::clone(&tpch.tables) as _),
        query,
    );
    assert_eq!(stages.running_queries(), 1);
    // A timeout or a client gone drops the submission unfinished.
    drop(submitted);
    assert_eq!(stages.running_queries(), 0);
}

/// The hazard of design P2-T177 §7, across stages: a partitioned join whose
/// build stage runs as several tasks, each seeing part of the build keys.
/// The probe scan's filter is collected by the build exchange in the
/// earlier stage, merged from every task's partial, and carried to the
/// probe scan's stage; a partial alone would drop probe rows whose keys
/// another task saw. The rows equal one worker's (filters local) and the
/// run with runtime filters off.
#[test]
fn a_filter_merged_from_every_build_task_crosses_stages() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let split = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    // Partitioned joins: no broadcast at this scale otherwise.
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "-1")
        .unwrap();
    let mut off = config.clone();
    off.set("krishiv.runtimeFilter.enabled", "false").unwrap();
    let sql = "SELECT l_orderkey, l_linenumber, o_orderdate FROM lineitem JOIN orders \
               ON l_orderkey = o_orderkey WHERE o_orderdate < DATE '1992-03-01' \
               AND o_orderpriority = '1-URGENT'";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
    let stages = fragment(&plan, &schemas).unwrap();
    let collecting: Vec<usize> = stages
        .iter()
        .filter(|s| {
            matches!(s.plan.root(), krishiv_exec::physical::PhysNode::Exchange(e) if !e.filters.is_empty())
        })
        .map(|s| s.id)
        .collect();
    assert!(!collecting.is_empty(), "no filter crosses stages:\n{plan}");
    // Several tasks collect the filter: each partial alone is the hazard.
    let tasks = krishiv_scheduler::stage_tasks(&stages, 4, Some(&dealer(&tpch.files))).unwrap();
    assert!(
        collecting.iter().any(|&s| tasks[s].len() > 1),
        "the collecting stage runs as one task"
    );
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let want = sorted(run(&plain, &plan, &worker, &root, 1).unwrap());
    assert!(!want.is_empty());
    let got = sorted(run(&split, &plan, &worker, &root, 2).unwrap());
    assert_eq!(got.len(), want.len());
    assert_eq!(got, want);
    assert!(split.cross_stage_filters() > 0, "no value crossed");
    let unfiltered = tpch.plan_sql(sql, Arc::new(off)).unwrap();
    assert_eq!(
        sorted(run(&plain, &unfiltered, &worker, &root, 3).unwrap()),
        want
    );
    assert_eq!(root.reserved(), 0);
}

/// While a live worker lacks plan feature `exchange_filters` (ADR 0040), the
/// fragmenter keeps the filters off the exchanges: no stage of the plan of
/// `a_filter_merged_from_every_build_task_crosses_stages` collects one or
/// needs the feature, and the scans that would have read one keep no
/// filter whose producer is in another stage.
#[test]
fn without_exchange_filters_no_stage_collects_a_filter() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "-1")
        .unwrap();
    let sql = "SELECT l_orderkey, l_linenumber, o_orderdate FROM lineitem JOIN orders \
               ON l_orderkey = o_orderkey WHERE o_orderdate < DATE '1992-03-01' \
               AND o_orderpriority = '1-URGENT'";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
    let feature = krishiv_plan_codec::Feature::ExchangeFilters;
    let uses = |stages: &[krishiv_scheduler::Stage]| {
        stages
            .iter()
            .any(|s| krishiv_plan_codec::plan_features(&s.plan).contains(&feature))
    };
    assert!(uses(&fragment(&plan, &schemas).unwrap()), "{plan}");
    let options = krishiv_scheduler::FragmentOptions::default().with_exchange_filters(false);
    let stages = krishiv_scheduler::fragment_with(&plan, &schemas, options).unwrap();
    assert!(!uses(&stages));
    for stage in &stages {
        let mut stack: Vec<&PhysNode> = stage.plan.roots().collect();
        let (mut scanned, mut produced) = (Vec::new(), Vec::new());
        while let Some(n) = stack.pop() {
            match n {
                PhysNode::Scan(s) => scanned.extend(s.runtime_filters.iter().map(|f| f.id)),
                PhysNode::HashJoin(j) => produced.extend(j.runtime_filters.iter().map(|f| f.id)),
                _ => {}
            }
            stack.extend(n.children());
        }
        assert!(
            scanned.iter().all(|id| produced.contains(id)),
            "stage {}: a scan waits for a filter of another stage",
            stage.id
        );
    }
}

/// The fixed Bloom sizes (`bloom_spill_bytes`) of the join filters and the
/// exchange-collected filters under `node`.
fn fixed_blooms(node: &krishiv_exec::physical::PhysNode, out: &mut Vec<Option<u32>>) {
    use krishiv_exec::physical::PhysNode;
    match node {
        PhysNode::HashJoin(j) => out.extend(
            j.runtime_filters
                .iter()
                .map(|f| f.options.bloom_spill_bytes),
        ),
        PhysNode::Exchange(e) => out.extend(e.filters.iter().map(|f| f.options.bloom_spill_bytes)),
        _ => {}
    }
    for c in node.children() {
        fixed_blooms(c, out);
    }
}

/// TPC-H q09's guessed build (`p_name LIKE '%green%'`, past a small
/// `bloom.maxItems`) plans a fixed Bloom of the memory tier, which only a
/// plan run on one worker keeps: a fragment runs as tasks, so its join is
/// one of several builds (a broadcast join's probe tasks each build their
/// own when the shared build does not fit), and each would reserve the
/// whole tier. Cut, broadcast or shuffled, no join or exchange filter keeps
/// it, and the rows equal one worker's.
#[test]
fn a_cut_plan_keeps_no_fixed_bloom() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let split = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let sql = "SELECT l_orderkey, l_extendedprice FROM lineitem JOIN part \
               ON l_partkey = p_partkey WHERE p_name LIKE '%green%'";
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    for broadcast in ["10m", "-1"] {
        let mut config = Config::clone(&tpch.config);
        for (k, v) in [
            ("spark.sql.autoBroadcastJoinThreshold", broadcast),
            ("krishiv.memory.limit", "256m"),
            ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
            ("krishiv.runtimeFilter.inList.maxValues", "0"),
            ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
            ("krishiv.runtimeFilter.bloom.maxItems", "20"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        ] {
            config.set(k, v).unwrap();
        }
        let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
        let mut planned = Vec::new();
        for r in plan.roots() {
            fixed_blooms(r, &mut planned);
        }
        assert!(
            planned.iter().any(Option::is_some),
            "broadcast {broadcast}: no fixed Bloom planned: {planned:?}\n{plan}"
        );
        let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
        let stages = fragment(&plan, &schemas).unwrap();
        assert!(stages.len() > 1, "broadcast {broadcast}: not cut\n{plan}");
        let mut cut = Vec::new();
        for s in &stages {
            for r in s.plan.roots() {
                fixed_blooms(r, &mut cut);
            }
        }
        assert!(
            cut.iter().all(Option::is_none),
            "broadcast {broadcast}: a cut plan keeps a fixed Bloom: {cut:?}"
        );
        let want = sorted(run(&plain, &plan, &worker, &root, 1).unwrap());
        assert!(!want.is_empty());
        assert_eq!(sorted(run(&split, &plan, &worker, &root, 2).unwrap()), want);
        assert_eq!(root.reserved(), 0);
    }
}

/// A file its format cannot split (gzip or `multiLine` CSV) is dealt whole,
/// as a local scan keeps it: one task reads all of its bytes, so its
/// `_metadata.file_block_length` is the file's length. Other files of the
/// same size are cut into ranges.
#[test]
fn an_unsplittable_file_is_dealt_whole() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let plan = tpch
        .plan_sql(
            "SELECT l_orderkey FROM lineitem",
            Arc::new(Config::clone(&tpch.config)),
        )
        .unwrap();
    let ranges = |dealer: &TableDealer| {
        let mut ranges = Vec::new();
        for task in dealer.splits(&plan, 4).unwrap().unwrap() {
            for splits in task.values() {
                let ScanSplits::Files { files, partitions } = splits else {
                    panic!("not file splits: {splits:?}");
                };
                for s in partitions.iter().flat_map(|p| &p.splits) {
                    ranges.push((s.range.start, s.range.end, files[s.file].size));
                }
            }
        }
        ranges
    };
    let cut = ranges(&dealer(&tpch.files));
    assert!(
        cut.iter()
            .any(|&(start, end, size)| start > 0 || end < size),
        "{cut:?}"
    );
    let paths = tpch.files["spark_catalog.default.lineitem"]
        .iter()
        .map(|f| f.path.to_string());
    let whole = ranges(&dealer(&tpch.files).with_unsplittable(paths));
    assert!(!whole.is_empty());
    assert!(
        whole
            .iter()
            .all(|&(start, end, size)| start == 0 && end == size),
        "{whole:?}"
    );
}

/// Several broadcasts read by the joins of one stage, none of which fits in
/// the memory the query's shared tables may hold: every task builds each of
/// them itself, under its own spill scope, and the rows match.
#[test]
fn several_broadcasts_of_one_stage_that_do_not_fit_are_built_by_each_task() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let staged = || {
        StageRunner::new(Arc::clone(&executor) as _, 4)
            .unwrap()
            .with_splits(Arc::new(dealer(&tpch.files)))
    };
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let worker =
        WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
    let sql = "SELECT /*+ BROADCAST(orders), BROADCAST(part), BROADCAST(supplier) */ \
               o_orderpriority, count(*), sum(l_quantity), max(o_comment), max(p_name), \
               max(s_address) \
               FROM lineitem JOIN orders ON l_orderkey = o_orderkey \
               JOIN part ON l_partkey = p_partkey JOIN supplier ON l_suppkey = s_suppkey \
               GROUP BY o_orderpriority";
    let plan = tpch
        .plan_sql(sql, Arc::new(Config::clone(&tpch.config)))
        .unwrap();
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let want = sorted(run(&plain, &plan, &worker, &root, 1).unwrap());
    assert_eq!(want.len(), 5, "{want:?}");
    // With room, the stage's tasks share three builds.
    let roomy = staged();
    assert_eq!(sorted(run(&roomy, &plan, &worker, &root, 2).unwrap()), want);
    assert_eq!(roomy.shared_builds(), 3, "not three broadcasts:\n{plan}");
    let joins = roomy.task_counter("broadcast_shared");
    // With room for none, every one of those joins builds its own table.
    let capped = staged().with_broadcast_limit(1 << 10);
    let got = sorted(run(&capped, &plan, &worker, &root, 3).unwrap());
    assert_eq!(got, want);
    assert_eq!(capped.task_counter("broadcast_shared"), 0);
    assert_eq!(capped.task_counter("broadcast_fallback"), joins);
    assert_eq!(root.reserved(), 0, "memory still held after the fallbacks");
}

/// A shared broadcast build that does not fit in the query's memory falls
/// back to one build per task (owner decision 2026-11-06, row 30c (b)):
/// each task builds its own table under its own spill scope, and the rows
/// match. With room, the same plan shares the build.
#[test]
fn a_broadcast_that_does_not_fit_is_built_by_each_task() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    // The query's shared broadcast tables may hold 256 KiB: the build of
    // `orders` (3.75 MB of frames) does not fit, the tasks' own builds do.
    let capped = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)))
        .with_broadcast_limit(256 << 10);
    let split = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let worker =
        WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "1g")
        .unwrap();
    let sql = "SELECT o_orderpriority, count(*), sum(l_quantity), max(o_comment) \
               FROM lineitem JOIN orders ON l_orderkey = o_orderkey GROUP BY o_orderpriority";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let want = sorted(run(&plain, &plan, &worker, &root, 1).unwrap());
    assert_eq!(want.len(), 5, "{want:?}");
    let got = sorted(run(&capped, &plan, &worker, &root, 2).unwrap());
    assert_eq!(got, want);
    // The broadcast's committed bytes alone are past the cap: the shared
    // build is not even tried (design `P2-row30c-m5-shared-skip`).
    assert_eq!(capped.broadcast_fallbacks(), 0, "a shared build was tried");
    // Once per task (review M1): each task's join skipped, and says so.
    assert_eq!(
        capped.broadcast_skips(),
        capped.task_counter("broadcast_skipped"),
        "the shared build was not skipped once per task:\n{plan}"
    );
    assert!(capped.broadcast_skips() > 0);
    assert_eq!(root.reserved(), 0, "memory still held after a fallback");
    // Each task's join says it built its own table.
    assert!(capped.task_counter("broadcast_fallback") > 0);
    assert_eq!(capped.task_counter("broadcast_shared"), 0);
    // Uncapped, the same plan shares its build.
    assert_eq!(sorted(run(&split, &plan, &worker, &root, 3).unwrap()), want);
    assert_eq!(split.broadcast_fallbacks(), 0);
    assert_eq!(split.shared_builds(), 1);
    assert_eq!(
        split.task_counter("broadcast_shared"),
        capped.task_counter("broadcast_fallback")
    );
    assert_eq!(split.task_counter("broadcast_fallback"), 0);
    assert_eq!(root.reserved(), 0);
    // On one core (`krishiv.query.maxCores`) too: the tasks that wait for the
    // build leave it that core.
    let one_core = ExecConfig {
        max_cores: Some(1),
        ..ExecConfig::default()
    };
    assert_eq!(
        sorted(run_with(&split, &plan, &worker, &root, 6, one_core).unwrap()),
        want
    );
    assert_eq!(split.shared_builds(), 2);
    assert_eq!(split.broadcast_fallbacks(), 0);
    assert_eq!(root.reserved(), 0);
    // The query's `krishiv.exec.join.sharedBroadcastBytes` caps them the
    // same way when the runner sets no cap.
    let exec = ExecConfig {
        shared_broadcast_bytes: Some(256 << 10),
        ..ExecConfig::default()
    };
    assert_eq!(
        sorted(run_with(&split, &plan, &worker, &root, 4, exec).unwrap()),
        want
    );
    // Skipped as the runner's cap is: the config reaches the decision.
    assert_eq!(split.broadcast_fallbacks(), 0);
    assert!(split.broadcast_skips() > 0);
    assert_eq!(root.reserved(), 0);
    // A cap past half the broadcast's frame bytes (3.75 MB; the skip's lower
    // bound of the table) and below the table (it fits in 3.67 MB, not in
    // 3 MiB; measured 2026-11-07): the shared build is tried, does not fit, and
    // the tasks fall back (review minor of row 30c m5).
    let between = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)))
        .with_broadcast_limit(3 << 20);
    assert_eq!(
        sorted(run(&between, &plan, &worker, &root, 5).unwrap()),
        want
    );
    assert_eq!(between.broadcast_skips(), 0, "the build was not tried");
    assert_eq!(between.broadcast_fallbacks(), 1, "the shared build fit");
    assert!(between.task_counter("broadcast_fallback") > 0);
    assert_eq!(between.task_counter("broadcast_skipped"), 0);
    assert_eq!(root.reserved(), 0);
}

/// The fallback's own build spills when the query's memory is short: the
/// shared build does not fit, the task's own build of the broadcast then
/// runs under a query pool smaller than the table, spills, and the rows
/// still match (Fable review m2 of row 30c). One task (no dealt splits):
/// several own builds at once under a small pool hit the arbitration
/// finding named at [`SMALL_POOL`].
#[test]
fn a_fallback_build_spills_under_a_small_query_pool() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let capped = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_broadcast_limit(256 << 10);
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let worker =
        WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "1g")
        .unwrap();
    let sql = "SELECT o_orderpriority, count(*), sum(l_quantity), max(o_comment) \
               FROM lineitem JOIN orders ON l_orderkey = o_orderkey GROUP BY o_orderpriority";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let roomy: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let want = sorted(run(&plain, &plan, &worker, &roomy, 1).unwrap());
    let small: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(SMALL_POOL),
        ..MemoryConfig::default()
    });
    let got = sorted(run(&capped, &plan, &worker, &small, 2).unwrap());
    assert_eq!(got, want);
    assert_eq!(capped.broadcast_fallbacks() + capped.broadcast_skips(), 1);
    assert_eq!(capped.task_counter("broadcast_fallback"), 1);
    // The join build spilled (their counter), not only other operators.
    assert!(
        capped.task_counter("spilled_partitions") > 0,
        "no task's own build spilled:\n{plan}"
    );
    assert!(capped.task_spill_bytes() > 0);
    assert_eq!(small.reserved(), 0, "memory still held after a fallback");
}

/// A broadcast hash join under a partial aggregate, four drivers, query
/// pools from "the build spills" to "everything fits": each pool size works.
/// The table stays in memory from about 5 MiB, and the four aggregates each
/// reserve a batch's worst case (~790 KB) and give most of it back. A
/// driver refused while the others hold grants for their retries waits for
/// those retries rather than failing (6 MiB failed 6/8 before; ADR 0007
/// update 2026-11-06). A batch whose worst case is refused is applied in
/// slices (5 MiB failed ~1/50 before).
#[test]
fn a_join_and_aggregate_run_in_pools_between_spilling_and_fitting() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let runner = QueryRunner::new(Arc::clone(&executor) as _);
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let worker =
        WorkerContext::new(Arc::clone(&tpch.tables) as _).with_spill(spill.scope().unwrap());
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "1g")
        .unwrap();
    let sql = "SELECT o_orderpriority, count(*), sum(l_quantity), max(o_comment) \
               FROM lineitem JOIN orders ON l_orderkey = o_orderkey GROUP BY o_orderpriority";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let roomy: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let want = sorted(run(&runner, &plan, &worker, &roomy, 0).unwrap());
    let mut id = 1;
    for mib in [3, 4, 5, 6, 8] {
        for _ in 0..4 {
            let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
                limit: Some(mib << 20),
                ..MemoryConfig::default()
            });
            let got = run(&runner, &plan, &worker, &pool, id)
                .unwrap_or_else(|e| panic!("{mib} MiB, run {id}: {e}"));
            assert_eq!(sorted(got), want, "{mib} MiB");
            assert_eq!(pool.reserved(), 0, "{mib} MiB: memory still held");
            id += 1;
        }
    }
}

/// Rows of `lineitem` grouped by `l_returnflag` (a hash exchange), observed
/// below the exchange as `m`.
fn observed_group_by(tpch: &Tpch) -> PhysicalPlan {
    let observed = LogicalPlan::new(PlanNode::CollectMetrics {
        input: Arc::new(LogicalPlan::table(["lineitem"])),
        name: "m".to_owned(),
        metrics: vec![Arc::new(
            Expr::function("count", vec![Expr::column(["l_orderkey"])]).alias("n"),
        )],
    });
    let logical = observed.aggregate(
        vec![Expr::column(["l_returnflag"])],
        vec![
            Expr::column(["l_returnflag"]),
            Expr::function("count", vec![Expr::column(["l_orderkey"])]).alias("c"),
        ],
    );
    let plan = Plan::try_new(logical).unwrap();
    let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &tpch.ctx))
        .unwrap()
        .plan;
    let cx = PlanningContext::new(Arc::clone(&tpch.tables) as _, Arc::clone(&tpch.config));
    DefaultPlanner.plan(&plan, &cx).unwrap()
}

#[test]
fn an_observation_below_an_exchange_reaches_the_query() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4).unwrap();
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let plan = observed_group_by(&tpch);
    let query = QueryContext::new(
        QueryId(9),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child("q9", None),
    );
    let grouped: i64 = rt.block_on(async {
        let mut stream = stages
            .submit(plan.clone(), worker.clone(), Arc::clone(&query))
            .await
            .unwrap();
        let mut total = 0;
        while let Some(b) = stream.next().await {
            let batch = b.unwrap().into_parts().0;
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            total += counts.iter().flatten().sum::<i64>();
        }
        query.finished().await;
        total
    });
    assert!(grouped > 0);
    let observed = query.observed().unwrap();
    let m = observed
        .get("m")
        .expect("the observation reached the query");
    let n = m
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(n, grouped);
}

/// A residual bound (design P3-0.3.1 D2) collected by the build exchange in
/// an earlier stage is a bound over the residual's build column, not over
/// the equality key: `l_suppkey > o_custkey` bounds `l_suppkey` by
/// `min(o_custkey)`. Over the key it would be `min(o_orderkey)`, above
/// every `l_suppkey` of these orders, and drop matching rows.
#[test]
fn a_residual_bound_crossing_stages_bounds_its_own_column() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let split = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let mut config = Config::clone(&tpch.config);
    config
        .set("spark.sql.autoBroadcastJoinThreshold", "-1")
        .unwrap();
    let mut off = config.clone();
    off.set("krishiv.runtimeFilter.enabled", "false").unwrap();
    let sql = "SELECT l_orderkey, l_linenumber, l_suppkey, o_custkey FROM lineitem JOIN orders \
               ON l_orderkey = o_orderkey AND l_suppkey > o_custkey \
               WHERE o_orderkey > 1000 AND o_orderdate >= DATE '1998-01-01'";
    let plan = tpch.plan_sql(sql, Arc::new(config)).unwrap();
    let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker).unwrap();
    let stages = fragment(&plan, &schemas).unwrap();
    let bounds: usize = stages
        .iter()
        .map(|s| match s.plan.root() {
            krishiv_exec::physical::PhysNode::Exchange(e) => e
                .filters
                .iter()
                .filter(|f| f.options.side != krishiv_io::RangeSide::Both)
                .count(),
            _ => 0,
        })
        .sum();
    assert!(bounds > 0, "no residual bound crosses stages:\n{plan}");
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let unfiltered = tpch.plan_sql(sql, Arc::new(off)).unwrap();
    let want = sorted(run(&plain, &unfiltered, &worker, &root, 1).unwrap());
    assert!(!want.is_empty());
    let got = sorted(run(&split, &plan, &worker, &root, 2).unwrap());
    assert_eq!(got, want);
    assert_eq!(root.reserved(), 0);
}

/// `plan` (several map tasks and an exchange) through `stages` with a read budget of `limit`
/// bytes that cancels the query with `KRISHIV_QUERY_SCAN_LIMIT`, as the session's
/// `krishiv.query.maxScanBytes` does: the outcome and the bytes the budget was charged.
fn scan_limited(
    stages: &StageRunner,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    root: &Arc<dyn MemoryPool>,
    (id, limit): (u64, u64),
) -> (Result<usize, KrishivError>, u64) {
    let query = QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        root.child(&format!("q{id}"), None),
    );
    let weak = Arc::downgrade(&query);
    let budget = krishiv_io::ReadBudget::new(
        limit,
        Box::new(move |read| {
            if let Some(q) = weak.upgrade() {
                q.cancel_with(
                    krishiv_common::error::KrishivQueryScanLimit {
                        query_id: id.to_string(),
                        bytes_read: read.to_string(),
                        limit: limit.to_string(),
                        setting: "krishiv.query.maxScanBytes".to_owned(),
                        advice: String::new(),
                    }
                    .into(),
                );
            }
        }),
    );
    assert!(query.set_read_budget(Arc::clone(&budget)));
    let outcome = submit_and_drain(stages, plan, worker, &query, || {});
    (outcome, budget.used())
}

/// A staged query's map tasks charge the query's read budget: unlimited, it holds the bytes the
/// tasks read; at a quarter of that, the query ends with `KRISHIV_QUERY_SCAN_LIMIT` (before, the
/// tasks' scans charged nothing and a staged query read past `krishiv.query.maxScanBytes`).
#[test]
fn a_staged_query_charges_its_map_tasks_reads_to_the_scan_limit() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    // Q1: an aggregate over `lineitem`, so an exchange and more than one map task.
    let plan = tpch.plan(1).unwrap();

    let (all, read) = scan_limited(&stages, &plan, &worker, &root, (11, u64::MAX));
    // TPC-H Q1 groups by (l_returnflag, l_linestatus): the four groups A/F, N/F, N/O and R/F.
    assert_eq!(all.unwrap(), 4, "Q1 returns its four groups");
    assert!(read > 0, "the map tasks' scans charged nothing");

    let limit = read / 4;
    let (limited, charged) = scan_limited(&stages, &plan, &worker, &root, (12, limit));
    let e = limited.unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    assert!(
        charged > limit,
        "{charged} bytes against a limit of {limit}"
    );
    assert_eq!(root.reserved(), 0);
}

/// A staged query's map tasks run on the query's cores (`krishiv.query.maxCores`), not on cores of
/// their own: while another part of the query keeps its only one, no task ends.
#[test]
fn the_map_tasks_of_a_staged_query_run_within_its_core_limit() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let plan = tpch.plan(1).unwrap();
    let context = |id| {
        let config = ExecConfig {
            max_cores: Some(1),
            ..ExecConfig::default()
        };
        let pool = root.child(&format!("q{id}"), None);
        QueryContext::new(QueryId(id), WorkloadClass::Interactive, config, pool)
    };
    let query = context(21);
    let cores = Arc::clone(query.core_budget().unwrap());
    // The other part: its breaker keeps the core in a blocking call until the gate opens.
    let part = context(22);
    assert!(part.set_core_budget(Arc::clone(&cores)));
    let gate = BlockingGate::new();
    let holds = Break(
        Arc::new(Scan(RangeSource::new(1))),
        Buffer::with_finalize_gate(Arc::clone(&gate)),
        false,
    );
    let runner = QueryRunner::new(executor);
    let mut held = rt
        .block_on(runner.execute(Arc::new(holds), Arc::clone(&part)))
        .unwrap();
    // Whether `ready` came true, within a minute.
    let wait = |ready: &dyn Fn() -> bool| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !ready() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        ready()
    };
    assert!(wait(&|| gate.reached()), "{:?}", part.error());
    assert_eq!(cores.waiting(), 0, "the part itself waits for its call");
    std::thread::scope(|scope| {
        let staged = scope.spawn(|| submit_and_drain(&stages, &plan, &worker, &query, || {}));
        // The query's own context runs only the last stage, after every map task. So while no
        // task has ended, what waits for the core is a task; on cores of their own none would.
        let waited = wait(&|| cores.waiting() > 0 || staged.is_finished());
        let ended = stages.task_counter("groups");
        // Before any assertion, so a failure does not leave the call waiting.
        gate.open();
        let rows = staged.join().unwrap().unwrap();
        assert!(waited, "no map task tried to run");
        assert_eq!(ended, 0, "a map task ended without the query's core");
        assert_eq!(rows, 4);
    });
    assert!(
        stages.task_counter("groups") > 0,
        "the map tasks count their groups"
    );
    while let Some(b) = rt.block_on(held.next()) {
        b.unwrap();
    }
    rt.block_on(part.finished());
    drop(held);
    assert_eq!(root.reserved(), 0);
}

/// The schemas the planner writes into the plan (T176 unit 1 review m4)
/// are the ones instantiation builds: the fragmenter takes them instead
/// of instantiating the plan, and an exchange read refuses other columns.
#[test]
fn the_planners_exchange_schemas_are_the_instantiated_ones() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let mut partitioned = Config::clone(&tpch.config);
    partitioned
        .set("spark.sql.autoBroadcastJoinThreshold", "-1")
        .unwrap();
    let partitioned = Arc::new(partitioned);
    for q in 1..=22 {
        for plan in [
            tpch.plan(q).unwrap(),
            tpch.plan_sql(
                &std::fs::read_to_string(repo().join(format!("bench/queries/tpch/q{q:02}.sql")))
                    .unwrap(),
                Arc::clone(&partitioned),
            )
            .unwrap(),
        ] {
            let planned = krishiv_scheduler::plan_data_schemas(&plan)
                .unwrap_or_else(|| panic!("q{q:02}: an exchange without a schema"));
            let built = krishiv_exec::physical::plan_schemas(&plan, &worker).unwrap();
            assert_eq!(
                planned.exchanges.keys().collect::<Vec<_>>(),
                built.exchanges.keys().collect::<Vec<_>>(),
                "q{q:02}"
            );
            for (id, schema) in &planned.exchanges {
                assert_eq!(
                    schema.fields(),
                    built.exchanges[id].fields(),
                    "q{q:02} exchange {}",
                    id.0
                );
            }
            for (id, schema) in &planned.nested_loop_probes {
                assert_eq!(
                    schema.fields(),
                    built.nested_loop_probes[id].fields(),
                    "q{q:02} nested loop over {}",
                    id.0
                );
            }
        }
    }
}

/// A full outer join on an inequality plans a nested loop over a broadcast
/// build, with the probe columns in the plan: the stages split it from
/// the plan's own schemas (no instantiation) and return one worker's rows.
#[test]
fn a_planned_full_outer_nested_loop_splits_from_the_plans_schemas() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let tpch = tpch(&rt);
    let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
    let plain = QueryRunner::new(Arc::clone(&executor) as _);
    let stages = StageRunner::new(Arc::clone(&executor) as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpch.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let worker = WorkerContext::new(Arc::clone(&tpch.tables) as _);
    let sql = "SELECT o_orderkey, r_name FROM orders FULL OUTER JOIN region \
               ON o_orderkey < r_regionkey";
    let plan = tpch.plan_sql(sql, Arc::clone(&tpch.config)).unwrap();
    let mut planned = krishiv_scheduler::plan_data_schemas(&plan).unwrap();
    let built = krishiv_exec::physical::plan_schemas(&plan, &worker).unwrap();
    assert_eq!(
        planned.nested_loop_probes.keys().collect::<Vec<_>>(),
        built.nested_loop_probes.keys().collect::<Vec<_>>()
    );
    assert_eq!(planned.nested_loop_probes.len(), 1, "{plan}");
    for (id, schema) in &planned.nested_loop_probes {
        assert_eq!(schema.fields(), built.nested_loop_probes[id].fields());
    }
    let split = krishiv_scheduler::split_nested_loops(&plan, &mut planned).unwrap();
    assert_ne!(split, plan, "the join was not split");
    let mut want = run(&plain, &plan, &worker, &root, 1).unwrap();
    let mut got = run(&stages, &plan, &worker, &root, 2).unwrap();
    want.sort();
    got.sort();
    // Orders 1-3 match regions above them; regions 0 and 1 match none.
    assert!(want.len() > 1000);
    assert_eq!(got, want);
    assert_eq!(root.reserved(), 0);
}
