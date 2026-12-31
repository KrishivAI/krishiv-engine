// SPDX-License-Identifier: Apache-2.0
//! The TPC-DS queries that name a `WITH` table, timed as stages of 4 tasks
//! on 4 threads. Ignored: it needs generated data and an optimized build.
//!
//! `KRISHIV_TPCDS_DATA=<dir of <table>.parquet> cargo test --release
//! -p krishiv-scheduler --test tpcds_ctes -- --ignored --nocapture` prints
//! one line per query: name, rows, tasks, and the milliseconds of each run.
//! `KRISHIV_TPCDS_QUERY=47` runs one query, `KRISHIV_TPCDS_RUNS` sets the
//! timed runs (3, after one untimed).

#![expect(
    clippy::unwrap_used,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysicalPlan, SplitFileRef, WorkerContext};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTables, PhysicalPlanner, PlanningContext, ProviderStatistics,
};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, Scheduler, TokioExecutor, WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, MetadataNeeds, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, TreePool};
use krishiv_plan::Plan;
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    AnalysisContext, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_scheduler::{StageRunner, TableDealer};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;

struct Tpcds {
    ctx: AnalysisContext,
    tables: Arc<MemoryTables>,
    config: Arc<Config>,
    /// Each table's files, for dealing scans to tasks.
    files: BTreeMap<String, Vec<SplitFileRef>>,
}

/// The `<table>.parquet` files of `dir`, by table name.
fn tables_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .map(|p| p.file_stem().unwrap().to_str().unwrap().to_owned())
        .collect();
    names.sort();
    names
}

fn dealer(files: &BTreeMap<String, Vec<SplitFileRef>>) -> TableDealer {
    TableDealer::new(
        files.clone(),
        SplitConfig {
            max_partition_bytes: 16 << 20,
            open_cost_in_bytes: 4 << 20,
            min_partition_num: 1,
            max_partition_num: None,
        },
    )
}

fn tpcds(rt: &tokio::runtime::Runtime, dir: &Path) -> Tpcds {
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap());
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
    for t in tables_in(dir) {
        let t = t.as_str();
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
    Tpcds {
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

impl Tpcds {
    fn plan(&self, text: &str) -> Result<PhysicalPlan, KrishivError> {
        let plan =
            krishiv_sql::parse_and_lower(text, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .map_err(KrishivError::from)?;
        let plan: Plan = block_on(DefaultAnalyzer.analyze(&plan, &self.ctx))?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::clone(&self.config));
        DefaultPlanner.plan(&plan, &cx)
    }
}

/// Runs `plan` to its end; the rows it returned.
fn run(
    runner: &StageRunner,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    rt: &tokio::runtime::Runtime,
) -> Result<usize, KrishivError> {
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool.child("q", None),
    );
    rt.block_on(async {
        let mut stream = runner
            .submit(plan.clone(), worker.clone(), Arc::clone(&query))
            .await?;
        let mut rows = 0;
        while let Some(b) = stream.next().await {
            rows += b?.into_parts().0.num_rows();
        }
        query.finished().await;
        Ok(rows)
    })
}

fn setting(name: &str) -> Option<usize> {
    std::env::var(name).ok().map(|v| v.parse().unwrap())
}

#[test]
#[ignore = "a measurement: needs TPC-DS data and an optimized build"]
fn tpcds_queries_with_a_with_clause() {
    let data = PathBuf::from(std::env::var("KRISHIV_TPCDS_DATA").unwrap());
    let runs = setting("KRISHIV_TPCDS_RUNS").unwrap_or(3);
    let only = setting("KRISHIV_TPCDS_QUERY");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let tpcds = tpcds(&rt, &data);
    let executor = TokioExecutor::new(&ExecutorConfig {
        compute_threads: 4,
        blocking_threads: 4,
        ..ExecutorConfig::default()
    })
    .unwrap();
    let runner = StageRunner::new(executor as _, 4)
        .unwrap()
        .with_splits(Arc::new(dealer(&tpcds.files)));
    let root: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let dir = tempfile::tempdir().unwrap();
    let spill = SpillManager::open(&SpillConfig {
        dir: dir.path().join("spill"),
        ..SpillConfig::default()
    })
    .unwrap();
    let queries = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../bench/queries/tpcds");
    let mut failed = Vec::new();
    for q in 1..=99 {
        if only.is_some_and(|o| o != q) {
            continue;
        }
        let text = std::fs::read_to_string(queries.join(format!("q{q:02}.sql"))).unwrap();
        if !text.trim_start().to_ascii_lowercase().starts_with("with") {
            continue;
        }
        let timed = || -> Result<(usize, u64, Vec<u128>), KrishivError> {
            let plan = tpcds.plan(&text)?;
            let (mut rows, mut ms) = (0, Vec::new());
            let before = runner.tasks_run();
            for _ in 0..=runs {
                let worker =
                    WorkerContext::new(Arc::clone(&tpcds.tables) as _).with_spill(spill.scope()?);
                let start = Instant::now();
                rows = run(&runner, &plan, &worker, &root, &rt)?;
                ms.push(start.elapsed().as_millis());
            }
            let tasks = (runner.tasks_run() - before) / ms.len() as u64;
            Ok((rows, tasks, ms.split_off(1)))
        };
        match timed() {
            Ok((rows, tasks, ms)) => println!("q{q:02} rows={rows} tasks={tasks} ms={ms:?}"),
            Err(e) => failed.push(format!("q{q:02}: {e}")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
