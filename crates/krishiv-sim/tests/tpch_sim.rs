// SPDX-License-Identifier: Apache-2.0
//! The 22 TPC-H queries on a simulated cluster of two workers (design
//! P2-T176 unit 2): the same rows as one worker, the same trace from the
//! same seed, and the same rows when a map task is killed and rerun (I10).
//! The coordinator deals the scans' file splits over the tasks, so each
//! table is read once across the workers (P2-T178), and each worker builds
//! a broadcast join's table once for its tasks (P2-T177 unit 3).
//!
//! The data is the SF 0.01 Parquet fixture of the planner tests, or the
//! directory `KRISHIV_SIM_TPCH_DIR` names (the SF 0.1 CI job generates it
//! with `tests/scripts/gen_tpch_parquet.py`). Every host opens its own
//! tables over one shared in-memory object store: the only thing hosts
//! share besides simulated TCP.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash as _, Hasher as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Array as _, Int64Array, RecordBatch, StringViewArray};
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysicalPlan, SpillScopes, SplitFileRef, WorkerContext, WritePlan};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTables, PhysicalPlanner, PlanningContext, ProviderStatistics,
};
use krishiv_exec::{
    ExecConfig, Executor, QueryContext, QueryId, QueryRunner, Scheduler, TokioClock, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    DirectoryWrite, FileStatistics, FormatRegistry, IoContext, Precision, SaveMode, WrittenFileInfo,
};
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, IoConfig, IoScheduler, MetadataNeeds, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillScope, TreePool};
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{
    AnalysisContext, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Plan, SourceId};
use krishiv_scheduler::TableDealer;
use krishiv_sim::{ClusterConfig, Coordinator, Fault, HostSetup, SimConfig, simulate};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;

/// The TPC-H tables, then `vt`: the generated vectors of the top-k scenario (`vt_parquet`).
const TABLES: [&str; 9] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier", "vt",
];

/// Vectors in `vt`, and their dimension: about 1 MB of floats, so a scan deals as several splits.
const VT_ROWS: i32 = 4000;
const VT_DIM: usize = 64;

/// The `vt` table as Parquet: `id INT`, `v ARRAY<FLOAT>` with every 97th vector NULL, in row groups of 500.
fn vt_parquet() -> Vec<u8> {
    use arrow_array::builder::{Float32Builder, ListBuilder};
    use arrow_array::{ArrayRef, Int32Array};
    let field = Arc::new(arrow_schema::Field::new(
        "element",
        arrow_schema::DataType::Float32,
        true,
    ));
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(Arc::clone(&field));
    for i in 0..VT_ROWS {
        if i % 97 == 5 {
            vectors.append(false);
            continue;
        }
        // splitmix64 over the row, as the session tests' fixtures do.
        let mut state = u64::try_from(i).unwrap() * 2 + 100;
        for _ in 0..VT_DIM {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            vectors
                .values()
                .append_value(((z >> 40) as f32) / 8_388_608.0 - 1.0);
        }
        vectors.append(true);
    }
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
        arrow_schema::Field::new("v", arrow_schema::DataType::List(field), true),
    ]));
    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..VT_ROWS));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![ids, Arc::new(vectors.finish())]).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(500))
        .build();
    let mut out = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    out
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn data_dir() -> PathBuf {
    std::env::var_os("KRISHIV_SIM_TPCH_DIR").map_or_else(
        || repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet"),
        PathBuf::from,
    )
}

/// The TPC-H tables as one in-memory object store, the cluster's shared
/// storage.
fn store() -> Arc<dyn ObjectStore> {
    let store = InMemory::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for t in TABLES {
        let bytes = if t == "vt" {
            vt_parquet()
        } else {
            std::fs::read(data_dir().join(format!("{t}.parquet"))).unwrap()
        };
        let path = object_store::path::Path::from(format!("{t}.parquet").as_str());
        rt.block_on(object_store::ObjectStoreExt::put(
            &store,
            &path,
            bytes.into(),
        ))
        .unwrap();
    }
    Arc::new(store)
}

fn config() -> Config {
    let mut config = Config::new();
    config.set("spark.sql.ansi.enabled", "true").unwrap();
    config
}

/// One host's TPC-H tables and catalog, opened over `store`.
struct Tpch {
    ctx: AnalysisContext,
    tables: Arc<MemoryTables>,
    config: Arc<Config>,
    /// Each table's files, for dealing scans to tasks.
    files: BTreeMap<String, Vec<SplitFileRef>>,
    /// The host's I/O over the shared store (`memory://`).
    io: IoContext,
}

async fn open(store: Arc<dyn ObjectStore>) -> Result<Tpch, KrishivError> {
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("memory://");
    sched.register_store(id.clone(), Arc::clone(&store));
    let io = sched.context();
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let options = FormatOptions::defaults(ParquetFormat.options());
    let config = config();
    let mut catalog = MemoryCatalog::new("spark_catalog");
    let mut tables = MemoryTables::new();
    let mut listed = BTreeMap::new();
    for t in TABLES {
        let path = object_store::path::Path::from(format!("{t}.parquet").as_str());
        let meta = object_store::ObjectStoreExt::head(store.as_ref(), &path)
            .await
            .unwrap();
        let files = vec![FileRef::from_meta(id.clone(), &meta)];
        listed.insert(
            format!("spark_catalog.default.{t}"),
            files.iter().map(SplitFileRef::from_file_ref).collect(),
        );
        let file_schema = io
            .read_metadata(
                format.as_ref(),
                &files[0],
                MetadataNeeds::default(),
                &options,
            )
            .await?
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
        let table = FileTable::open(
            Arc::clone(&format),
            io.clone(),
            Arc::new(arrow_schema::Schema::new(fields)),
            files,
            options.clone(),
            &config,
            12,
        )
        .await?;
        tables = tables.with_table(&["spark_catalog", "default", t], Arc::new(table));
    }
    Ok(Tpch {
        ctx: context(
            catalog,
            ResolutionConf {
                ansi: true,
                time_type: true,
                ..ResolutionConf::default()
            },
        ),
        tables: Arc::new(tables),
        config: Arc::new(config),
        files: listed,
        io,
    })
}

impl Tpch {
    async fn plan(&self, q: usize) -> Result<PhysicalPlan, KrishivError> {
        let text = std::fs::read_to_string(repo().join(format!("bench/queries/tpch/q{q:02}.sql")))
            .unwrap();
        self.plan_sql(&text).await
    }

    async fn plan_sql(&self, text: &str) -> Result<PhysicalPlan, KrishivError> {
        self.plan_sql_with(text, Arc::clone(&self.config)).await
    }

    /// As `plan_sql`, with the optimizer's UDF folding on (`optimize_with_udfs`), which is where a `vector_*`
    /// call's `array(literals)` argument folds to one array literal.
    async fn plan_sql_folded(&self, text: &str) -> Result<PhysicalPlan, KrishivError> {
        let plan =
            krishiv_sql::parse_and_lower(text, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .map_err(KrishivError::from)?;
        let plan: Plan = DefaultAnalyzer.analyze(&plan, &self.ctx).await?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let udfs = krishiv_udf_sdk::UdfLibrary::new();
        let plan = krishiv_optimizer::optimize_with_udfs(&plan, &stats, &udfs, &self.config)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::clone(&self.config));
        DefaultPlanner.plan(&plan, &cx)
    }

    async fn plan_sql_with(
        &self,
        text: &str,
        config: Arc<Config>,
    ) -> Result<PhysicalPlan, KrishivError> {
        // `ASOF JOIN` is a word of the session's SQL only when its flag is on.
        let options = krishiv_sql::ParserOptions {
            asof_join: true,
            ..krishiv_sql::ParserOptions::default()
        };
        let plan = krishiv_sql::parse_and_lower(text, &options, SourceId(0))
            .map_err(KrishivError::from)?;
        let plan: Plan = DefaultAnalyzer.analyze(&plan, &self.ctx).await?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, config);
        DefaultPlanner.plan(&plan, &cx)
    }
}

impl Tpch {
    /// As `plan_sql_with`, for a cluster whose workers read only `reader`'s
    /// plan features: on `masked_config` of `config`, optimized on that
    /// configuration as a session's optimizer is.
    async fn plan_sql_for(
        &self,
        text: &str,
        config: &Config,
        reader: &krishiv_plan_codec::ReaderFeatures,
    ) -> Result<PhysicalPlan, KrishivError> {
        let config = Arc::new(krishiv_plan_codec::masked_config(config, reader)?);
        let plan =
            krishiv_sql::parse_and_lower(text, &krishiv_sql::ParserOptions::default(), SourceId(0))
                .map_err(KrishivError::from)?;
        let plan: Plan = DefaultAnalyzer.analyze(&plan, &self.ctx).await?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        // As a session optimizes: the switches (eager aggregation among them) read from `config`.
        let udfs = krishiv_udf_sdk::UdfLibrary::new();
        let plan = krishiv_optimizer::optimize_with_udfs(&plan, &stats, &udfs, &config)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, config);
        DefaultPlanner.plan(&plan, &cx)
    }
}

/// A rolling upgrade: worker 1 reads only the semantic plan features.
struct Older(Arc<dyn ObjectStore>);

impl HostSetup for Older {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        Setup(Arc::clone(&self.0)).worker()
    }

    fn reader_features(&self, host: usize) -> krishiv_plan_codec::ReaderFeatures {
        use krishiv_plan_codec::{Feature, FeatureKind, ReaderFeatures};
        if host == 1 {
            ReaderFeatures::only(
                Feature::ALL
                    .iter()
                    .copied()
                    .filter(|f| f.kind() == FeatureKind::Semantic),
            )
        } else {
            ReaderFeatures::all()
        }
    }
}

/// Each host opens its own tables over the shared store.
struct Setup(Arc<dyn ObjectStore>);

/// One `HostSetup::released` call: host, job, builds, fallbacks.
type Released = (usize, u64, usize, usize);

/// `Setup` that also keeps, per released job and host, the broadcast
/// builds the host started and how many fell back to per-task tables.
struct Counting {
    store: Arc<dyn ObjectStore>,
    released: Arc<Mutex<Vec<Released>>>,
}

impl HostSetup for Counting {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        Setup(Arc::clone(&self.store)).worker()
    }

    fn released(&self, host: usize, job: u64, builds: usize, fallbacks: usize) {
        self.released
            .lock()
            .unwrap()
            .push((host, job, builds, fallbacks));
    }
}

/// `Setup` that also keeps the attempt the drivers of each started map task see.
struct Attempts {
    store: Arc<dyn ObjectStore>,
    seen: Arc<Mutex<Vec<u32>>>,
}

impl HostSetup for Attempts {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        Setup(Arc::clone(&self.store)).worker()
    }

    fn starting(&self, _host: usize, query: &Arc<QueryContext>) {
        self.seen.lock().unwrap().push(query.attempt());
    }
}

impl HostSetup for Setup {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        let store = Arc::clone(&self.0);
        Box::pin(async move {
            let tpch = open(store).await?;
            // Writes go to the shared store through the host's own I/O.
            Ok(WorkerContext::new(tpch.tables as _)
                .with_io(tpch.io)
                .with_formats(Arc::new(FormatRegistry::with_defaults()))
                .with_config(tpch.config))
        })
    }
}

/// Deals the scans of `tpch`'s tables over a stage's tasks in splits of
/// `bytes`.
fn dealer(tpch: &Tpch, bytes: u64) -> Arc<TableDealer> {
    Arc::new(TableDealer::new(
        tpch.files.clone(),
        SplitConfig {
            max_partition_bytes: bytes,
            open_cost_in_bytes: 0,
            min_partition_num: 1,
            max_partition_num: None,
        },
    ))
}

/// `plan`'s batches through `scheduler`.
async fn batches(
    seed: u64,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let query = QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig {
            seed: Some(seed),
            ..ExecConfig::default()
        },
        pool.child(&format!("q{id}"), None),
    );
    let mut stream = scheduler
        .submit(plan.clone(), worker.clone(), Arc::clone(&query))
        .await?;
    let mut out = Vec::new();
    while let Some(b) = stream.next().await {
        out.push(b?.into_parts().0);
    }
    drop(stream);
    query.finished().await;
    Ok(out)
}

/// `plan`'s rows through `scheduler`, as text, sorted.
async fn rows(
    seed: u64,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
) -> Result<Vec<String>, KrishivError> {
    let config = ExecConfig {
        seed: Some(seed),
        ..ExecConfig::default()
    };
    rows_with(config, scheduler, plan, worker, pool, id).await
}

/// `plan`'s rows through `scheduler`, as text, in the order the query emits them (a top-k's order is its result).
async fn ordered_rows(
    seed: u64,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
) -> Result<Vec<String>, KrishivError> {
    let config = ExecConfig {
        seed: Some(seed),
        ..ExecConfig::default()
    };
    rows_in_order(config, scheduler, plan, worker, pool, id, false).await
}

/// `plan`'s rows through `scheduler` under `config`, as text, sorted.
async fn rows_with(
    config: ExecConfig,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
) -> Result<Vec<String>, KrishivError> {
    rows_in_order(config, scheduler, plan, worker, pool, id, true).await
}

/// `rows_with`, sorting the text only when `sort`.
async fn rows_in_order(
    config: ExecConfig,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    id: u64,
    sort: bool,
) -> Result<Vec<String>, KrishivError> {
    let query = QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        config,
        pool.child(&format!("q{id}"), None),
    );
    let mut stream = scheduler
        .submit(plan.clone(), worker.clone(), Arc::clone(&query))
        .await?;
    let mut out = Vec::new();
    while let Some(b) = stream.next().await {
        let (batch, _) = b?.into_parts();
        for r in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| format!("{:?}", c.slice(r, 1)))
                .collect();
            out.push(cells.join(" | "));
        }
    }
    drop(stream);
    query.finished().await;
    if sort {
        out.sort();
    }
    Ok(out)
}

/// What one simulated run produced: per query, the cluster's rows and one
/// worker's, and the coordinator's trace.
struct Run {
    results: Vec<(usize, Vec<String>, Vec<String>)>,
    trace: Vec<String>,
}

fn run(seed: u64, queries: &[usize], fault: Option<Fault>) -> Run {
    run_on(seed, queries, fault, Setup)
}

/// As `run`, on hosts set up by `setup`.
fn run_on<H: HostSetup>(
    seed: u64,
    queries: &[usize],
    fault: Option<Fault>,
    setup: impl FnOnce(Arc<dyn ObjectStore>) -> H,
) -> Run {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(seed),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault,
    };
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let queries = queries.to_vec();
    let client_store = Arc::clone(&store);
    let trace = simulate(
        config,
        Arc::new(setup(store)),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            // Scans dealt over the workers in 256 KiB splits (P2-T178): the
            // tasks' splits travel in their descriptors.
            coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            for (i, q) in queries.into_iter().enumerate() {
                let plan = tpch.plan(q).await?;
                let id = 2 * i as u64;
                let want = rows(seed, &plain, &plan, &worker, &pool, id).await?;
                let got = rows(seed, &coordinator, &plan, &worker, &pool, id + 1)
                    .await
                    .map_err(|e| {
                        KrishivError::from(krishiv_common::error::InternalError {
                            message: format!("q{q:02} on the cluster: {e}"),
                        })
                    })?;
                out.lock().unwrap().push((q, got, want));
            }
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    let results = std::mem::take(&mut *results.lock().unwrap());
    Run { results, trace }
}

fn assert_equal(run: &Run) {
    let mut failed = Vec::new();
    for (q, got, want) in &run.results {
        if got != want {
            failed.push(format!(
                "q{q:02}: {} rows vs {}\n  got  {:?}\n  want {:?}",
                got.len(),
                want.len(),
                got.first(),
                want.first()
            ));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

fn trace_hash(run: &Run) -> u64 {
    let mut h = DefaultHasher::new();
    run.trace.hash(&mut h);
    for (q, got, _) in &run.results {
        (q, got).hash(&mut h);
    }
    h.finish()
}

#[test]
fn tpch_on_two_workers_equals_one_worker() {
    let all: Vec<usize> = (1..=22).collect();
    let run = run(1, &all, None);
    assert_eq!(run.results.len(), 22);
    assert_equal(&run);
    // Not an empty match: nearly every query returns rows (at SF 0.01 a
    // selective one may return none).
    let with_rows = run
        .results
        .iter()
        .filter(|(_, got, _)| !got.is_empty())
        .count();
    assert!(with_rows >= 20, "{with_rows} queries returned rows");
    // Every query ran map tasks on both workers.
    for w in ["worker-0", "worker-1"] {
        assert!(
            run.trace.iter().any(|e| e.contains(w)),
            "{w}: {:?}",
            run.trace
        );
    }
}

/// Exact top-k vector search on two workers (design P3-T077, section 8.5): the partition-local top-k runs on both
/// workers over their dealt splits, the gather and final top-k on the client, and the rows equal one worker's.
#[test]
fn a_vector_top_k_on_two_workers_equals_one_worker() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(7),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let q: Vec<String> = (0..VT_DIM)
        .map(|i| format!("CAST({} AS FLOAT)", (i % 7) as f64 / 7.0 - 0.4))
        .collect();
    let q = format!("array({})", q.join(", "));
    let queries: Vec<String> = [
        ("vector_l2_distance", "ASC NULLS LAST"),
        ("vector_cosine_similarity", "DESC"),
        ("vector_inner_product", "DESC"),
    ]
    .iter()
    .flat_map(|(f, o)| {
        [1, 10, 100].map(|k| {
            format!("SELECT id, {f}(v, {q}) AS d FROM vt ORDER BY {f}(v, {q}) {o} LIMIT {k}")
        })
    })
    .collect();
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let client_store = Arc::clone(&store);
    let trace = simulate(
        config,
        Arc::new(Setup(store)),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            coordinator.deal_scans(dealer(&tpch, 64 << 10));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            for (i, sql) in queries.iter().enumerate() {
                let plan = tpch.plan_sql_folded(sql).await?;
                let id = 2 * i as u64;
                let want = ordered_rows(7, &plain, &plan, &worker, &pool, id).await?;
                let got = ordered_rows(7, &coordinator, &plan, &worker, &pool, id + 1).await?;
                out.lock().unwrap().push((sql.clone(), got, want));
            }
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let results = std::mem::take(&mut *results.lock().unwrap());
    assert_eq!(results.len(), 9);
    for (sql, got, want) in &results {
        let label = sql
            .rsplit(" ORDER BY ")
            .next()
            .map_or("", |t| t.rsplit(") ").next().unwrap_or(t));
        assert!(!want.is_empty(), "{label}: no rows");
        assert_eq!(got, want, "{label}");
    }
    for w in ["worker-0", "worker-1"] {
        assert!(trace.iter().any(|e| e.contains(w)), "{w}: {trace:?}");
    }
}

/// The 0.3 features on two workers give one worker's rows (D-G10): a keyed ASOF
/// join hash-partitioned on its keys, a keyless one gathered into one task,
/// `current_time` fixed when the query was planned, and the HLL and Theta
/// sketches merged from partial states. The sketches are compared by estimate:
/// the bytes of an HLL sketch follow the order its parts arrived in.
#[test]
fn asof_joins_current_time_and_sketches_on_two_workers_equal_one_worker() {
    // Each selects the match column, not the matched row: ties have one answer.
    const QUERIES: [(&str, &str); 6] = [
        (
            "keyed ASOF",
            "SELECT o.o_orderkey, l.l_shipdate FROM orders o ASOF JOIN lineitem l \
             MATCH_CONDITION (o.o_orderdate >= l.l_shipdate) ON o.o_custkey = l.l_suppkey",
        ),
        (
            "keyed LEFT ASOF",
            "SELECT o.o_orderkey, l.l_shipdate FROM orders o LEFT ASOF JOIN lineitem l \
             MATCH_CONDITION (o.o_orderdate >= l.l_shipdate) ON o.o_custkey = l.l_suppkey",
        ),
        (
            "keyless ASOF",
            "SELECT s.s_suppkey, c.c_acctbal FROM supplier s ASOF JOIN customer c \
             MATCH_CONDITION (s.s_acctbal >= c.c_acctbal)",
        ),
        (
            "current_time",
            // `t` is not a grouping key: the routing hash has no TIME.
            "SELECT o_orderpriority, min(t) AS first, max(t) AS last, count(*) AS n \
             FROM (SELECT o_orderpriority, current_time() AS t FROM orders) \
             GROUP BY o_orderpriority",
        ),
        (
            "HLL",
            "SELECT l_returnflag, hll_sketch_estimate(hll_sketch_agg(l_orderkey)) AS n \
             FROM lineitem GROUP BY l_returnflag",
        ),
        (
            "Theta",
            "SELECT l_returnflag, theta_sketch_estimate(theta_sketch_agg(l_orderkey)) AS n \
             FROM lineitem GROUP BY l_returnflag",
        ),
    ];
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(7),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let client_store = Arc::clone(&store);
    let trace = simulate(
        config,
        Arc::new(Setup(store)),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            coordinator.deal_scans(dealer(&tpch, 64 << 10));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            for (i, (label, sql)) in QUERIES.into_iter().enumerate() {
                let plan = tpch.plan_sql(sql).await?;
                let id = 2 * i as u64;
                let want = rows(7, &plain, &plan, &worker, &pool, id).await?;
                let got = rows(7, &coordinator, &plan, &worker, &pool, id + 1).await?;
                out.lock().unwrap().push((label, got, want));
            }
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let results = std::mem::take(&mut *results.lock().unwrap());
    assert_eq!(results.len(), QUERIES.len());
    for (label, got, want) in &results {
        assert!(!want.is_empty(), "{label}: no rows");
        assert_eq!(got, want, "{label}");
    }
    for job in 0..QUERIES.len() {
        // Every query ran on the cluster, not only in the root stage.
        let job = format!("job {job} ");
        assert!(trace.iter().any(|e| e.contains(&job)), "{job}: {trace:?}");
    }
    for w in ["worker-0", "worker-1"] {
        assert!(trace.iter().any(|e| e.contains(w)), "{w}: {trace:?}");
    }
}

#[test]
fn the_same_seed_gives_the_same_trace() {
    let queries = [3, 9, 18];
    let a = run(7, &queries, None);
    let b = run(7, &queries, None);
    assert_equal(&a);
    assert_eq!(a.trace, b.trace);
    assert_eq!(trace_hash(&a), trace_hash(&b));
}

#[test]
fn a_killed_map_task_reruns_with_the_same_rows() {
    let fault = Fault {
        map: 0,
        attempt: 0,
        after: 1,
    };
    let run = run(3, &[1, 3, 13, 18], Some(fault));
    assert_equal(&run);
    assert!(
        run.trace
            .iter()
            .any(|e| e.contains("attempt 0") && e.contains("failed: ")),
        "no task failed: {:?}",
        run.trace
    );
    assert!(
        run.trace
            .iter()
            .any(|e| e.contains("attempt 1") && e.ends_with("done"))
    );
}

/// A task's drivers see the attempt its descriptor carries (D-G3): the
/// rerun of a killed task is attempt 1, every other task attempt 0.
#[test]
fn a_rerun_task_sees_its_descriptors_attempt() {
    let fault = Fault {
        map: 0,
        attempt: 0,
        after: 1,
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    let run = run_on(3, &[1], Some(fault), move |store| Attempts {
        store,
        seen: log,
    });
    assert_equal(&run);
    let seen = seen.lock().unwrap().clone();
    for attempt in [0, 1] {
        // The trace has an event when an attempt is sent and one when it ends.
        let ended = run
            .trace
            .iter()
            .filter(|e| e.contains(&format!(" attempt {attempt} on ")))
            .filter(|e| e.ends_with(": done") || e.contains(": failed: "))
            .count();
        assert!(ended > 0, "no attempt {attempt}: {:?}", run.trace);
        let told = seen.iter().filter(|a| **a == attempt).count();
        assert_eq!(told, ended, "attempt {attempt}: {seen:?}");
    }
}

#[test]
fn an_unseeded_query_is_refused() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(5),
        workers: 2,
        partitions: 2,
        slots: 1,
        fault: None,
    };
    let client_store = Arc::clone(&store);
    let refused = simulate(
        config,
        Arc::new(Setup(store)),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            let plan = tpch.plan(6).await?;
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let query = QueryContext::new(
                QueryId(0),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                pool.child("q", None),
            );
            let err = coordinator
                .submit(plan, worker, query)
                .await
                .err()
                .map(|e| e.message().to_owned())
                .unwrap_or_default();
            assert!(err.contains("execution seed"), "{err}");
            Ok(())
        },
    );
    assert!(refused.is_ok(), "{refused:?}");
}

/// A file write dealt over two workers (design P2-T178 §7): every task
/// writes the files its partition names, Spark's names for the same task
/// partitions (`part-<partition %05d>-<job>-c000.snappy.parquet`, checked
/// on Spark 4.2.0: one file per task with rows, one job id), and one
/// commit from the gathered rows makes them a table with every row once.
#[test]
fn a_write_on_two_workers_names_files_by_task_and_commits_once() {
    let (names, _) = write_on_two_workers(None);
    check_spark_names(names);
}

/// A write task whose attempt fails after it wrote its files is rerun under
/// its own file names; the commit, told the coordinator retried a task,
/// sweeps the failed attempt's files, so the table holds every row once and
/// no data file the commit did not list.
#[test]
fn a_retried_write_task_commits_only_the_retry_files() {
    let fault = Fault {
        map: 0,
        attempt: 0,
        after: 0,
    };
    let (mut committed, mut listed) = write_on_two_workers(Some(fault));
    committed.sort();
    listed.retain(|p| !p.ends_with("/_SUCCESS"));
    listed.sort();
    assert_eq!(listed, committed);
}

/// Runs `SELECT ... FROM lineitem` into `memory://out` on two workers with
/// `fault`, checks every row is written once and `_SUCCESS` exists, and
/// returns the committed files and every object under `out/`.
fn write_on_two_workers(fault: Option<Fault>) -> (Vec<String>, Vec<String>) {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(11),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault,
    };
    let names = Arc::new(Mutex::new((Vec::new(), Vec::new())));
    let out = Arc::clone(&names);
    let client_store = Arc::clone(&store);
    simulate(
        config,
        Arc::new(Setup(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            coordinator.deal_scans(dealer(&tpch, 128 << 10));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let sql = "SELECT l_orderkey, l_linenumber, l_comment FROM lineitem";
            let plan = tpch.plan_sql(sql).await?;
            let schema = Arc::clone(plan.schema());
            let want = rows(11, &plain, &plan, &worker, &pool, 0).await?;
            let w = DirectoryWrite::begin(
                &tpch.io,
                StoreId::new("memory://"),
                StorePath::from("out"),
                SaveMode::ErrorIfExists,
                "job-sim",
                false,
            )
            .await?
            .unwrap();
            let write = plan.into_write(WritePlan {
                format: "parquet".to_owned(),
                options: BTreeMap::new(),
                store: "memory://".to_owned(),
                dir: "out".to_owned(),
                job_uuid: "job-sim".to_owned(),
                max_records_per_file: 0,
                target_file_bytes: 0,
                partition_by: Vec::new(),
                column_types: BTreeMap::new(),
                bucket: None,
            })?;
            let mut files = Vec::new();
            for b in batches(11, &coordinator, &write, &worker, &pool, 1).await? {
                let path = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let size = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let count = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..b.num_rows() {
                    let n = u64::try_from(count.value(r)).unwrap();
                    files.push(WrittenFileInfo {
                        path: StorePath::from(path.value(r)),
                        size: u64::try_from(size.value(r)).unwrap(),
                        rows: n,
                        statistics: FileStatistics::with_rows(Precision::Exact(n)),
                    });
                }
            }
            let options = FormatOptions::defaults(ParquetFormat.options());
            w.note_attempt(coordinator.max_attempt());
            if fault.is_some() {
                assert!(coordinator.max_attempt() > 0, "{:?}", coordinator.trace());
            }
            let committed = w
                .commit(&tpch.io, &ParquetFormat, schema, &options, files)
                .await?;
            let written: u64 = committed.iter().map(|f| f.rows).sum();
            assert_eq!(usize::try_from(written).unwrap(), want.len());
            // One commit: its marker, and the files it listed.
            let success = object_store::path::Path::from("out/_SUCCESS");
            object_store::ObjectStoreExt::head(client_store.as_ref(), &success)
                .await
                .unwrap();
            let prefix = object_store::path::Path::from("out");
            let listed: Vec<String> = client_store
                .list(Some(&prefix))
                .map(|m| m.unwrap().location.to_string())
                .collect()
                .await;
            *out.lock().unwrap() = (
                committed.iter().map(|f| f.path.to_string()).collect(),
                listed,
            );
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    std::mem::take(&mut *names.lock().unwrap())
}

/// Checks `names` are Spark's file names of a write with several tasks.
fn check_spark_names(mut names: Vec<String>) {
    names.sort();
    assert!(names.len() >= 2, "{names:?}");
    // Spark's `part-<task>-<job>-c<file>`: a task whose drivers each write
    // a file numbers them from c000 (how many depends on its splits).
    let mut files: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for n in &names {
        let (task, file) = n
            .strip_prefix("out/part-")
            .and_then(|r| r.strip_suffix(".snappy.parquet"))
            .and_then(|r| r.split_once("-job-sim-c"))
            .unwrap_or_else(|| panic!("not a Spark name: {n}"));
        assert_eq!((task.len(), file.len()), (5, 3), "{n}");
        files
            .entry(task.parse().unwrap())
            .or_default()
            .push(file.parse().unwrap());
    }
    assert!(files.len() >= 2, "files of one task only: {names:?}");
    for (task, mut numbers) in files {
        numbers.sort_unstable();
        let expected: Vec<u32> = (0..u32::try_from(numbers.len()).unwrap()).collect();
        assert_eq!(numbers, expected, "task {task}: {names:?}");
    }
}

/// A file changed between the coordinator's listing and a worker's read
/// fails the query with `KRISHIV_FILE_CHANGED_DURING_READ` instead of
/// mixing versions: the dealt splits carry the listed version.
#[test]
fn a_file_changed_after_listing_fails_the_read_on_a_worker() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(5),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let client_store = Arc::clone(&store);
    let outcome = Arc::new(Mutex::new(None));
    let out = Arc::clone(&outcome);
    simulate(
        config,
        Arc::new(Setup(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            coordinator.deal_scans(dealer(&tpch, 128 << 10));
            let plan = tpch
                .plan_sql("SELECT sum(l_quantity) FROM lineitem")
                .await?;
            // Rewritten after listing: same bytes, a new version.
            let path = object_store::path::Path::from("lineitem.parquet");
            let bytes = object_store::ObjectStoreExt::get(client_store.as_ref(), &path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            object_store::ObjectStoreExt::put(client_store.as_ref(), &path, bytes.into())
                .await
                .unwrap();
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let got = rows(5, &coordinator, &plan, &worker, &pool, 0).await;
            *out.lock().unwrap() = Some(got.map_err(|e| e.to_string()));
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let got = outcome.lock().unwrap().take().unwrap();
    let e = got.unwrap_err();
    assert!(e.contains("KRISHIV_FILE_CHANGED_DURING_READ"), "{e}");
}

/// A grouping key the routing hash cannot hash (an array) needs a hash
/// exchange no map task could route: the cut plan is refused with a clear
/// error before any task runs, never a failure mid-query on a worker.
#[test]
fn a_nested_grouping_key_is_refused_before_any_task_runs() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(5),
        workers: 2,
        partitions: 2,
        slots: 1,
        fault: None,
    };
    let client_store = Arc::clone(&store);
    let outcome = Arc::new(Mutex::new(None));
    let out = Arc::clone(&outcome);
    simulate(
        config,
        Arc::new(Setup(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            let plan = tpch
                .plan_sql("SELECT count(*) FROM nation GROUP BY array(n_regionkey)")
                .await?;
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let got = rows(5, &coordinator, &plan, &worker, &pool, 0).await;
            *out.lock().unwrap() = Some((got.map_err(|e| e.to_string()), coordinator.trace()));
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let (got, trace) = outcome.lock().unwrap().take().unwrap();
    let e = got.unwrap_err();
    assert!(e.contains("KRISHIV_UNSUPPORTED_FEATURE"), "{e}");
    assert!(
        e.contains("a hash exchange across stages on a key of type List"),
        "{e}"
    );
    assert!(trace.is_empty(), "no task ran: {trace:?}");
}

/// The retry case of design P2-T177 §7 across stages: a partitioned join
/// whose build stage collects the probe scan's filter in several tasks,
/// one of which is killed once and reruns. Only the committed attempt's
/// partial is merged (the coordinator takes the partials of the attempt
/// that succeeded), and the rows equal one worker's.
#[test]
fn a_rerun_build_task_gives_one_partial_and_the_same_rows() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(3),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: Some(Fault {
            map: 1,
            attempt: 0,
            after: 0,
        }),
    };
    let client_store = Arc::clone(&store);
    let results = Arc::new(Mutex::new(None));
    let out = Arc::clone(&results);
    let trace = simulate(
        config,
        Arc::new(Setup(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            coordinator.deal_scans(dealer(&tpch, 64 << 10));
            // Partitioned joins: no broadcast at this scale otherwise.
            let mut partitioned = Config::clone(&tpch.config);
            partitioned
                .set("spark.sql.autoBroadcastJoinThreshold", "-1")
                .unwrap();
            let sql = "SELECT l_orderkey, l_linenumber, o_orderdate FROM lineitem JOIN orders \
                       ON l_orderkey = o_orderkey WHERE o_orderdate < DATE '1992-03-01' \
                       AND o_orderpriority = '1-URGENT'";
            let plan = tpch.plan_sql_with(sql, Arc::new(partitioned)).await?;
            let schemas = krishiv_exec::physical::exchange_schemas(&plan, &worker)?;
            let collecting = krishiv_scheduler::fragment(&plan, &schemas)?
                .iter()
                .any(|s| {
                    matches!(s.plan.root(), krishiv_exec::physical::PhysNode::Exchange(e) if !e.filters.is_empty())
                });
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let want = rows(3, &plain, &plan, &worker, &pool, 0).await?;
            let got = rows(3, &coordinator, &plan, &worker, &pool, 1).await?;
            *out.lock().unwrap() = Some((collecting, got, want));
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let (collecting, got, want) = results.lock().unwrap().take().unwrap();
    assert!(collecting, "no filter crosses stages");
    assert!(!want.is_empty());
    assert_eq!(got, want);
    assert!(
        trace
            .iter()
            .any(|e| e.contains("task 1 attempt 0") && e.contains("failed")),
        "{trace:?}"
    );
}

/// A full outer nested loop whose probe comes from a hash exchange is split:
/// its local stage runs one task per partition and publishes the matched
/// build rows, one task emits the unmatched ones, and its rows on two
/// workers equal one worker's, the never-matched region once.
#[test]
fn a_split_full_outer_nested_loop_on_two_workers_equals_one_worker() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(5),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let client_store = Arc::clone(&store);
    let results = Arc::new(Mutex::new(None));
    let out = Arc::clone(&results);
    simulate(
        config,
        Arc::new(Setup(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            coordinator.deal_scans(dealer(&tpch, 64 << 10));
            // `GROUP BY` puts a hash exchange under the probe side.
            let sql = "SELECT n.n_name, r.r_name FROM \
                       (SELECT n_name, n_regionkey FROM nation GROUP BY n_name, n_regionkey) n \
                       FULL JOIN region r ON n.n_regionkey < r.r_regionkey";
            let plan = tpch.plan_sql(sql).await?;
            let mut schemas = match krishiv_scheduler::plan_data_schemas(&plan) {
                Some(s) => s,
                None => krishiv_exec::physical::plan_schemas(&plan, &worker)?,
            };
            let split = krishiv_scheduler::split_nested_loops(&plan, &mut schemas)?;
            let stages = krishiv_scheduler::fragment(&split, &schemas.exchanges)?;
            let tasks = krishiv_scheduler::stage_tasks(&stages, config.partitions, None)?;
            // Tasks of the join's local stages, then of the unmatched-rows ones.
            let count = |f: fn(&krishiv_exec::physical::PhysNode) -> bool| -> Vec<usize> {
                stages
                    .iter()
                    .zip(&tasks)
                    .filter(|(s, _)| f(s.plan.root()))
                    .map(|(_, t)| t.len())
                    .collect()
            };
            let shape = (count(full_outer_nested_loop), count(unmatched_build));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let want = rows(5, &plain, &plan, &worker, &pool, 0).await?;
            let got = rows(5, &coordinator, &plan, &worker, &pool, 1).await?;
            *out.lock().unwrap() = Some((shape, got, want));
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let (shape, got, want) = results.lock().unwrap().take().unwrap();
    assert_eq!(shape, (vec![4], vec![1]), "(local tasks, unmatched tasks)");
    // Every nation matches the regions above its own; region 0 matches none.
    let unmatched = want.iter().filter(|r| r.contains("AFRICA")).count();
    assert_eq!(unmatched, 1, "{want:?}");
    assert_eq!(got, want);
}

fn full_outer_nested_loop(n: &krishiv_exec::physical::PhysNode) -> bool {
    matches!(
        n,
        krishiv_exec::physical::PhysNode::NestedLoopJoin(j)
            if j.join_type == krishiv_exec::JoinType::FullOuter
    ) || n.children().into_iter().any(full_outer_nested_loop)
}

fn unmatched_build(n: &krishiv_exec::physical::PhysNode) -> bool {
    matches!(n, krishiv_exec::physical::PhysNode::UnmatchedBuild(_))
        || n.children().into_iter().any(unmatched_build)
}

/// `krishiv.exec.join.sharedBroadcastBytes` travels in the task descriptor
/// to each worker's `BroadcastTables` (row 30c review n4): with no cap the
/// workers share their broadcast builds; with a one-byte cap every shared
/// build falls back to one per task, and the rows stay one worker's.
#[test]
fn a_shared_broadcast_cap_on_the_wire_makes_the_tasks_build_their_own() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(3),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let released = Arc::new(Mutex::new(Vec::new()));
    let setup = Counting {
        store: Arc::clone(&store),
        released: Arc::clone(&released),
    };
    // Per cap: (want, got) rows.
    let results = Arc::new(Mutex::new(Vec::new()));
    let out = Arc::clone(&results);
    let client_store = Arc::clone(&store);
    simulate(
        config,
        Arc::new(setup),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let plan = tpch.plan(3).await?;
            for (i, cap) in [None, Some(1)].into_iter().enumerate() {
                let exec = ExecConfig {
                    seed: Some(3),
                    shared_broadcast_bytes: cap,
                    ..ExecConfig::default()
                };
                let id = 2 * i as u64;
                let want = rows_with(exec.clone(), &plain, &plan, &worker, &pool, id).await?;
                let got = rows_with(exec, &coordinator, &plan, &worker, &pool, id + 1).await?;
                out.lock().unwrap().push((want, got));
            }
            // `Release` is sent from a spawned task once a job's rows end:
            // give the last one simulated time to reach the workers.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let results = std::mem::take(&mut *results.lock().unwrap());
    assert_eq!(results.len(), 2);
    for (want, got) in &results {
        assert!(!want.is_empty());
        assert_eq!(got, want);
    }
    // The two cluster queries are the coordinator's first and second jobs
    // in submission order; each host reports each job once.
    let released = released.lock().unwrap().clone();
    let mut jobs: Vec<u64> = released.iter().map(|r| r.1).collect();
    jobs.sort_unstable();
    jobs.dedup();
    assert_eq!(jobs.len(), 2, "{released:?}");
    let per_job = |job: u64| {
        released
            .iter()
            .filter(|r| r.1 == job)
            .fold((0, 0), |(b, f), r| (b + r.2, f + r.3))
    };
    let (shared_builds, shared_fallbacks) = per_job(jobs[0]);
    assert!(shared_builds > 0, "{released:?}");
    assert_eq!(shared_fallbacks, 0, "{released:?}");
    let (capped_builds, capped_fallbacks) = per_job(jobs[1]);
    assert!(capped_builds > 0, "{released:?}");
    assert_eq!(capped_fallbacks, capped_builds, "{released:?}");
}

/// Spill scopes from one manager, counting the spill files written.
#[derive(Debug)]
struct Spills {
    manager: SpillManager,
    writes: Arc<AtomicUsize>,
}

impl Spills {
    fn open(dir: &Path, writes: &Arc<AtomicUsize>) -> Result<Self, KrishivError> {
        Ok(Self {
            manager: SpillManager::open(&SpillConfig {
                dir: dir.to_path_buf(),
                ..SpillConfig::default()
            })?,
            writes: Arc::clone(writes),
        })
    }
}

impl SpillScopes for Spills {
    fn scope(&self) -> Result<SpillScope, KrishivError> {
        let scope = self.manager.scope()?;
        let writes = Arc::clone(&self.writes);
        scope.set_test_writer_hook(Arc::new(move || {
            writes.fetch_add(1, Ordering::Relaxed);
        }));
        Ok(scope)
    }
}

/// `Setup` whose tasks run under `limit` bytes each and spill into a
/// directory of the host's own.
struct Tight {
    store: Arc<dyn ObjectStore>,
    limit: usize,
    dir: PathBuf,
    /// Names each `worker()` call's spill directory (the client's context
    /// is built by one of these calls too): nothing else reads it.
    hosts: AtomicUsize,
    writes: Arc<AtomicUsize>,
}

impl HostSetup for Tight {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        let base = Setup(Arc::clone(&self.store)).worker();
        let host = self.hosts.fetch_add(1, Ordering::Relaxed);
        let dir = self.dir.join(format!("host-{host}"));
        let writes = Arc::clone(&self.writes);
        Box::pin(async move {
            let spills = Spills::open(&dir, &writes)?;
            Ok(base.await?.with_spill_scopes(Arc::new(spills)))
        })
    }

    fn task_memory(&self) -> Option<usize> {
        Some(self.limit)
    }
}

/// Many groups (about one per row at SF 0.01), so the final aggregate's
/// tables outgrow a small pool; order-insensitive aggregates, so every
/// driver interleaving gives the same rows.
const GROUPS: &str = "SELECT l_orderkey, l_partkey, sum(l_quantity) AS q, count(*) AS c, \
                      max(l_extendedprice) AS m FROM lineitem GROUP BY l_orderkey, l_partkey";

/// What [`tight`] saw: the unlimited rows, then each limited run's rows and
/// the spill files it wrote.
struct Tightened {
    want: Vec<String>,
    local: (Vec<String>, usize),
    cluster: (Vec<String>, usize),
}

/// [`GROUPS`] under `limit` bytes on one worker (two drivers of a fused
/// aggregate) and on two workers. On the cluster the final aggregate is the
/// root stage (no gather above it): one task on the client, two drivers
/// under the limit and the client's spill scopes; the worker tasks (partial
/// aggregate, exchange write) run under the limit too, but spill, if at
/// all, through the shuffle writer, which no scope counts.
fn tight(seed: u64, limit: usize) -> Tightened {
    let store = store();
    let dir = tempfile::Builder::new()
        .prefix("krishiv-sim-spill-")
        .tempdir()
        .unwrap();
    let writes = Arc::new(AtomicUsize::new(0));
    let config = ClusterConfig {
        sim: SimConfig::with_seed(seed),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let setup = Tight {
        store: Arc::clone(&store),
        limit,
        dir: dir.path().to_path_buf(),
        hosts: AtomicUsize::new(0),
        writes: Arc::clone(&writes),
    };
    let out = Arc::new(Mutex::new(None));
    let result = Arc::clone(&out);
    let client_dir = dir.path().join("client");
    let client_writes = Arc::clone(&writes);
    simulate(
        config,
        Arc::new(setup),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(store).await?;
            coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let plan = tpch.plan_sql(GROUPS).await?;
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let big: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let want = rows(seed, &plain, &plan, &worker, &big, 0).await?;
            let small: Arc<dyn MemoryPool> = TreePool::with_clock(
                &MemoryConfig {
                    limit: Some(limit),
                    ..MemoryConfig::default()
                },
                Arc::new(TokioClock),
            );
            let spilling = worker
                .clone()
                .with_spill_scopes(Arc::new(Spills::open(&client_dir, &client_writes)?));
            let before = client_writes.load(Ordering::Relaxed);
            let local = rows(seed, &plain, &plan, &spilling, &small, 1).await?;
            let between = client_writes.load(Ordering::Relaxed);
            let cluster = rows(seed, &coordinator, &plan, &spilling, &small, 2).await?;
            let after = client_writes.load(Ordering::Relaxed);
            assert_eq!(small.reserved(), 0, "seed {seed}: memory still held");
            *result.lock().unwrap() = Some(Tightened {
                want,
                local: (local, between - before),
                cluster: (cluster, after - between),
            });
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    out.lock().unwrap().take().unwrap()
}

/// A grouped aggregate whose tables do not fit spills, on one worker and on
/// the cluster, and gives the unlimited run's rows: no memory error when
/// drivers end and combine while others still fold (the combined tables
/// stay spillable, #792). Both runs must spill. The one-worker run's
/// interleaving is fixed (it spills alike under every seed: 56 files at
/// 4 MiB, 76 at 2 MiB), so two limits vary its pressure; the seed varies
/// the cluster's message timing and with it how much the root stage spills.
fn a_spilling_aggregate_matches(seed: u64, limit: usize) {
    let Tightened {
        want,
        local,
        cluster,
    } = tight(seed, limit);
    assert!(local.1 > 0, "seed {seed}: one worker spilled nothing");
    assert!(cluster.1 > 0, "seed {seed}: the cluster spilled nothing");
    assert_eq!(local.0.len(), want.len(), "seed {seed}: one worker");
    assert!(local.0 == want, "seed {seed}: one worker's rows differ");
    assert!(cluster.0 == want, "seed {seed}: the cluster's rows differ");
}

// One test per case: in a debug build at SF 0.1 a case takes minutes, and one test over all four
// held a whole CI shard for them in turn.
#[test]
fn a_spilling_aggregate_matches_under_seed_0_at_4_mib() {
    a_spilling_aggregate_matches(0, 4 << 20);
}

#[test]
fn a_spilling_aggregate_matches_under_seed_1_at_2_mib() {
    a_spilling_aggregate_matches(1, 2 << 20);
}

#[test]
fn a_spilling_aggregate_matches_under_seed_2_at_4_mib() {
    a_spilling_aggregate_matches(2, 4 << 20);
}

#[test]
fn a_spilling_aggregate_matches_under_seed_3_at_2_mib() {
    a_spilling_aggregate_matches(3, 2 << 20);
}

/// `Setup` that also keeps each host's I/O context and the bytes it had read once its tables were
/// open (their footers), so a test can tell what each host read after.
struct Observed {
    store: Arc<dyn ObjectStore>,
    hosts: Arc<Mutex<Vec<(IoContext, u64)>>>,
}

impl HostSetup for Observed {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext, KrishivError>> {
        let store = Arc::clone(&self.store);
        let hosts = Arc::clone(&self.hosts);
        Box::pin(async move {
            let tpch = open(store).await?;
            let opened = krishiv_io::IoCounters::get(&tpch.io.counters().bytes_read);
            hosts.lock().unwrap().push((tpch.io.clone(), opened));
            Ok(WorkerContext::new(tpch.tables as _)
                .with_io(tpch.io)
                .with_formats(Arc::new(FormatRegistry::with_defaults()))
                .with_config(tpch.config))
        })
    }
}

/// `plan` through `scheduler` with a read budget of `limit` bytes that cancels the query with
/// `KRISHIV_QUERY_SCAN_LIMIT`, as the session's `krishiv.query.maxScanBytes` does: the outcome and
/// the bytes the budget was charged.
async fn scan_limited(
    seed: u64,
    scheduler: &dyn Scheduler,
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    pool: &Arc<dyn MemoryPool>,
    (id, limit): (u64, u64),
) -> (Result<Vec<RecordBatch>, KrishivError>, u64) {
    let query = QueryContext::new(
        QueryId(id),
        WorkloadClass::Interactive,
        ExecConfig {
            seed: Some(seed),
            ..ExecConfig::default()
        },
        pool.child(&format!("q{id}"), None),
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
    // A submission refused before its root stage started ran no driver of this context, so there
    // is no end to wait for; a stream's drivers end before `finished`.
    let outcome = match scheduler
        .submit(plan.clone(), worker.clone(), Arc::clone(&query))
        .await
    {
        Ok(mut stream) => {
            let mut out = Vec::new();
            let mut failed = None;
            while let Some(b) = stream.next().await {
                match b {
                    Ok(b) => out.push(b.into_parts().0),
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            drop(stream);
            query.finished().await;
            failed.map_or(Ok(out), Err)
        }
        Err(e) => Err(e),
    };
    (outcome, budget.used())
}

/// AGN2: the map tasks on every worker report the bytes they read, and the coordinator charges
/// them to the query's one budget: unlimited, it holds exactly what the workers read for the
/// query; at a quarter of that, the query fails with `KRISHIV_QUERY_SCAN_LIMIT` before its root
/// stage returns rows.
#[test]
fn the_scan_limit_sums_the_reads_of_every_workers_tasks() {
    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(7),
        workers: 2,
        partitions: 4,
        slots: 2,
        fault: None,
    };
    let hosts = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::new(Mutex::new(None));
    let out = Arc::clone(&seen);
    let observed = Arc::clone(&hosts);
    let client_store = Arc::clone(&store);
    simulate(
        config,
        Arc::new(Observed {
            store,
            hosts: Arc::clone(&hosts),
        }),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(client_store).await?;
            coordinator.deal_scans(dealer(&tpch, 256 << 10));
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            // q06 reads only lineitem, in several splits on each worker.
            let plan = tpch.plan(6).await?;
            let (rows, total) =
                scan_limited(7, &coordinator, &plan, &worker, &pool, (1, u64::MAX)).await;
            let rows = rows?;
            let read_by_hosts: u64 = observed
                .lock()
                .unwrap()
                .iter()
                .map(|(io, opened)| krishiv_io::IoCounters::get(&io.counters().bytes_read) - opened)
                .sum();
            let tasks_on: Vec<bool> = ["worker-0", "worker-1"]
                .iter()
                .map(|w| coordinator.trace().iter().any(|e| e.contains(w)))
                .collect();
            let (limited, charged) =
                scan_limited(7, &coordinator, &plan, &worker, &pool, (2, total / 4)).await;
            *out.lock().unwrap() = Some((
                rows.len(),
                total,
                read_by_hosts,
                tasks_on,
                limited.map(|r| r.len()),
                charged,
            ));
            Ok(())
        },
    )
    .unwrap();
    let (rows, total, read_by_hosts, tasks_on, limited, charged) =
        seen.lock().unwrap().take().unwrap();
    assert_eq!(rows, 1, "q06 is one row");
    assert_eq!(tasks_on, [true, true], "both workers ran map tasks");
    assert!(total > 0, "the workers' reads reached the budget");
    assert_eq!(total, read_by_hosts, "the budget is every worker's reads");
    let e = limited.expect_err("a quarter of the reads is past the limit");
    assert_eq!(e.error_class().name(), "KRISHIV_QUERY_SCAN_LIMIT", "{e}");
    assert!(charged > total / 4, "{charged} of {total}");
}

/// A rolling upgrade (ADR 0040): worker 1 lacks every optimization feature.
/// The coordinator learns it from the workers (`probe_features`) and
/// publishes it (`Scheduler::reader_features`); a plan that uses one is
/// refused before any task runs, and the same queries planned on the masked
/// configuration run on both workers with one worker's rows. The cross-stage
/// filters (`exchange_filters`), which the fragmenter writes, are dropped by
/// the coordinator itself.
#[test]
fn a_cluster_with_an_older_worker_runs_the_masked_plans() {
    use krishiv_plan_codec::{Feature, FeatureKind, plan_features};

    let store = store();
    let config = ClusterConfig {
        sim: SimConfig::with_seed(7),
        workers: 2,
        partitions: 4,
        slots: 1,
        fault: None,
    };
    let client_store = Arc::clone(&store);
    let results = Arc::new(Mutex::new(None));
    let out = Arc::clone(&results);
    let trace = simulate(
        config,
        Arc::new(Older(Arc::clone(&store))),
        move |coordinator: Coordinator, worker: WorkerContext| async move {
            let tpch = open(Arc::clone(&client_store)).await?;
            coordinator.deal_scans(dealer(&tpch, 64 << 10));
            assert_eq!(coordinator.reader_features(), None, "nothing probed yet");
            let reader = coordinator.probe_features().await?;
            let published = coordinator.reader_features().unwrap();
            // Partitioned joins: no broadcast at this scale otherwise.
            let mut partitioned = Config::clone(&tpch.config);
            partitioned
                .set("spark.sql.autoBroadcastJoinThreshold", "-1")
                .unwrap();
            let join = "SELECT l_orderkey, l_linenumber, o_orderdate FROM lineitem JOIN orders \
                        ON l_orderkey = o_orderkey WHERE o_orderdate < DATE '1992-03-01' \
                        AND o_orderpriority = '1-URGENT'";
            let mut texts = vec![join.to_owned()];
            for q in [2, 3, 18] {
                texts.push(
                    std::fs::read_to_string(repo().join(format!("bench/queries/tpch/q{q:02}.sql")))
                        .unwrap(),
                );
            }
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(config.slots)?;
            let plain = QueryRunner::new(executor);
            let pool: Arc<dyn MemoryPool> =
                TreePool::with_clock(&MemoryConfig::default(), Arc::new(TokioClock));
            let mut used = std::collections::BTreeSet::new();
            let mut refused = Vec::new();
            let mut ran = Vec::new();
            for (i, text) in texts.iter().enumerate() {
                let id = 10 * i as u64;
                let full = tpch
                    .plan_sql_with(text, Arc::new(partitioned.clone()))
                    .await?;
                let schemas = krishiv_exec::physical::exchange_schemas(&full, &worker)?;
                let stages = krishiv_scheduler::fragment(&full, &schemas)?;
                let map_features: std::collections::BTreeSet<Feature> = stages[..stages.len() - 1]
                    .iter()
                    .flat_map(|s| plan_features(&s.plan))
                    .filter(|f| f.kind() == FeatureKind::Optimization)
                    .collect();
                // The coordinator drops the cross-stage filters itself; any
                // other optimization feature needs the planner's mask.
                if map_features.iter().any(|f| *f != Feature::ExchangeFilters) {
                    let e = rows(7, &coordinator, &full, &worker, &pool, id)
                        .await
                        .unwrap_err();
                    refused.push(e.message().to_owned());
                }
                used.extend(map_features);
                let want = rows(7, &plain, &full, &worker, &pool, id + 1).await?;
                let masked = tpch.plan_sql_for(text, &partitioned, &reader).await?;
                let got = rows(7, &coordinator, &masked, &worker, &pool, id + 2).await?;
                ran.push((got, want));
            }
            *out.lock().unwrap() = Some((published, used, refused, ran));
            Ok(())
        },
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let (published, used, refused, ran) = results.lock().unwrap().take().unwrap();
    for f in Feature::ALL {
        assert_eq!(
            published.iter().any(|id| id == f.id()),
            f.kind() == FeatureKind::Semantic,
            "{f:?}"
        );
    }
    // The unmasked plans needed optimization features (the cross-stage
    // filters among them), so the masking is what made them run.
    assert!(used.contains(&Feature::ExchangeFilters), "{used:?}");
    assert!(used.len() > 1, "{used:?}");
    assert!(!refused.is_empty());
    for e in &refused {
        assert!(e.contains("that this reader does not implement"), "{e}");
    }
    for (got, want) in &ran {
        assert!(!want.is_empty());
        assert_eq!(got, want);
    }
    assert!(
        trace
            .iter()
            .any(|e| e.starts_with("features: workers lack [exchange_filters")),
        "{trace:?}"
    );
    assert!(
        !trace.iter().any(|e| e.contains("failed")),
        "no task was refused: {trace:?}"
    );
}
