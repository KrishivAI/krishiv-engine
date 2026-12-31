// SPDX-License-Identifier: Apache-2.0
//! What every process of a prototype run opens the same way: the TPC-H tables of one directory, SQL planning over
//! them, and the executor, memory pool and spill directory that run a plan.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions as TextOptions};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysicalPlan, SpillScopes, SplitFileRef, TaskSpec, WorkerContext, exchange_schemas,
    planned_exchange_schemas,
};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTables, PhysicalPlanner, PlanningContext, ProviderStatistics,
};
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, Scheduler as _, TokioClock,
    TokioExecutor, WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, FormatRegistry, IoConfig, IoContext, IoScheduler,
    MetadataNeeds, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillScope, TreePool};
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{
    AnalysisContext, Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Plan, SourceId};
use krishiv_scheduler::{Stage, TableDealer, fragment, stage_tasks};
use object_store::ObjectStoreExt as _;

use crate::net::NetArgs;
use crate::{Result, internal};

/// The TPC-H tables, each one Parquet file `<table>.parquet` of the data directory.
const TABLES: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

/// The store every process registers the data directory under, so that a plan names the same files everywhere.
const STORE: &str = "file://";

/// The opened tables of one data directory.
pub struct Session {
    ctx: AnalysisContext,
    tables: Arc<MemoryTables>,
    config: Arc<Config>,
    files: BTreeMap<String, Vec<SplitFileRef>>,
    io: IoContext,
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session").finish_non_exhaustive()
    }
}

impl Session {
    /// Opens the tables of `data`.
    pub async fn open(data: &Path) -> Result<Self> {
        let store = object_store::local::LocalFileSystem::new_with_prefix(data)
            .map_err(|e| internal(format!("the data directory {}: {e}", data.display())))?;
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(store);
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new(STORE);
        sched.register_store(id.clone(), Arc::clone(&store));
        let io = sched.context();
        let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
        let options = FormatOptions::defaults(ParquetFormat.options());
        let mut config = Config::new();
        config
            .set("spark.sql.ansi.enabled", "true")
            .map_err(|e| internal(format!("the session settings: {e}")))?;
        let mut catalog = MemoryCatalog::new("spark_catalog");
        let mut tables = MemoryTables::new();
        let mut listed = BTreeMap::new();
        for table in TABLES {
            let path = object_store::path::Path::from(format!("{table}.parquet").as_str());
            let meta = store
                .head(&path)
                .await
                .map_err(|e| internal(format!("table {table}: {e}")))?;
            let file = FileRef::from_meta(id.clone(), &meta);
            listed.insert(
                format!("spark_catalog.default.{table}"),
                vec![SplitFileRef::from_file_ref(&file)],
            );
            let file_schema = io
                .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &options)
                .await?
                .schema();
            let mut columns = Vec::new();
            let mut fields = Vec::new();
            for field in file_schema.fields() {
                let data_type = krishiv_types::DataType::from_arrow_field(field)
                    .map_err(|e| internal(format!("table {table}, column {field}: {e}")))?;
                fields.push(data_type.to_arrow_field(field.name(), field.is_nullable()));
                columns.push(TableColumn {
                    name: field.name().clone(),
                    data_type,
                    nullable: field.is_nullable(),
                    char_varchar: None,
                });
            }
            catalog = catalog.with_table(&["default"], table, columns, None);
            let provider = FileTable::open(
                Arc::clone(&format),
                io.clone(),
                Arc::new(arrow_schema::Schema::new(fields)),
                vec![file],
                options.clone(),
                &config,
                12,
            )
            .await?;
            tables = tables.with_table(&["spark_catalog", "default", table], Arc::new(provider));
        }
        let conf = ResolutionConf {
            ansi: true,
            ..ResolutionConf::default()
        };
        Ok(Self {
            ctx: context(catalog, conf),
            tables: Arc::new(tables),
            config: Arc::new(config),
            files: listed,
            io,
        })
    }

    /// The physical plan of one SQL query.
    pub async fn plan(&self, sql: &str) -> Result<PhysicalPlan> {
        let options = krishiv_sql::ParserOptions::default();
        let plan =
            krishiv_sql::parse_and_lower(sql, &options, SourceId(0)).map_err(KrishivError::from)?;
        let plan: Plan = DefaultAnalyzer.analyze(&plan, &self.ctx).await?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::clone(&self.config));
        DefaultPlanner.plan(&plan, &cx)
    }

    /// Deals the tables' files to tasks in splits of at most `max_partition_bytes`.
    #[must_use]
    pub fn dealer(&self, max_partition_bytes: u64) -> TableDealer {
        TableDealer::new(
            self.files.clone(),
            SplitConfig {
                max_partition_bytes,
                open_cost_in_bytes: 0,
                min_partition_num: 1,
                max_partition_num: None,
            },
        )
    }
}

/// How much of the machine one process may use.
#[derive(Debug, Clone, clap::Args)]
pub struct HostArgs {
    /// The directory with one Parquet file per TPC-H table.
    #[arg(long, env = "KRISHIV_PROTO_DATA")]
    pub data: PathBuf,
    /// The directory for this process's spill files and map outputs.
    #[arg(long, env = "KRISHIV_PROTO_DIR")]
    pub dir: PathBuf,
    /// Compute threads; a worker takes this many tasks at once.
    #[arg(long, env = "KRISHIV_PROTO_SLOTS", default_value_t = 2)]
    pub slots: u32,
    /// The memory limit of the process's pool in bytes; none when absent.
    #[arg(long, env = "KRISHIV_PROTO_MEMORY")]
    pub memory: Option<usize>,
    /// How map outputs travel.
    #[command(flatten)]
    pub net: NetArgs,
}

/// The spill scopes of one process.
#[derive(Debug)]
struct Scopes(Arc<SpillManager>);

impl SpillScopes for Scopes {
    fn scope(&self) -> krishiv_exec::Result<SpillScope> {
        Ok(self.0.scope()?)
    }
}

/// One process's means to run plans: its tables, compute threads, memory pool and spill directory.
pub struct Host {
    /// The opened tables.
    pub session: Session,
    /// The compute threads.
    pub executor: Arc<TokioExecutor>,
    /// The memory pool every query of this process draws from.
    pub pool: Arc<TreePool>,
    /// Runs one plan on the executor.
    pub runner: QueryRunner,
    /// The context plans are instantiated with; a query adds its exchange.
    pub worker: WorkerContext,
    spill: Arc<SpillManager>,
    next_run: AtomicU64,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host").finish_non_exhaustive()
    }
}

impl Host {
    /// Opens the tables and starts the compute threads.
    pub async fn open(args: &HostArgs) -> Result<Self> {
        let session = Session::open(&args.data).await?;
        let executor = TokioExecutor::new(&ExecutorConfig {
            compute_threads: usize::try_from(args.slots.max(1)).unwrap_or(1),
            ..ExecutorConfig::default()
        })?;
        let memory = MemoryConfig {
            limit: args.memory,
            ..MemoryConfig::default()
        };
        let pool = TreePool::with_clock(&memory, Arc::new(TokioClock));
        let spill = Arc::new(SpillManager::open(&SpillConfig {
            // Its own directory: the manager makes it private, which the umask may not do for `args.dir`.
            dir: args.dir.join("spill"),
            ..SpillConfig::default()
        })?);
        let worker = WorkerContext::new(Arc::clone(&session.tables) as _)
            .with_io(session.io.clone())
            .with_formats(Arc::new(FormatRegistry::with_defaults()))
            .with_config(Arc::clone(&session.config))
            .with_spill_scopes(Arc::new(Scopes(Arc::clone(&spill))));
        Ok(Self {
            runner: QueryRunner::new(Arc::clone(&executor) as _),
            session,
            executor,
            pool,
            worker,
            spill,
            next_run: AtomicU64::new(1),
        })
    }

    /// A new spill scope: its files go away with it.
    pub fn scope(&self) -> Result<SpillScope> {
        Ok(self.spill.scope()?)
    }

    /// A context for one plan run, drawing from the process's pool.
    ///
    /// Its id is the run's own: the runner refuses a second run of one id, and the tasks of a query run side by side.
    #[must_use]
    pub fn query(&self, name: &str, config: ExecConfig) -> Arc<QueryContext> {
        let id = self.next_run.fetch_add(1, Ordering::Relaxed);
        let pool = self.pool.child(name, None);
        QueryContext::new(QueryId(id), WorkloadClass::Interactive, config, pool)
    }

    /// Cuts a plan into stages, the last one last, and lists the tasks of each.
    pub fn cut(
        &self,
        plan: &PhysicalPlan,
        partitions: u32,
        max_partition_bytes: u64,
    ) -> Result<(Vec<Stage>, Vec<Vec<TaskSpec>>)> {
        let schemas = match planned_exchange_schemas(plan) {
            Some(schemas) => schemas,
            None => exchange_schemas(plan, &self.worker)?,
        };
        let stages = fragment(plan, &schemas)?;
        let dealer = self.session.dealer(max_partition_bytes);
        let tasks = stage_tasks(&stages, partitions, Some(&dealer))?;
        Ok((stages, tasks))
    }

    /// Runs a whole plan in this process.
    pub async fn run(&self, plan: PhysicalPlan, config: ExecConfig) -> Result<Vec<RecordBatch>> {
        let query = self.query("local", config);
        let mut stream = self
            .runner
            .submit(plan, self.worker.clone(), Arc::clone(&query))
            .await?;
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.push(batch?.into_parts().0);
        }
        drop(stream);
        query.finished().await;
        Ok(rows)
    }
}

/// The rows of `batches` as text, one line per row with a tab between columns and `NULL` for nulls.
pub fn text(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let options = TextOptions::new().with_null("NULL");
    let failed = |e: arrow_schema::ArrowError| internal(format!("the rows as text: {e}"));
    let mut lines = Vec::new();
    for batch in batches {
        let columns = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(failed)?;
        for row in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(columns.len());
            for column in &columns {
                cells.push(column.value(row).try_to_string().map_err(failed)?);
            }
            lines.push(cells.join("\t"));
        }
    }
    Ok(lines)
}
