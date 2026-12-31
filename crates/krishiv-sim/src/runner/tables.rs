// SPDX-License-Identifier: Apache-2.0
//! The tables of a scenario: Parquet files in one in-memory object store,
//! opened by each host for itself, and a query's way from its text to a
//! physical plan.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysicalPlan, SplitFileRef, WorkerContext};
use krishiv_exec::planner::{
    DefaultPlanner, FileTable, MemoryTables, PhysicalPlanner as _, PlanningContext,
    ProviderStatistics,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileFormat, FileRef, FormatOptions, FormatRegistry, IoConfig, IoContext, IoScheduler,
    MetadataNeeds, StoreId,
};
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::{
    AllowAll, AnalysisContext, AnalysisMode, Analyzer as _, BuiltinFunctions,
    BuiltinTableFunctions, Catalog, CatalogResolver, DefaultAnalyzer, MemoryCatalog, Principal,
    PrincipalKind, ResolutionConf, SparkProfile, TableColumn, VariableSnapshot,
};
use krishiv_scheduler::TableDealer;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use super::case::Draw;
use crate::{HostSetup, internal};

type Result<T> = std::result::Result<T, KrishivError>;

/// The TPC-H tables.
const TPCH: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

/// The repository's root.
pub(crate) fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The tables all hosts read: their names and the store with their files.
#[derive(Debug, Clone)]
pub(crate) struct Data {
    pub(crate) store: Arc<dyn ObjectStore>,
    tables: Arc<[String]>,
}

impl Data {
    /// The TPC-H fixture at scale 0.01, and `more` tables by name and
    /// Parquet bytes.
    pub(crate) async fn tpch(more: Vec<(String, Vec<u8>)>) -> Result<Self> {
        let dir = repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet");
        let mut files = Vec::new();
        for t in TPCH {
            let path = dir.join(format!("{t}.parquet"));
            let bytes = std::fs::read(&path)
                .map_err(|e| internal(format!("read {}: {e}", path.display())))?;
            files.push((t.to_owned(), bytes));
        }
        files.extend(more);
        let store = InMemory::new();
        let mut tables = Vec::new();
        for (name, bytes) in files {
            object_store::ObjectStoreExt::put(&store, &file(&name), bytes.into())
                .await
                .map_err(|e| internal(format!("store {name}: {e}")))?;
            tables.push(name);
        }
        Ok(Self {
            store: Arc::new(store),
            tables: tables.into(),
        })
    }

    /// The same tables read through `store`.
    pub(crate) fn through(&self, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            tables: Arc::clone(&self.tables),
        }
    }
}

/// A table of edge values as Parquet, in several row groups so that several
/// tasks read it: an uneven key with NULL, numbers with NULL, NaN, both
/// zeros and infinity (none negative, so no sum cancels out), and strings
/// that differ in case only.
pub(crate) fn odd() -> Result<Vec<u8>> {
    let doubles = [
        Some(f64::NAN),
        Some(-0.0),
        Some(0.0),
        None,
        Some(0.1),
        Some(1.5),
        Some(1e15),
        Some(0.7),
        Some(f64::INFINITY),
        Some(3.25),
        Some(0.3),
    ];
    let strings = [
        "a", "A", "b", "B", "bb", "BB", "Bb", "", "mail", "MAIL", "Building", "x y",
    ];
    let mut d = Draw::new(1, "odd");
    let mut below = |n: usize| usize::try_from(d.number() % (n as u64)).unwrap_or(0);
    let (mut k, mut v, mut x, mut s) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for i in 0..600_i64 {
        k.push(match below(10) {
            0 => None,
            1..=3 => Some(7),
            _ => i64::try_from(below(40)).ok(),
        });
        v.push((below(12) != 0).then_some(i));
        x.push(doubles[below(doubles.len())]);
        s.push((below(9) != 0).then(|| strings[below(strings.len())]));
    }
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("k", Arc::new(Int64Array::from(k))),
        ("v", Arc::new(Int64Array::from(v))),
        ("d", Arc::new(Float64Array::from(x))),
        ("s", Arc::new(StringArray::from(s))),
    ];
    let written = || {
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(name, c)| (name, c, true)),
        )?;
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        writer.close()?;
        Ok::<_, parquet::errors::ParquetError>(bytes)
    };
    written().map_err(|e| internal(format!("the table of edge values: {e}")))
}

fn file(table: &str) -> object_store::path::Path {
    object_store::path::Path::from(format!("{table}.parquet").as_str())
}

/// One host's tables and catalog.
pub(crate) struct Tables {
    ctx: AnalysisContext,
    tables: Arc<MemoryTables>,
    config: Arc<Config>,
    /// Each table's files, for dealing scans to tasks.
    files: BTreeMap<String, Vec<SplitFileRef>>,
    io: IoContext,
}

/// The start of a query, in microseconds since 1970.
const QUERY_START: i64 = 1_700_000_000_000_000;

impl Tables {
    /// Opens `data` on the calling host with the session settings `conf`.
    pub(crate) async fn open(data: &Data, conf: &[(String, String)]) -> Result<Self> {
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("memory://");
        sched.register_store(id.clone(), Arc::clone(&data.store));
        let io = sched.context();
        let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
        let options = FormatOptions::defaults(ParquetFormat.options());
        let mut config = Config::new();
        for (key, value) in conf {
            config.set(key, value)?;
        }
        let mut catalog = MemoryCatalog::new("spark_catalog");
        let mut tables = MemoryTables::new();
        let mut listed = BTreeMap::new();
        for t in data.tables.iter() {
            let meta = io
                .head(&id, &file(t))
                .await?
                .ok_or_else(|| internal(format!("no file of table {t}")))?;
            let file = FileRef::from_meta(id.clone(), &meta);
            listed.insert(
                format!("spark_catalog.default.{t}"),
                vec![SplitFileRef::from_file_ref(&file)],
            );
            let file_schema = io
                .read_metadata(format.as_ref(), &file, MetadataNeeds::default(), &options)
                .await?
                .schema();
            let mut columns = Vec::new();
            let mut fields = Vec::new();
            for f in file_schema.fields() {
                let data_type = krishiv_types::DataType::from_arrow_field(f)
                    .map_err(|e| internal(format!("{t}.{}: {e}", f.name())))?;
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
                vec![file],
                options.clone(),
                &config,
                12,
            )
            .await?;
            tables = tables.with_table(&["spark_catalog", "default", t], Arc::new(table));
        }
        Ok(Self {
            ctx: context(catalog),
            tables: Arc::new(tables),
            config: Arc::new(config),
            files: listed,
            io,
        })
    }

    /// Plans the query `text`. Its start time and random values come from `seed`, not from the
    /// clock, so a case draws the same ones every time.
    pub(crate) async fn plan(&self, text: &str, seed: u64) -> Result<PhysicalPlan> {
        let options = krishiv_sql::ParserOptions::default();
        let plan = krishiv_sql::parse_and_lower(text, &options, SourceId(0))
            .map_err(KrishivError::from)?;
        let plan = DefaultAnalyzer.analyze(&plan, &self.ctx).await?.plan;
        let stats = ProviderStatistics(Arc::clone(&self.tables) as _);
        let plan = krishiv_optimizer::optimize_with(&plan, &stats)?;
        let cx = PlanningContext::new(Arc::clone(&self.tables) as _, Arc::clone(&self.config))
            .with_query_start(QUERY_START + (seed % 1_000_000_000).cast_signed())
            .with_sample_salt(seed);
        DefaultPlanner.plan(&plan, &cx)
    }

    /// The context plans over these tables run in.
    pub(crate) fn worker(&self) -> WorkerContext {
        WorkerContext::new(Arc::clone(&self.tables) as _)
            .with_io(self.io.clone())
            .with_formats(Arc::new(FormatRegistry::with_defaults()))
            .with_config(Arc::clone(&self.config))
    }

    /// Deals the tables' scans over a stage's tasks in splits of `bytes`.
    pub(crate) fn dealer(&self, bytes: u64) -> Arc<TableDealer> {
        Arc::new(TableDealer::new(
            self.files.clone(),
            SplitConfig {
                max_partition_bytes: bytes,
                open_cost_in_bytes: 0,
                min_partition_num: 1,
                max_partition_num: None,
            },
        ))
    }
}

/// Hosts that open `data` for themselves.
pub(crate) struct Setup {
    pub(crate) data: Data,
    pub(crate) conf: Vec<(String, String)>,
}

impl HostSetup for Setup {
    fn worker(&self) -> BoxFuture<'static, Result<WorkerContext>> {
        let (data, conf) = (self.data.clone(), self.conf.clone());
        Box::pin(async move { Ok(Tables::open(&data, &conf).await?.worker()) })
    }
}

/// `spark_catalog`, the only catalog.
struct OneCatalog(Arc<dyn Catalog>, Vec<String>);

impl std::fmt::Debug for OneCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OneCatalog({})", self.0.name())
    }
}

impl CatalogResolver for OneCatalog {
    fn current_catalog(&self) -> &str {
        self.0.name()
    }

    fn current_namespace(&self) -> &[String] {
        &self.1
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        (name.eq_ignore_ascii_case(self.0.name())).then(|| Arc::clone(&self.0))
    }
}

fn context(catalog: MemoryCatalog) -> AnalysisContext {
    AnalysisContext {
        profile: SparkProfile::default(),
        conf: ResolutionConf {
            ansi: true,
            ..ResolutionConf::default()
        },
        principal: Arc::new(Principal::new("simulation", PrincipalKind::User)),
        policy: Arc::new(AllowAll),
        catalogs: Arc::new(OneCatalog(Arc::new(catalog), vec!["default".to_owned()])),
        functions: Arc::new(BuiltinFunctions::new()),
        table_functions: Arc::new(BuiltinTableFunctions::new()),
        sql: None,
        files: None,
        connectors: None,
        variables: Arc::new(VariableSnapshot::default()),
        mode: AnalysisMode::Execute,
        definer_texts: krishiv_plan::analyzer::views::DefinerTexts::default(),
        stored_view_texts: krishiv_plan::analyzer::views::DefinerTexts::default(),
        temp_view_texts: krishiv_plan::analyzer::views::DefinerTexts::default(),
        view_collations: Vec::new(),
    }
}
