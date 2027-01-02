// SPDX-License-Identifier: Apache-2.0
//! The execution half of tables (spec 13 §7): what the planner opens for a
//! resolved scan.

use std::collections::BTreeMap;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use krishiv_common::error::{
    KrishivError, KrishivIngestUnsupportedTable, KrishivUnsupportedFeature, TableOrViewNotFound,
};
use krishiv_memory::{MemoryPool, RelationLease, SpillFile};
use krishiv_optimizer::{Statistics, TableStats};
use krishiv_plan::{ReadSource, Scan};
use krishiv_types::batch::Batch;

use crate::change_source::ChangeSource;
use crate::error::Result;
use crate::mv_table::MvTarget;
use crate::operator::Sink;
use crate::operators::{MemoryScan, ScanPushdown, SpilledScan};
use crate::physical::ScanNode;
use crate::planner::merge_on_read::MergeOnRead;
use crate::planner::metadata_answer::{MetadataAnswer, MetadataQuestion};
use crate::planner::row_level::{RowLevelOperation, RowLevelTable};
use crate::planner::write::{TableCapabilities, WriteRequest};

/// The partitioning of a table ([`TableProvider::partitioning`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TablePartitioning {
    /// The columns the table is partitioned by as they are (identity), in the
    /// order of the partitioning: those a static `PARTITION` clause may name.
    pub identity: Vec<String>,
}

/// The future of [`TableProvider::ingest_mark`].
pub type HeldMark<'a> =
    Pin<Box<dyn Future<Output = std::result::Result<Option<i64>, KrishivError>> + Send + 'a>>;

/// Which table, at which version, a provider reads: what lineage consumers join on, whatever the
/// table is called today. Every member is `None` when it is not known, never a guess.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TableIdentity {
    /// The table format: `iceberg` or `delta`.
    pub format: Option<String>,
    /// The table's own id, which a rename keeps: Iceberg's `table-uuid`, Delta's `metaData.id`.
    pub table_uuid: Option<String>,
    /// The version read, as text: an Iceberg snapshot id (which may be above 2^53), a Delta table
    /// version.
    pub snapshot_id: Option<String>,
    /// The Iceberg branch or tag the version was found by.
    pub reference: Option<String>,
    /// The table's root. It can tell a reader where the data is: keep it out of what a user is shown.
    pub location: Option<String>,
}

impl TableIdentity {
    /// The identity of a table of `format`, nothing else known yet.
    #[must_use]
    pub fn of_format(format: &str) -> Self {
        Self {
            format: Some(format.to_owned()),
            ..Self::default()
        }
    }
}

/// How a partitioned table's rows are spread over the drivers of a write
/// task: rows with equal keys go to one driver, so a partition value gets one
/// writer instead of one per driver.
pub trait WriteClustering: Send + Sync + std::fmt::Debug {
    /// The key columns of `batch`, one value per row.
    ///
    /// # Errors
    /// Implementation-defined, for a batch that is not the write's.
    fn keys(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>>;
}

/// A table the executor can read: the scan factory the planner pushes
/// projections and filters into, and the table's statistics.
pub trait TableProvider: Send + Sync + fmt::Debug {
    /// The scan factory. Its [`table_schema`](ScanPushdown::table_schema)
    /// has a column of each name the analyzer resolved, of the Arrow form
    /// of its type.
    ///
    /// # Errors
    /// Errors opening the table.
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>>;

    /// How to read a table that keeps several versions of a row in its files, which the planner
    /// merges (ADR 0079). `None` when [`scan`](Self::scan) reads the table's rows; with one, `scan`
    /// serves only the table's schema and must refuse to read.
    fn merge_on_read(&self) -> Option<MergeOnRead> {
        None
    }

    /// Work an execution does before its first task and that a cancel must be able to end, such as
    /// listing a Python data source's partitions: the execution awaits it against the query's cancel,
    /// and dropping the future abandons the work. The table keeps the result, so the scan that follows
    /// does not repeat it. `None` (the default) when there is none.
    fn prepare(&self) -> Option<futures::future::BoxFuture<'static, Result<()>>> {
        None
    }

    /// The same table with its user code run by `host`, for a session copied from the one the table was
    /// made in. What a host is, its tables know. `None` (the default) when the table does not depend on
    /// one or does not know this one.
    fn rebound(&self, host: &dyn std::any::Any) -> Option<Arc<dyn TableProvider>> {
        let _ = host;
        None
    }

    /// Row count and column statistics, when known (Parquet footers,
    /// table-format metadata); the optimizer orders joins by them.
    fn statistics(&self) -> Option<TableStats> {
        None
    }

    /// The answer to `question` from what the table holds since it was opened, for exactly the files a
    /// scan would read: no I/O, and `None` (scan) whenever the metadata does not prove the values
    /// or the answer could not be worked out.
    fn answer(&self, question: &MetadataQuestion) -> Option<MetadataAnswer> {
        let _ = question;
        None
    }

    /// How many units (row groups) a whole read of the table touches, when
    /// known. The cost of a late fetch (design P2-T063) needs it.
    fn scan_units(&self) -> Option<u64> {
        None
    }

    /// Whether a scan of the table can read no column at all and still
    /// return its rows: the reader takes each batch's row count from the
    /// files' own metadata, so a `COUNT(*)` reads only footers. The default
    /// says no, and the optimizer keeps one column; a table whose rows on
    /// disk are not its rows (deletion files) must keep the default.
    fn reads_rows_without_columns(&self) -> bool {
        false
    }

    /// Whether a scan of the table decodes variant extractions in place of
    /// a variant column (`ScanPushdowns::variant_requests`). The default
    /// says no; a table whose rows on disk are not its rows must keep it.
    fn reads_variant_requests(&self) -> bool {
        false
    }

    /// The write modes the table declared (Spark's `TableCapability`). The
    /// session checks them before planning a write; the default declares
    /// none, so a read-only table is never offered one.
    fn capabilities(&self) -> TableCapabilities {
        TableCapabilities::default()
    }

    /// How the table is partitioned now, for the `PARTITION` clause and the
    /// dynamic overwrite of an `INSERT`. The default, `None`, says it is not
    /// known, and the session refuses both instead of guessing.
    fn partitioning(&self) -> Option<TablePartitioning> {
        None
    }

    /// The offset the opened version of the table holds for push stream
    /// `stream`; `None` when it holds none. Only a table that declares
    /// [`TableCapabilities::ingest_marks`] answers.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_UNSUPPORTED_TABLE` for every other table; the
    /// format's own errors when the mark cannot be read.
    fn ingest_mark<'a>(&'a self, stream: &'a str) -> HeldMark<'a> {
        let _ = stream;
        Box::pin(std::future::ready(Err(KrishivIngestUnsupportedTable {
            table_name: format!("{self:?}"),
        }
        .into())))
    }

    /// How the rows of the write `request` describes are clustered before
    /// they reach [`writer`](Self::writer)'s sink; `None` (the default) leaves
    /// each driver its own rows.
    ///
    /// # Errors
    /// Implementation-defined, for a request it cannot read.
    fn write_clustering(&self, request: &WriteRequest) -> Result<Option<Arc<dyn WriteClustering>>> {
        let _ = request;
        Ok(None)
    }

    /// The `onBadRecord` action the table was declared with, for the
    /// operators above a scan of it; `None` (the default) when it has none.
    fn on_bad_record(&self) -> Option<&str> {
        None
    }

    /// The sink a write ends in. Every write commits atomically through the
    /// table's format, never by rename (spec 13 §7): the commit happens when
    /// the sink finalizes, with `request.write_id` as its idempotency key, and
    /// a failed or cancelled write leaves nothing visible.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table did not declare
    /// what the mode needs ([`capabilities`](Self::capabilities)).
    fn writer(&self, request: &WriteRequest) -> Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        Err(KrishivUnsupportedFeature {
            feature: format!("a writer for {self:?}"),
        }
        .into())
    }

    /// The table as `op` changes it (`DELETE`, `UPDATE`, `MERGE`; design
    /// `P3-PR-DML-row-level.md`), at the version this provider reads. The default offers
    /// none: the statement is refused as Spark refuses it for a v1 table.
    fn row_level(&self, op: RowLevelOperation) -> Option<Arc<dyn RowLevelTable>> {
        let _ = op;
        None
    }

    /// The sink a refresh writes this table's branch `ref_name` through, reserving its memory in
    /// `pool`. `None`, the default: the table takes no refresh (a read-only one, or a format
    /// without such a sink).
    ///
    /// # Errors
    /// A table the format can write but not as a refresh's target.
    fn mv_sink(&self, ref_name: &str, pool: Arc<dyn MemoryPool>) -> Result<Option<MvTarget>> {
        let _ = (ref_name, pool);
        Ok(None)
    }

    /// Whether every scan of this provider reads the same rows (a table-format snapshot at one
    /// version, an immutable in-memory table): a statement that reads it twice, as `MERGE`
    /// reads its source, need not copy it first. The default is no (a file listing is taken
    /// again per scan).
    fn pinned(&self) -> bool {
        false
    }

    /// Which table at which version the scans read ([`TableIdentity`]): from what the provider was
    /// opened with, no I/O. The default does not know. A provider that wraps another passes its on.
    fn identity(&self) -> Option<TableIdentity> {
        None
    }

    /// The changes of the table between two of its versions, of the columns `scan` projects. `None`
    /// (the default) when the table cannot tell them: a materialized view over it is then recomputed.
    ///
    /// # Errors
    /// Implementation-defined, for a scan whose changes it cannot read.
    fn change_source(&self, scan: &ScanNode) -> Result<Option<Arc<dyn ChangeSource>>> {
        let _ = scan;
        Ok(None)
    }

    /// Sets of column names, each unique among the table's rows whose
    /// columns of the set are all non-NULL (a fact, never an estimate:
    /// [`Statistics::unique_keys`]). None by default; a [`FileTable`]
    /// reports the sets a key count proved (design P2b A5 (d)).
    ///
    /// [`FileTable`]: super::FileTable
    fn unique_keys(&self) -> Vec<Vec<String>> {
        Vec::new()
    }

    /// For a column of the table, the mean scan unit's (Parquet row group's)
    /// `max - min` over the table's `max - min`, from footer statistics
    /// ([`Statistics::unit_spread`]): small for a column written in order.
    /// Unknown by default.
    fn unit_spread(&self, column: &str) -> Option<f64> {
        let _ = column;
        None
    }

    /// The optimizer wants `columns` (sorted names) proven unique
    /// ([`Statistics::want_unique`]): a request the session may answer with
    /// a key count. Ignored by default; a [`FileTable`] keeps it.
    ///
    /// [`FileTable`]: super::FileTable
    fn want_unique(&self, columns: &[String]) {
        let _ = columns;
    }
}

/// Finds the provider of the table a resolved scan reads, at the version
/// the analyzer pinned (ADR 0037).
pub trait TableProviderResolver: Send + Sync + fmt::Debug {
    /// The provider of `scan`'s table.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` when the table is gone;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a source the resolver cannot open.
    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>>;

    /// Keeps `bound` for this plan and names it.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` by default: a resolver that cannot hold one refuses the plan.
    fn bind_scan(
        &self,
        bound: Arc<dyn crate::operators::BoundScan>,
    ) -> Result<crate::operators::BoundScanId> {
        let _ = bound;
        Err(KrishivUnsupportedFeature {
            feature: "a Python data source, or a table its catalog plans, in this planning context"
                .to_owned(),
        }
        .into())
    }

    /// The read [`Self::bind_scan`] named.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` by default and for an unknown id.
    fn bound_scan(
        &self,
        id: crate::operators::BoundScanId,
    ) -> Result<Arc<dyn crate::operators::BoundScan>> {
        let _ = id;
        Err(crate::error::internal(
            "no bound scan in this context".to_owned(),
        ))
    }
}

/// The optimizer's [`Statistics`] read from table providers.
#[derive(Debug, Clone)]
pub struct ProviderStatistics(pub Arc<dyn TableProviderResolver>);

impl Statistics for ProviderStatistics {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        self.0.provider(scan).ok()?.statistics()
    }

    fn unique_keys(&self, scan: &Scan) -> Vec<Vec<String>> {
        self.0
            .provider(scan)
            .map(|p| p.unique_keys())
            .unwrap_or_default()
    }

    fn want_unique(&self, scan: &Scan, columns: &[String]) {
        if let Ok(p) = self.0.provider(scan) {
            p.want_unique(columns);
        }
    }

    fn unit_spread(&self, scan: &Scan, column: &str) -> Option<f64> {
        self.0.provider(scan).ok()?.unit_spread(column)
    }

    fn reads_rows_without_columns(&self, scan: &Scan) -> bool {
        self.0
            .provider(scan)
            .is_ok_and(|p| p.reads_rows_without_columns())
    }

    fn reads_variant_requests(&self, scan: &Scan) -> bool {
        self.0
            .provider(scan)
            .is_ok_and(|p| p.reads_variant_requests())
    }
}

/// A table held in memory.
#[derive(Debug, Clone)]
pub struct MemoryTable {
    schema: SchemaRef,
    /// The batches, when the table owns them. Tables registered with a
    /// relation store hold none: their scans resolve the lease's batches
    /// through the store, so the batches live once, as content-addressed
    /// IPC, instead of twice.
    batches: Vec<Batch>,
    statistics: Option<TableStats>,
    /// The relation store lease: the batches as content-addressed IPC, so
    /// workers resolve a batch range through the store instead of reading
    /// rows from the plan. Tables built without a store (tests) have none.
    relation: Option<RelationLease>,
}

impl MemoryTable {
    /// A table of `batches` (of `schema`). Its statistics are its row count.
    pub fn new(schema: SchemaRef, batches: Vec<Batch>) -> Self {
        let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
        Self {
            schema,
            batches,
            statistics: Some(TableStats {
                rows,
                ..TableStats::default()
            }),
            relation: None,
        }
    }

    /// A table of `rows` rows (of `schema`) whose batches live only in the
    /// relation store: scans resolve them through `lease`. The session
    /// registers memory tables this way, so the batches live once,
    /// memory-accounted, instead of both in the table and in the store.
    pub fn from_lease(schema: SchemaRef, rows: u64, lease: RelationLease) -> Self {
        Self {
            schema,
            batches: Vec::new(),
            statistics: Some(TableStats {
                rows,
                ..TableStats::default()
            }),
            relation: Some(lease),
        }
    }

    /// The same table reporting `statistics`.
    #[must_use]
    pub fn with_statistics(mut self, statistics: Option<TableStats>) -> Self {
        self.statistics = statistics;
        self
    }

    /// The same table resolving its batch splits through `lease`: the
    /// session's relation store entry of its batches.
    #[must_use]
    pub fn with_relation(mut self, lease: RelationLease) -> Self {
        self.relation = Some(lease);
        self
    }

    /// The relation store lease, if the table was registered with one.
    #[must_use]
    pub fn relation_lease(&self) -> Option<&RelationLease> {
        self.relation.as_ref()
    }
}

impl TableProvider for MemoryTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        // A leased table's batches live in the relation store: resolve
        // the shared batches through it, so scans read the stored copy
        // with no decode and no copy. Anything else reads the held
        // batches.
        if let Some(lease) = &self.relation {
            let store = lease.store();
            let batches = store.resolve(&lease.hash(), 0..lease.batches())?;
            return Ok(Arc::new(MemoryScan::try_new(
                Arc::clone(&self.schema),
                batches,
            )?));
        }
        Ok(Arc::new(MemoryScan::try_new(
            Arc::clone(&self.schema),
            self.batches.clone(),
        )?))
    }

    fn statistics(&self) -> Option<TableStats> {
        self.statistics.clone()
    }
}

/// A table held in one spill file (a relation cache entry on disk, design
/// P3-T083 §3.2). Its scan streams the file a batch at a time under the
/// reading query's memory ([`SpilledScan`]); the file lives as long as the
/// table and every scan built from it.
#[derive(Debug, Clone)]
pub struct SpilledTable {
    schema: SchemaRef,
    file: Arc<SpillFile>,
}

impl SpilledTable {
    /// A table of the batches in `file`, of the file's schema.
    pub fn new(file: SpillFile) -> Self {
        Self {
            schema: Arc::clone(file.schema()),
            file: Arc::new(file),
        }
    }

    /// The spill file.
    #[must_use]
    pub fn file(&self) -> &SpillFile {
        &self.file
    }
}

impl TableProvider for SpilledTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(SpilledScan::try_new(
            Arc::clone(&self.schema),
            Arc::clone(&self.file),
        )?))
    }

    fn statistics(&self) -> Option<TableStats> {
        Some(TableStats {
            rows: self.file.num_rows(),
            ..TableStats::default()
        })
    }

    fn pinned(&self) -> bool {
        true
    }
}

/// Providers by table name: the fully qualified name parts the analyzer
/// resolves to (`["spark_catalog", "default", "t"]`), compared ASCII
/// case-insensitively.
#[derive(Debug, Clone, Default)]
pub struct MemoryTables {
    tables: BTreeMap<Vec<String>, Arc<dyn TableProvider>>,
}

impl MemoryTables {
    /// No tables.
    pub fn new() -> Self {
        Self::default()
    }

    /// The same set with `provider` as the table `name`.
    #[must_use]
    pub fn with_table(mut self, name: &[&str], provider: Arc<dyn TableProvider>) -> Self {
        self.tables.insert(key(name.iter().copied()), provider);
        self
    }
}

fn key<'a>(parts: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    parts.into_iter().map(str::to_ascii_lowercase).collect()
}

impl TableProviderResolver for MemoryTables {
    fn provider(&self, scan: &Scan) -> Result<Arc<dyn TableProvider>> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return Err(KrishivUnsupportedFeature {
                feature: "reading files by path or a local relation from in-memory tables"
                    .to_owned(),
            }
            .into());
        };
        self.tables
            .get(&key(name.iter().map(String::as_str)))
            .cloned()
            .ok_or_else(|| {
                let quoted = |parts: &[String]| {
                    parts
                        .iter()
                        .map(|p| format!("`{p}`"))
                        .collect::<Vec<_>>()
                        .join(".")
                };
                let namespace = &name[..name.len().saturating_sub(1)];
                TableOrViewNotFound {
                    relation_name: quoted(name),
                    search_path: format!("[{}]", quoted(namespace)),
                }
                .into()
            })
    }
}
