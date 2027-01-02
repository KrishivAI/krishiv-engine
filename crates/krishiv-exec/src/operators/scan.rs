// SPDX-License-Identifier: Apache-2.0
//! The in-memory scan and the scan pushdown interface, which the file scan
//! ([`FileScan`](super::FileScan)) implements too.
//!
//! **Pushdown is decided once.** The planner asks a scan how far it honours
//! each filter ([`ScanPushdown::filter_pushdown`]), then builds the source
//! with every pushdown at once ([`ScanPushdown::build`]): an immutable
//! [`ScanPushdowns`], never ordered calls on a mutable builder. For a file
//! scan it becomes the format framework's immutable
//! [`ScanRequest`](krishiv_io::ScanRequest).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::{Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_io::split::FilePartition;
use krishiv_io::{
    ColumnPath, FieldMapping, FileRef, MetadataCols, PushdownExpr, RowLevel, RowSelection,
    ScanFilter, ScanGate, TakeStream,
};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::expr::Predicate;
use super::{global_ref, local_mut};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::morsel::Lane;
use crate::morsel::MorselCursor;
use crate::operator::{GlobalState, LocalState, Source};

/// How far a scan honours a pushed filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterPushdown {
    /// The scan ignores the filter: the planner keeps a `Filter` above it.
    Unsupported,
    /// The scan may drop rows that fail the filter but may still return
    /// some (for example by skipping row groups on statistics): the planner
    /// keeps the `Filter` above it. File scans never report more: their
    /// pruning keeps a superset of the matching rows.
    Inexact,
    /// Every row the scan returns satisfies the filter: the planner drops
    /// the `Filter`.
    Exact,
}

/// One filter offered to a scan: the row evaluator, over the scan's full
/// table schema, and, when the planner could translate it, the typed tree
/// that file formats prune with (statistics, dictionaries, page indexes).
#[derive(Clone, Debug)]
pub struct PushedFilter {
    /// Evaluates the filter on rows of the table schema.
    pub predicate: Arc<dyn Predicate>,
    /// The same filter as a typed predicate over the table's columns, if it
    /// can be expressed as one.
    pub expr: Option<PushdownExpr>,
    /// What the scan may drop rows by before the filter evaluates them:
    /// all of `expr` and the runtime filters, or, when a conjunct of the
    /// filter may raise, only the conjuncts written before it
    /// ([`RowLevel::Prefix`]).
    pub rows: RowLevel,
    /// The typed form of the filter's top-level conjuncts that cannot raise: what static partition pruning
    /// drops a file by. Spark evaluates a filter on partition columns on each partition value before any other
    /// conjunct runs, so the conjuncts that cannot raise prune whatever their order; one that may raise is
    /// evaluated by the filter above on the rows of every file it could raise on (`None`: none prunes).
    pub partitions: Option<PushdownExpr>,
}

impl PushedFilter {
    /// What the scan may drop rows by, over the pushed `filters` (a
    /// conjunction, in written order): every filter's typed form while none
    /// has a conjunct that may raise; at the first that has one, its prefix,
    /// and no later filter.
    #[must_use]
    pub fn row_level(filters: &[Self]) -> RowLevel {
        let mut parts = Vec::new();
        for f in filters {
            match &f.rows {
                RowLevel::Prefix(p) => {
                    parts.extend(p.iter().cloned());
                    return RowLevel::Prefix(match parts.len() {
                        0 | 1 => parts.pop(),
                        _ => Some(PushdownExpr::And(parts)),
                    });
                }
                _ => parts.extend(f.expr.iter().cloned()),
            }
        }
        RowLevel::Full
    }

    /// A filter with only a row evaluator (no pruning).
    #[must_use]
    pub fn opaque(predicate: Arc<dyn Predicate>) -> Self {
        Self {
            predicate,
            expr: None,
            rows: RowLevel::Full,
            partitions: None,
        }
    }

    /// A filter with its typed form, none of whose conjuncts may raise.
    #[must_use]
    pub fn typed(predicate: Arc<dyn Predicate>, expr: PushdownExpr) -> Self {
        Self {
            predicate,
            partitions: Some(expr.clone()),
            expr: Some(expr),
            rows: RowLevel::Full,
        }
    }
}

/// File-relative row selections (deletion vectors, positional deletes) by
/// file, for scans whose format honours them.
pub trait FileSelections: Send + Sync + fmt::Debug {
    /// The rows of `file` to read, or `None` for all of them.
    fn selection(&self, file: &FileRef) -> Option<RowSelection>;
}

/// Everything the planner pushes into one scan, decided at once. Build it
/// with struct-update syntax over [`ScanPushdowns::default`], so new
/// pushdowns keep the default for planners that do not know them.
#[derive(Clone, Debug, Default)]
pub struct ScanPushdowns {
    /// Columns to read, in output order; nested struct fields allowed
    /// (nested-schema pruning). `None` reads every column of the table.
    pub projection: Option<Vec<ColumnPath>>,
    /// Filters (a conjunction), each over the table schema.
    pub filters: Vec<PushedFilter>,
    /// At most this many rows are needed (a `LIMIT` with no operator that
    /// drops rows in between). A hint: the scan may stop early but returns
    /// whole batches. Ignored while filters are pushed (the `Filter` above
    /// the scan may drop rows).
    pub limit: Option<u64>,
    /// Runtime filters (join build sides; design P2-T163), attached by the
    /// planner after the scan is built and read when it starts running:
    /// file scans prune splits, row groups and rows with them, the
    /// in-memory scan rows.
    pub dynamic: super::RuntimeFilters,
    /// Rows to read per file; only for scans that
    /// [support](ScanPushdown::supports_selection) it.
    pub selection: Option<Arc<dyn FileSelections>>,
    /// How table columns find file columns.
    pub mapping: FieldMapping,
    /// `_metadata` columns to append (file scans).
    pub metadata: MetadataCols,
    /// Append the row id: [`ROW_FILE_COLUMN`](super::ROW_FILE_COLUMN) and
    /// [`ROW_POSITION_COLUMN`](super::ROW_POSITION_COLUMN), which
    /// [`ScanPushdown::take`] reads the row back by. Only for a scan that
    /// [`supports_take`](ScanPushdown::supports_take).
    pub row_id: bool,
    /// Read each input partition whole, by one driver, in order, and tag
    /// its batches with the partition's index ([`Batch::split`]): a
    /// `TABLESAMPLE` above draws partition `i`'s rows from its own stream
    /// in row order, however many drivers run. File scans honour it; an
    /// in-memory scan's morsels are already read so.
    pub partition_order: bool,
    /// The key column of a sorted-runs aggregate above, and the cell the
    /// scan fills with its row groups' key bounds when it starts (design
    /// `P3-sortagg-morsel-runs.md` §2). Scans that cannot prove bounds
    /// leave the cell unfilled, which reads as no proof.
    pub sorted_bounds: Option<super::SortedBoundsTarget>,
    /// Variant extractions (design 0.4-VS1 §3): each named variant column
    /// is returned as the struct of its fields. Only for a scan that
    /// [`supports_variant_requests`](ScanPushdown::supports_variant_requests).
    pub variant_requests: Vec<krishiv_io::VariantRequest>,
    /// The query's top-k by vector distance (ADR 0047): the scan returns
    /// the candidate rows it promised in
    /// [`vector_top_k`](ScanPushdown::vector_top_k) for this request, with
    /// these filters applied first.
    pub vector_top_k: Option<super::VectorTopK>,
    /// Predicates on fields of `variant_requests`, which may only skip row groups.
    pub variant_predicates: Vec<krishiv_io::PushdownExpr>,
}

/// The rows of one file [`ScanPushdown::take`] reads.
#[derive(Debug)]
pub struct TakeRows {
    /// The file, with the version the row ids were made from.
    pub file: FileRef,
    /// File-relative positions.
    pub rows: Vec<u64>,
    /// Columns to read.
    pub projection: Vec<ColumnPath>,
    /// Pays for the read's buffers.
    pub mem: Reservation,
    /// The query's decode budget.
    pub gate: Arc<ScanGate>,
    /// The query's read budget (`krishiv.query.maxScanBytes`): the take's reads charge it.
    pub reads: Option<Arc<krishiv_io::ReadBudget>>,
}

/// What a planner can push into a scan. Implemented by scan factories: the
/// in-memory [`MemoryScan`] and the file scan
/// ([`FileScan`](super::FileScan)), which builds a
/// [`FileScanSource`](super::FileScanSource).
pub trait ScanPushdown: Send + Sync {
    /// The schema projections and filters refer to.
    fn table_schema(&self) -> SchemaRef;
    /// How far a scan built with `filter` honours it. The planner keeps the
    /// `Filter` above the scan unless this is [`FilterPushdown::Exact`].
    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown;
    /// Whether a query that references exactly the table columns `referenced` (the columns the plan
    /// above the scan reads, not the one a scan keeps only to count rows) reads nothing but the
    /// JSON/CSV corrupt-record column, which Spark refuses (`QUERY_ONLY_CORRUPT_RECORD_COLUMN`).
    /// The default is false: only JSON and CSV file scans have such a column.
    fn only_reads_corrupt_record(&self, referenced: &[&str]) -> bool {
        let _ = referenced;
        false
    }
    /// Whether `column` is a partition column of the table: a value per
    /// file, so a runtime filter on it can skip whole files (Spark's dynamic
    /// partition pruning targets only such columns). The default is false.
    fn is_partition_column(&self, column: &ColumnPath) -> bool {
        let _ = column;
        false
    }
    /// Whether [`ScanPushdowns::selection`] is honoured.
    fn supports_selection(&self) -> bool {
        false
    }
    /// Whether [`ScanPushdowns::variant_requests`] is honoured. The
    /// default is false: the scan would return the variant itself.
    fn supports_variant_requests(&self) -> bool {
        false
    }
    /// How far the scan can serve `request` over the rows that pass
    /// `filters` (each one the scan honours exactly). A scan that applies
    /// a filter after its index search must answer for the filtered rows.
    /// The answer must be the same on every worker, and the same when
    /// [`ScanPushdowns::vector_top_k`] is built. The default is
    /// [`Unsupported`](super::VectorTopKSupport::Unsupported).
    fn vector_top_k(
        &self,
        request: &super::VectorTopK,
        filters: &[PushedFilter],
    ) -> super::VectorTopKSupport {
        let _ = (request, filters);
        super::VectorTopKSupport::Unsupported
    }
    /// The source reading `pushdowns`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a projection path that does not exist or a
    /// selection the scan cannot honour.
    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>>;
    /// Whether the planner must use [`Self::decide`] instead of [`Self::filter_pushdown`]: the scan sees
    /// every conjunct at once, once per physical plan. Default false.
    fn decides_once(&self) -> bool {
        false
    }
    /// Whether a scan that decides once is asked even when it has nothing to decide: with no filter over it, or
    /// under a security barrier, whose filter is never offered. [`Self::decide`] then gets no conjunct and binds
    /// the read. For a scan that can only read through its [`BoundScan`](super::BoundScan), such as one whose
    /// files a catalog plans just before the query runs. Default false.
    fn decides_without_filter(&self) -> bool {
        false
    }
    /// Whether a scan that decides once is offered its filter whole, as one conjunct and with nothing inferred,
    /// instead of Spark's list of conjuncts. For a scan that takes none of them: what it leaves is then the
    /// filter as written, whose conjuncts keep their order (an error one of them raises stays, and a row the
    /// one before it drops still raises none). Default false.
    fn decides_whole_filter(&self) -> bool {
        false
    }
    /// Decides every conjunct at once, once per physical plan, and only when the query has a filter over the scan or
    /// [`Self::decides_without_filter`] (the planner does not call it otherwise: Spark's `explain()` of an unfiltered
    /// scan calls nothing).
    /// May run user code; never reads rows.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` by default; whatever the scan's planning raises.
    fn decide(
        &self,
        conjuncts: &[super::OfferedConjunct],
        projection: &[ColumnPath],
    ) -> Result<super::ScanDecision> {
        let _ = (conjuncts, projection);
        Err(internal("this scan does not decide once".to_owned()))
    }
    /// The same scan reading exactly `files` in `partitions` (split file
    /// indexes refer to the files), as a distributed task does. The default
    /// refuses: only file scans honour it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a scan that does not read files.
    fn with_file_splits(
        &self,
        files: Vec<FileRef>,
        partitions: Vec<FilePartition>,
    ) -> Result<Arc<dyn ScanPushdown>> {
        let _ = (files, partitions);
        Err(internal("this scan does not read files".to_owned()))
    }
    /// How a driver shares this scan's rows out over the tasks of a stage:
    /// its listed files and the partitions a local run reads, which
    /// [`Self::with_file_splits`] takes back. `None` (the default) for a scan
    /// that cannot be dealt: its stage runs as one task.
    fn deal(&self) -> Option<crate::physical::ScanDeal> {
        None
    }
    /// The same scan reading exactly `batches`, as a distributed task does.
    /// The default refuses: only in-memory scans honour it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a scan that does not read in-memory batches.
    fn with_memory_batches(&self, batches: Vec<Batch>) -> Result<Arc<dyn ScanPushdown>> {
        let _ = batches;
        Err(internal(
            "this scan does not read in-memory batches".to_owned(),
        ))
    }
    /// Whether rows of this scan can be read again by position
    /// ([`Self::take`]): the same read a second time gives the same rows.
    fn supports_take(&self) -> bool {
        false
    }
    /// Whether `column` is read from the files, so [`Self::take`] can read
    /// it (a partition column comes from the path).
    fn in_files(&self, column: &str) -> bool {
        let _ = column;
        false
    }
    /// Opens a read of `projection` at `rows` of `file`, in position order.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a scan that can't; any error opening the file.
    fn take(&self, take: TakeRows) -> BoxFuture<'_, Result<TakeStream>> {
        let _ = take;
        Box::pin(std::future::ready(Err(internal(
            "this scan can't read rows by position".to_owned(),
        ))))
    }
    /// What `EXPLAIN` adds to the scan's line for a scan built with
    /// `pushdowns` (for example a table format's snapshot and file counts),
    /// after its columns and pushed filters. The default adds nothing.
    fn explain(&self, pushdowns: &ScanPushdowns) -> Option<String> {
        let _ = pushdowns;
        None
    }
    /// The schema of the batches a source built with `pushdowns` returns,
    /// without building it (planning reads it; the source is built when the
    /// plan is instantiated). The default builds the source.
    ///
    /// # Errors
    /// As [`Self::build`].
    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        Ok(self.build(pushdowns.clone())?.schema())
    }
}

/// Scans batches held in memory. A morsel is a run of consecutive batches
/// of about `krishiv.exec.morsel.rows` rows; the source slices (zero-copy)
/// batches larger than `krishiv.exec.batchSize` so a downstream `LIMIT`
/// never reads more than one such batch past its limit. Pushed filters are
/// applied before the projection and honoured exactly; nested projections
/// prune struct fields; a pushed limit stops the scan once that many rows
/// were returned. Runtime filters drop rows after the pushed filters and
/// before the projection (the row stage, with its adaptive switch-off);
/// field mapping does not apply
/// to in-memory data; row selections and `_metadata` columns are refused.
///
/// One piece is returned per call, possibly with no rows after a pushed
/// filter, so the driver reaches a batch boundary after every piece read.
/// Reports the morsels claimed per driver
/// ([`Source::morsels_claimed`]).
#[derive(Debug)]
pub struct MemoryScan {
    table: SchemaRef,
    batches: Arc<[Batch]>,
    projection: Option<Vec<ColumnPath>>,
    filters: Vec<Arc<dyn Predicate>>,
    limit: Option<u64>,
    output: SchemaRef,
    rows_read: AtomicU64,
    runtime: super::RuntimeFilters,
    /// Something that lives as long as the batches do (a memory reservation); shared by every scan
    /// derived from this one.
    guard: Option<Arc<dyn std::any::Any + Send + Sync>>,
    /// Its name in metrics: `MemoryScan`, or what [`Self::named`] gave it.
    name: &'static str,
    /// The bytes a source read to make these batches (a Python data source), charged to the read
    /// budget of each query that scans them (`krishiv.query.maxScanBytes`); shared by every scan
    /// derived from this one. `None` for an in-memory table, which reads nothing from storage.
    read_charge: Option<Arc<ReadCharge>>,
}

/// The bytes a [`MemoryScan`]'s batches cost to read, and the budgets already charged for them, so
/// a query whose plan scans them from several nodes pays once.
struct ReadCharge {
    bytes: u64,
    charged: std::sync::Mutex<Vec<std::sync::Weak<krishiv_io::ReadBudget>>>,
}

impl fmt::Debug for ReadCharge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadCharge")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl ReadCharge {
    /// Charges `budget` the bytes unless it has been charged already.
    fn charge(&self, budget: &Arc<krishiv_io::ReadBudget>) {
        {
            // A poisoned list only means a panic elsewhere; charging again is the safe side.
            let mut charged = self
                .charged
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            charged.retain(|w| w.strong_count() > 0);
            if charged
                .iter()
                .any(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(budget)))
            {
                return;
            }
            charged.push(Arc::downgrade(budget));
        }
        // Outside the lock: the charge may cancel the query.
        budget.charge(self.bytes);
    }
}

pub(super) struct ScanGlobal {
    pub(super) cursor: MorselCursor,
    pub(super) morsels: Vec<Range<usize>>,
    pub(super) batch_rows: usize,
    /// Rows returned by every driver (for a pushed limit).
    pub(super) returned: AtomicU64,
    /// Runtime filters on the table's columns.
    pub(super) runtime: Vec<ScanFilter>,
}

pub(super) struct ScanLocal {
    /// Batches of the claimed morsel not fully read yet.
    pub(super) batches: Range<usize>,
    /// Rows already read of `batches.start`.
    pub(super) offset: usize,
    pub(super) claimed: u64,
    /// The claim ordinal of the current morsel.
    pub(super) position: Option<u64>,
    /// The runtime filters' row stage.
    pub(super) rows: super::ScanRows,
    /// The claimed morsel's split (the driver's partition before the first
    /// claim): pushed filters evaluate stateful functions in it (see [`Predicate::evaluate_in`]).
    pub(super) partition: u32,
    /// The lane and the claims made, for a logical-partition driver
    /// (T094 G1).
    pub(super) lane: Option<Lane>,
    pub(super) taken: usize,
    /// The first partition id of the scan's group member.
    pub(super) base: u32,
}

impl MemoryScan {
    /// A scan of every column of `batches`, all of schema `table`. Build a
    /// scan with pushdowns from it with [`Self::with_pushdowns`] (or
    /// [`ScanPushdown::build`]).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a batch's fields differ from `table`'s.
    pub fn try_new(table: SchemaRef, batches: Vec<Batch>) -> Result<Self> {
        if let Some(bad) = batches
            .iter()
            .find(|b| b.schema().fields() != table.fields())
        {
            return Err(internal(format!(
                "scan batch has fields {:?}, expected {:?}",
                bad.schema().fields(),
                table.fields()
            )));
        }
        Ok(Self {
            output: Arc::clone(&table),
            table,
            batches: batches.into(),
            projection: None,
            filters: Vec::new(),
            limit: None,
            rows_read: AtomicU64::new(0),
            runtime: super::RuntimeFilters::default(),
            guard: None,
            name: "MemoryScan",
            read_charge: None,
        })
    }

    /// This scan, under `name` in metrics: a source of rows that are no table's, whose name must not
    /// end in `Scan` (the query totals count the rows of every source named so).
    #[must_use]
    pub(crate) fn named(mut self, name: &'static str) -> Self {
        self.name = name;
        self
    }

    /// This scan, keeping `guard` alive for as long as it (or a scan derived from it) lives: the
    /// way a memory reservation follows the batches it counts.
    #[must_use]
    pub fn with_guard(mut self, guard: Arc<dyn std::any::Any + Send + Sync>) -> Self {
        self.guard = Some(guard);
        self
    }

    /// This scan, whose batches a source read `bytes` to make (a Python data source): each query
    /// scanning them is charged those bytes once, against `krishiv.query.maxScanBytes`, when its
    /// first scan of them starts. An in-memory table's scan is never charged.
    #[must_use]
    pub fn with_read_bytes(mut self, bytes: u64) -> Self {
        self.read_charge = Some(Arc::new(ReadCharge {
            bytes,
            charged: std::sync::Mutex::new(Vec::new()),
        }));
        self
    }

    /// A scan of the same batches reading `pushdowns` (which replace this
    /// scan's own). The batches are shared, not copied.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a projected path does not exist, or a selection
    /// or `_metadata` columns are pushed (in-memory batches have no files).
    pub fn with_pushdowns(&self, pushdowns: ScanPushdowns) -> Result<Self> {
        let output = self.output_for(&pushdowns)?;
        let filters: Vec<Arc<dyn Predicate>> = pushdowns
            .filters
            .iter()
            .map(|f| Arc::clone(&f.predicate))
            .collect();
        Ok(Self {
            table: Arc::clone(&self.table),
            batches: Arc::clone(&self.batches),
            projection: pushdowns.projection,
            limit: pushdowns.limit.filter(|_| filters.is_empty()),
            filters,
            output,
            rows_read: AtomicU64::new(0),
            runtime: pushdowns.dynamic,
            guard: self.guard.clone(),
            name: self.name,
            read_charge: self.read_charge.clone(),
        })
    }

    /// The output schema of a scan with `pushdowns`, after rejecting those
    /// an in-memory scan cannot honour (`build` and `output_schema` alike).
    fn output_for(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        if pushdowns.selection.is_some() {
            return Err(internal(
                "an in-memory scan cannot honour a row selection".to_owned(),
            ));
        }
        if pushdowns.metadata != MetadataCols::default() {
            return Err(internal(
                "an in-memory scan has no _metadata columns".to_owned(),
            ));
        }
        match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.table, paths),
            None => Ok(Arc::clone(&self.table)),
        }
    }

    /// Rows read from memory so far, by every driver, before filtering.
    pub fn rows_read(&self) -> u64 {
        self.rows_read.load(Ordering::Relaxed)
    }

    /// Reads the next piece of the claimed (non-empty) morsel, filtered and
    /// projected.
    pub(super) fn next_piece(
        &self,
        local: &mut ScanLocal,
        batch_rows: usize,
        partition: u32,
    ) -> Result<Batch> {
        let batch = self
            .batches
            .get(local.batches.start)
            .ok_or_else(|| internal("morsel beyond the scan's batches".to_owned()))?;
        let rows = batch.num_rows();
        let take = batch_rows.min(rows - local.offset);
        let piece = if local.offset == 0 && take == rows {
            batch.clone()
        } else {
            batch.slice(local.offset, take)?
        };
        local.offset += take;
        if local.offset >= rows {
            local.batches.start += 1;
            local.offset = 0;
        }
        self.rows_read.fetch_add(take as u64, Ordering::Relaxed);
        let mut piece = piece;
        for filter in &self.filters {
            if piece.num_rows() == 0 {
                break;
            }
            // Spark's index of the morsel's partition: a `UNION ALL` branch
            // numbers its own from 0, as a `Filter` above the scan does.
            let mask = filter.evaluate_in(piece.data(), partition.wrapping_sub(local.base))?;
            piece = piece.filter(&mask)?;
        }
        // After the pushed filters, as Spark evaluates a runtime filter
        // last: a row it drops would never reach a filter conjunct that
        // may raise.
        if piece.num_rows() > 0
            && let Some(mask) = local.rows.mask(piece.data())?
        {
            piece = piece.filter(&mask)?;
        }
        match &self.projection {
            Some(paths) => {
                let (data, weights) = piece.into_parts();
                let data = krishiv_io::project_batch(&data, paths)?;
                Ok(Batch::with_weights(data, weights)?)
            }
            None => Ok(piece),
        }
    }

    pub(super) fn next_batch(
        &self,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<Option<Batch>> {
        let g = global_ref::<ScanGlobal>(global, "MemoryScan")?;
        let local = local_mut::<ScanLocal>(local, "MemoryScan")?;
        if self
            .limit
            .is_some_and(|l| g.returned.load(Ordering::Relaxed) >= l)
        {
            return Ok(None);
        }
        if local.batches.is_empty() {
            let Some((ordinal, m)) = g.cursor.claim_for(local.lane, &mut local.taken) else {
                return Ok(None);
            };
            local.position = Some(ordinal);
            local.batches = g
                .morsels
                .get(m)
                .cloned()
                .ok_or_else(|| internal(format!("morsel {m} out of {}", g.morsels.len())))?;
            local.offset = 0;
            local.claimed += 1;
            // Stateful functions draw from the morsel's split, not from the
            // driver that claimed it (Spark's partition index).
            local.partition = local
                .base
                .saturating_add(u32::try_from(m).unwrap_or(u32::MAX));
            // Runtime filter decisions are per morsel (the partition here).
            local.rows.start_partition();
        }
        // One piece per call, even an empty input batch or one a pushed
        // filter emptied: the driver must reach a batch boundary (cancel,
        // abort and spill checks) after every piece read.
        let partition = local.partition;
        let piece = self
            .next_piece(local, g.batch_rows, partition)?
            .with_split(Some(partition));
        g.returned
            .fetch_add(piece.num_rows() as u64, Ordering::Relaxed);
        Ok(Some(piece))
    }
}

/// The projection a scan is asked for: `projection`, unless `table` repeats a column name and the
/// projection is every column in table order, which names none (a projection by name cannot tell
/// two columns of one name apart: a Connect `createDataFrame` with a repeated name). A subset stays
/// by name: Spark refuses a reference to a repeated name as ambiguous at analysis.
pub(crate) fn named_projection(
    table: &Schema,
    projection: &[ColumnPath],
) -> Option<Vec<ColumnPath>> {
    let fields = table.fields();
    let repeated = fields
        .iter()
        .enumerate()
        .any(|(i, f)| fields[..i].iter().any(|g| g.name() == f.name()));
    let whole = repeated
        && projection.len() == fields.len()
        && projection
            .iter()
            .zip(fields.iter())
            .all(|(p, f)| p.0.len() == 1 && p.root() == f.name().as_str());
    if whole {
        None
    } else {
        Some(projection.to_vec())
    }
}

impl ScanPushdown for MemoryScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.table)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Exact
    }

    fn with_memory_batches(&self, batches: Vec<Batch>) -> Result<Arc<dyn ScanPushdown>> {
        if let Some(bad) = batches
            .iter()
            .find(|b| b.schema().fields() != self.table.fields())
        {
            return Err(internal(format!(
                "scan batch has fields {:?}, expected {:?}",
                bad.schema().fields(),
                self.table.fields()
            )));
        }
        Ok(Arc::new(Self {
            table: Arc::clone(&self.table),
            batches: batches.into(),
            projection: self.projection.clone(),
            filters: self.filters.clone(),
            limit: self.limit,
            output: Arc::clone(&self.output),
            rows_read: AtomicU64::new(0),
            runtime: self.runtime.clone(),
            guard: None,
            name: self.name,
            // Batches given here, not read from the scan's source.
            read_charge: None,
        }))
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        Ok(Arc::new(self.with_pushdowns(pushdowns)?))
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        self.output_for(pushdowns)
    }
}

impl Source for MemoryScan {
    fn name(&self) -> &'static str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        if let (Some(charge), Some(budget)) = (&self.read_charge, ctx.query().read_budget()) {
            charge.charge(budget);
        }
        let config = ctx.query().config();
        let morsel_rows = config.morsel_rows.max(1);
        let mut morsels = Vec::new();
        let (mut start, mut rows) = (0, 0usize);
        for (i, b) in self.batches.iter().enumerate() {
            rows += b.num_rows();
            if rows >= morsel_rows {
                morsels.push(start..i + 1);
                (start, rows) = (i + 1, 0);
            }
        }
        if start < self.batches.len() {
            morsels.push(start..self.batches.len());
        }
        Ok(Arc::new(ScanGlobal {
            cursor: MorselCursor::new(morsels.len(), config.seed),
            morsels,
            batch_rows: config.batch_size.max(1),
            returned: AtomicU64::new(0),
            runtime: self.runtime.scan_filters(&self.table),
        }))
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        global_ref::<ScanGlobal>(global, "MemoryScan").map_or(1, |g| g.morsels.len().max(1))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<ScanGlobal>(global, "MemoryScan")?;
        Ok(Box::new(ScanLocal {
            batches: 0..0,
            offset: 0,
            claimed: 0,
            position: None,
            rows: self
                .runtime
                .scan_stage(&g.runtime, &self.table, ctx.partition()),
            partition: ctx.partition(),
            lane: ctx.lane(),
            taken: 0,
            base: ctx.partition_base(),
        }))
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        // A pushed-down LIMIT stops all drivers at a shared row count, which
        // depends on timing.
        if self.limit.is_some() {
            return None;
        }
        global_ref::<ScanGlobal>(global, "MemoryScan")
            .ok()
            .map(|g| g.morsels.len().max(1))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(std::future::ready(self.next_batch(local, global)))
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<ScanLocal>().map_or(0, |l| l.claimed)
    }

    fn reports_positions(&self) -> bool {
        true
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local.downcast_ref::<ScanLocal>().and_then(|l| l.position)
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.runtime.extra_metrics()
    }
}

/// The `_metadata` fields a resolved scan outputs (its last column).
#[must_use]
pub(crate) fn scan_metadata(scan: &krishiv_plan::Scan) -> MetadataCols {
    let mut cols = MetadataCols::default();
    let Some(krishiv_types::DataType::Struct(fields)) =
        scan.metadata_column().map(|c| &c.data_type)
    else {
        return cols;
    };
    for f in fields.fields() {
        match f.name() {
            "file_path" => cols.file_path = true,
            "file_name" => cols.file_name = true,
            "file_size" => cols.file_size = true,
            "file_block_start" => cols.file_block_start = true,
            "file_block_length" => cols.file_block_length = true,
            "file_modification_time" => cols.file_modification_time = true,
            "row_index" => cols.row_index = true,
            _ => {}
        }
    }
    cols
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_io::ColumnPath;

    use super::named_projection;

    fn table(names: &[&str]) -> Schema {
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int32, true))
                .collect::<Vec<_>>(),
        )
    }

    fn paths(paths: &[&[&str]]) -> Vec<ColumnPath> {
        paths
            .iter()
            .map(|p| ColumnPath(p.iter().map(|s| (*s).to_owned()).collect()))
            .collect()
    }

    #[test]
    fn only_a_whole_read_of_a_table_with_a_repeated_name_drops_the_names() {
        let repeated = table(&["s", "s"]);
        assert!(named_projection(&repeated, &paths(&[&["s"], &["s"]])).is_none());
        for kept in [
            paths(&[&["s", "x"], &["s"]]),
            paths(&[&["s"]]),
            paths(&[&["s"], &["t"]]),
        ] {
            assert_eq!(named_projection(&repeated, &kept), Some(kept.clone()));
        }
        let reordered = table(&["a", "b", "a"]);
        let kept = paths(&[&["b"], &["a"], &["a"]]);
        assert_eq!(named_projection(&reordered, &kept), Some(kept.clone()));
        let unique = table(&["a", "b"]);
        let kept = paths(&[&["a"], &["b"]]);
        assert_eq!(named_projection(&unique, &kept), Some(kept.clone()));
    }
}
