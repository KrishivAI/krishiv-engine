// SPDX-License-Identifier: Apache-2.0
//! Row-level changes to a table: `DELETE`, `UPDATE` and `MERGE` (design `P3-PR-DML-row-level.md`, T021 note §6.1).
//!
//! A table that can change rows offers a [`RowLevelTable`] for an operation
//! ([`TableProvider::row_level`](super::TableProvider::row_level)). The session plans the change
//! as two queries over one pinned snapshot: one finds the files holding a row the condition hits
//! (scan rows carry `_krishiv_row_file` and `_krishiv_row_index`), the other rewrites those files
//! into the table's [`rewriter`](RowLevelTable::rewriter), whose finalize commits the swap. A
//! table without one keeps Spark's v1 refusal.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_io::{ColumnPath, FilterId};
use krishiv_plan::Expr;
use krishiv_types::batch::Batch;

use super::table::TableIdentity;
use super::table_base::{ReadContext, TableBase, TableVersion};
use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{GlobalState, LocalState, Sink, Source};
use crate::operators::{
    FilterPushdown, PushedFilter, ROW_FILE_COLUMN, ROW_POSITION_COLUMN, ScanPushdown, ScanPushdowns,
};

/// The statement that changes rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RowLevelOperation {
    /// `DELETE FROM`.
    Delete,
    /// `UPDATE ... SET`.
    Update,
    /// `MERGE INTO`.
    Merge,
}

impl RowLevelOperation {
    /// The statement's name as Spark's errors print it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Update => "UPDATE",
            Self::Merge => "MERGE INTO",
        }
    }
}

/// How `MERGE` treats a target row that more than one source row matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CardinalityRule {
    /// Delta's `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`, waived when the only
    /// matched clause is one unconditional `DELETE`.
    DeltaWithUnconditionalDeleteExemption,
    /// Spark's `MERGE_CARDINALITY_VIOLATION`, what Iceberg tables raise in Spark.
    SparkMergeCardinality,
    /// No error: the table's rewriter is given every match and keeps one row per key, as Hudi does. Hudi
    /// 1.2.1 in Spark leaves or updates rows that a `DELETE` clause matched, so that clause is refused
    /// unless `deletes`. `NOT MATCHED BY SOURCE` is refused too.
    TableCombines {
        /// Whether a `DELETE` clause works when it is the only `MATCHED` one and has no condition.
        deletes: bool,
    },
}

/// The two row lineage columns of a table that keeps row ids (Iceberg format version 3): nullable
/// `LONG`s the scan offers by name and a rewrite carries right after the table's columns.
///
/// A row the statement only moves keeps both values as read. An updated row keeps its row id and
/// has a NULL sequence number (the commit's own); an inserted row has both NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RowLineage {
    /// The column with the row's id.
    pub row_id: &'static str,
    /// The column with the sequence number of the row's last change.
    pub last_updated: &'static str,
}

impl RowLineage {
    /// The lineage columns named `row_id` and `last_updated`.
    #[must_use]
    pub const fn new(row_id: &'static str, last_updated: &'static str) -> Self {
        Self {
            row_id,
            last_updated,
        }
    }
}

/// What a [`RowLevelTable`] can do. Copy-on-write is always offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RowLevelCapabilities {
    /// A `DELETE` or `UPDATE` records its changed rows as deletes in one query over the snapshot,
    /// without a find query (Iceberg position deletes; krishiv-session `run_merge_on_read`).
    /// Delta's deletion vectors use [`RowLevelTable::merge_on_read`] instead.
    pub merge_on_read: bool,
    /// The table's commit records the write's `krishiv.write.idempotencyKey` and a commit whose key
    /// the snapshot already has writes nothing (E34); a table without it refuses a key.
    pub idempotent_commit: bool,
    /// A new value is cast to its column's type whatever the two types are, and a value that does
    /// not cast fails while the statement runs (delta-spark's `castIfNeeded`). Otherwise a type
    /// Spark's store assignment does not allow is refused before the statement runs.
    pub run_time_store_casts: bool,
    /// `MERGE`'s multiple-match check.
    pub cardinality: CardinalityRule,
    /// The row lineage columns every rewrite of the table carries; `None`: it keeps no row ids.
    /// An insert-only `MERGE` ([`INSERT_ONLY_OPTION`]) is an append and carries none.
    pub row_lineage: Option<RowLineage>,
}

impl RowLevelCapabilities {
    /// Copy-on-write only, with `cardinality` for `MERGE`.
    #[must_use]
    pub fn copy_on_write(cardinality: CardinalityRule) -> Self {
        Self {
            merge_on_read: false,
            idempotent_commit: false,
            run_time_store_casts: false,
            cardinality,
            row_lineage: None,
        }
    }
}

/// The rewrite option that marks a merge-on-read rewrite (value `true`; see
/// [`RowLevelTable::merge_on_read`]).
pub const MERGE_ON_READ_OPTION: &str = "__krishiv_row_level_merge_on_read";

/// The rewrite option that marks a `MERGE` with only `WHEN NOT MATCHED` clauses (value `true`).
/// Under [`CardinalityRule::SparkMergeCardinality`] the table commits it as an append, with no
/// conflict check, as Spark plans it; one that does not read the option runs its checked rewrite,
/// which is correct but conflicts with more commits. Under [`CardinalityRule::TableCombines`] the
/// rows may carry addresses, all NULL, and the option says that none of them replaces a stored row.
pub const INSERT_ONLY_OPTION: &str = "__krishiv_row_level_insert_only";

/// The last column of a merge-on-read rewrite's rows (`BOOLEAN`, never NULL): whether the row's
/// table columns are written as a new row. It follows [`ROW_FILE_COLUMN`] and
/// [`ROW_POSITION_COLUMN`], which name the target row the statement deletes or replaces (both
/// NULL for an inserted row).
pub const ROW_WRITE_COLUMN: &str = "__krishiv_row_write";

/// The counts of one row-level statement, for its result rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RowLevelCounts {
    /// Rows the statement deleted, updated or inserted.
    pub affected: u64,
    /// Rows a `MERGE` updated.
    pub updated: u64,
    /// Rows a `MERGE` deleted.
    pub deleted: u64,
    /// Rows a `MERGE` inserted.
    pub inserted: u64,
}

impl RowLevelCounts {
    /// The counts of a `DELETE` or `UPDATE` that changed `affected` rows.
    #[must_use]
    pub fn affected(affected: u64) -> Self {
        Self {
            affected,
            ..Self::default()
        }
    }
}

/// What a copy-on-write rewrite asks of a table.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RowLevelWrite {
    /// The statement.
    pub op: RowLevelOperation,
    /// The target as Spark's errors print it.
    pub table_name: String,
    /// The schema of the rows the sink receives: the table's columns.
    pub input_schema: SchemaRef,
    /// The files the rewrite replaces: values of `_krishiv_row_file` (the scan's encoded file
    /// references), each once.
    pub touched: Vec<Vec<u8>>,
    /// The statement's condition, for the table's conflict check (`None`: every row was read).
    pub read_filter: Option<Arc<Expr>>,
    /// The statement's options (`WITH (...)`), keys as written.
    pub options: BTreeMap<String, String>,
    /// The idempotency key of the commit.
    pub write_id: Option<String>,
    /// The table as the planner pinned it, with the isolation level read at planning
    /// (commit protocol §4).
    pub base: TableBase,
    /// What the statement read from its own target at the base; `None`: no scan of the
    /// target, so no conflict validation.
    pub read: Option<ReadContext>,
    /// The statement's condition as its analysis resolved it, for a table that validates a
    /// commit against concurrent ones by it (Iceberg): the condition itself, not the
    /// `coalesce((condition), false)` a rewrite filters by. `None`: the statement may have read
    /// any row.
    pub conflict_filter: Option<Arc<Expr>>,
    /// The target's columns as [`Self::conflict_filter`] reads them, matched by id, each under
    /// the table's own name for it at planning (never the statement's spelling).
    pub conflict_columns: Vec<krishiv_plan::BoundColumn>,
}

impl RowLevelWrite {
    /// A rewrite of `touched` in `table_name` by `op`, with no options, no write id, an
    /// [`TableVersion::Absent`] base (set by [`Self::with_base`]) and no read context.
    #[must_use]
    pub fn new(
        op: RowLevelOperation,
        table_name: impl Into<String>,
        input_schema: SchemaRef,
        touched: Vec<Vec<u8>>,
        read_filter: Option<Arc<Expr>>,
    ) -> Self {
        Self {
            op,
            table_name: table_name.into(),
            input_schema,
            touched,
            read_filter,
            options: BTreeMap::new(),
            write_id: None,
            base: TableBase::new(TableVersion::Absent),
            read: None,
            conflict_filter: None,
            conflict_columns: Vec::new(),
        }
    }

    /// This rewrite with its resolved condition and the target's columns it reads
    /// ([`Self::conflict_filter`], [`Self::conflict_columns`]); without either, neither.
    #[must_use]
    pub fn with_conflict_filter(
        mut self,
        filter: Option<Arc<Expr>>,
        columns: Vec<krishiv_plan::BoundColumn>,
    ) -> Self {
        (self.conflict_filter, self.conflict_columns) = match filter {
            Some(filter) if !columns.is_empty() => (Some(filter), columns),
            _ => (None, Vec::new()),
        };
        self
    }

    /// This rewrite against `base`.
    #[must_use]
    pub fn with_base(mut self, base: TableBase) -> Self {
        self.base = base;
        self
    }

    /// This rewrite with what the statement read of its target.
    #[must_use]
    pub fn with_read(mut self, read: Option<ReadContext>) -> Self {
        self.read = read;
        self
    }
}

/// A problem a row-level statement found, for the table to raise in its own terms
/// ([`RowLevelTable::error`]): a table format may raise its own classes where Spark's
/// analyzer would raise another (delta-spark's `DELTA_*` classes).
#[derive(Debug)]
#[non_exhaustive]
pub enum RowLevelProblem<'a> {
    /// A name of the statement that does not resolve: the analyzer's error.
    Unresolved(&'a KrishivError),
    /// A non-deterministic condition: `what` names it as delta-spark does (`search condition`,
    /// `DELETE condition`), `condition` is its text as written.
    NonDeterministic {
        /// The condition's role.
        what: &'a str,
        /// The condition as written.
        condition: &'a str,
    },
    /// A condition holding a subquery.
    Subquery {
        /// The condition's role.
        what: &'a str,
        /// The condition as written.
        condition: &'a str,
    },
    /// A `MERGE` `UPDATE` clause sets a column twice, or an `UPDATE` sets a struct together with
    /// one of its own fields: the keys concerned as written, in order
    /// (Spark's `DUPLICATE_ASSIGNMENTS` by default).
    DuplicateAssignment {
        /// The repeated keys.
        columns: &'a [String],
    },
    /// A `MERGE` `INSERT` clause names a column twice (refused by default).
    DuplicateInsertColumn,
    /// An error raised while the rewrite ran: `overflow` is the assigned column whose
    /// store-assignment cast can overflow, when the error is arithmetic (SQLSTATE 22003 or
    /// 22012).
    WriteFailed {
        /// The error as it came.
        error: &'a KrishivError,
        /// The column, the new value's type and the column's type.
        overflow: Option<(
            &'a str,
            &'a krishiv_types::DataType,
            &'a krishiv_types::DataType,
        )>,
    },
}

impl RowLevelWrite {
    /// The caller's `krishiv.write.idempotencyKey` (E34), carried in the options.
    #[must_use]
    pub fn idempotency_key(&self) -> Option<String> {
        super::write::idempotency_key_option(&self.options)
    }

    /// [`Self::read_filter`] as a typed predicate over the input's columns by name, for a
    /// table's conflict check: a superset of the rows it keeps (an untranslatable conjunct is
    /// left out), `None` when there is no filter or nothing of it translates (every row).
    #[must_use]
    pub fn read_filter_pushdown(&self) -> Option<krishiv_io::PushdownExpr> {
        let filter = self.read_filter.as_ref()?;
        let mut columns = Vec::new();
        bound_columns(filter, &mut columns);
        columns.retain(|c: &krishiv_plan::BoundColumn| {
            self.input_schema
                .fields()
                .iter()
                .any(|f| f.name() == &c.name)
        });
        super::pushdown::translate(filter, &columns)
    }

    /// [`Self::conflict_filter`] as a typed predicate over the table's columns: a superset of
    /// the rows the condition holds for. A conjunct reading any other column (a `MERGE`'s
    /// source) or not understood (`a > rand()`) is left out, and under an `OR` or a `NOT` makes
    /// the whole of it untranslatable. `None`: every row may have been read.
    #[must_use]
    pub fn conflict_filter_pushdown(&self) -> Option<krishiv_io::PushdownExpr> {
        super::pushdown::translate(self.conflict_filter.as_ref()?, &self.conflict_columns)
    }

    /// [`Self::read_filter`] as the typed predicate a metadata-only `DELETE`
    /// ([`RowLevelTable::delete_where`], marked by [`DELETE_WHERE_OPTION`]) removes by, keeping
    /// **exactly** the rows it keeps: `None` when any part of it does not translate (the
    /// statement then rewrites). No filter is a `DELETE` of every row (`true`).
    #[must_use]
    pub fn delete_where_filter(&self) -> Option<krishiv_io::PushdownExpr> {
        let Some(filter) = self.read_filter.as_ref() else {
            return Some(krishiv_io::PushdownExpr::Constant(true));
        };
        let mut columns = Vec::new();
        bound_columns(filter, &mut columns);
        super::pushdown::translate_exact(filter, &columns)
    }
}

/// The resolved columns of `e`'s function tree, each once.
pub(super) fn bound_columns(e: &Expr, out: &mut Vec<krishiv_plan::BoundColumn>) {
    use krishiv_plan::{ExprNode, ResolvedExpr};
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            if !out.iter().any(|o| o.id == c.id) {
                out.push(c.clone());
            }
        }
        ExprNode::Resolved(ResolvedExpr::Function(f)) => {
            for a in &f.args {
                bound_columns(a, out);
            }
        }
        ExprNode::Cast { expr, .. } => bound_columns(expr, out),
        _ => {}
    }
}

/// The `RowLevelWrite` option carrying a compaction group's output file size ceiling in bytes.
pub const REWRITE_WRITE_MAX_OPTION: &str = "__krishiv_rewrite_write_max_file_size";

/// The `RowLevelWrite` option marking a metadata-only `DELETE` (Spark's
/// `SupportsDeleteV2.deleteWhere`, chosen at planning by
/// [`RowLevelTable::can_delete_where`]): the write goes to the table's
/// [`RowLevelTable::delete_where`] with [`RowLevelWrite::delete_where_filter`], and its input
/// has no rows.
pub const DELETE_WHERE_OPTION: &str = "__krishiv_delete_where";

/// The `RowLevelWrite` option marking a `rewrite_data_files` group: the write goes to the table's
/// [`RowLevelTable::group_rewriter`], not its statement rewriter.
pub const REWRITE_GROUP_OPTION: &str = "__krishiv_rewrite_group";

/// The `RowLevelWrite` option carrying the id of the table sort order a compaction group's rows
/// come sorted by (absent or `0`: no order of the table).
pub const REWRITE_SORT_ORDER_OPTION: &str = "__krishiv_rewrite_sort_order_id";

/// A table's own transform of one or more columns, sorted by (Iceberg's `bucket(4, id)` and
/// `zorder(a, b)`): the rewrite adds its values to the rows it reads, sorts by them and drops
/// them before the write.
pub trait RewriteTransform: Send + Sync + fmt::Debug {
    /// The type of the values.
    fn data_type(&self) -> krishiv_types::DataType;

    /// The values for the rows of `columns`, the top-level columns of the key's sources in
    /// [`RewriteKey::columns`]' order.
    ///
    /// # Errors
    /// A value the transform cannot take.
    fn apply(&self, columns: &[arrow_array::ArrayRef]) -> Result<arrow_array::ArrayRef>;

    /// The bytes [`apply`](Self::apply) allocates for the rows of `columns`, its result
    /// included: the read reserves them before the call.
    fn memory_bytes(&self, columns: &[arrow_array::ArrayRef]) -> usize {
        let _ = columns;
        0
    }
}

/// One key of a rewrite's sort.
#[derive(Debug, Clone)]
pub struct RewriteKey {
    /// The source columns, each by its names from the top-level column down. One, unless the
    /// transform takes more.
    pub columns: Vec<Vec<String>>,
    /// The transform of them, `None` for the column itself.
    pub transform: Option<Arc<dyn RewriteTransform>>,
    /// Whether the key is sorted downwards.
    pub descending: bool,
    /// Whether nulls come first.
    pub nulls_first: bool,
}

/// How a `rewrite_data_files` call lays out the rows it writes; each has options of its own.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RewriteStrategy {
    /// Rows are written as they are read.
    #[default]
    BinPack,
    /// Rows are sorted by columns and transforms of them.
    Sort,
    /// Rows are sorted by their place on a Z-order curve.
    ZOrder,
    /// Rows are sorted by their place on a Hilbert curve.
    Hilbert,
}

/// The arguments of a `rewrite_data_files` call that decide its [`RewriteOrder`].
#[derive(Debug, Clone, Copy)]
pub struct RewriteOrderRequest<'a> {
    /// The table's full name, for messages.
    pub table: &'a str,
    /// The `strategy` argument.
    pub strategy: Option<&'a str>,
    /// The `sort_order` argument.
    pub sort_order: Option<&'a str>,
    /// The `options` argument. [`RowLevelTable::plan_rewrite`] checks it, after the call's other
    /// arguments; an order that needs an option reads a bad value as the default.
    pub options: &'a std::collections::BTreeMap<String, String>,
    /// The session's `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
}

/// How a `rewrite_data_files` call orders the rows it writes.
#[derive(Debug, Clone, Default)]
pub struct RewriteOrder {
    /// The strategy, which decides the options the call takes.
    pub strategy: RewriteStrategy,
    /// The id of the table sort order the keys are, `0` when they are none of the table's.
    pub sort_order_id: i32,
    /// The keys, first to last; empty for rows written as they are read.
    pub keys: Vec<RewriteKey>,
}

/// The typed form of a resolved `filter` keeping exactly the rows it keeps, over the columns it
/// names; `None` when any part of it has none.
#[must_use]
pub fn exact_pushdown(filter: &Expr) -> Option<krishiv_io::PushdownExpr> {
    let mut columns = Vec::new();
    bound_columns(filter, &mut columns);
    super::pushdown::translate_exact(filter, &columns)
}

/// The `RowLevelWrite` option carrying the text of the call's `use-starting-sequence-number`
/// option, when it gives one.
pub const REWRITE_STARTING_SEQUENCE_OPTION: &str = "__krishiv_rewrite_use_starting_sequence_number";

/// One file group of a `rewrite_data_files` plan.
#[derive(Debug, Clone)]
pub struct RewriteGroup {
    /// The group's files (values of `_krishiv_row_file`, for [`RowLevelTable::scan_files`]).
    pub files: Vec<Vec<u8>>,
    /// The group's input bytes.
    pub input_bytes: i64,
    /// The size ceiling of an output file.
    pub write_max_file_size: i64,
    /// How many files the group is expected to write.
    pub expected_output_files: usize,
    /// Keys to sort by before the call's own when its order has any: the partition the rows are
    /// written to, for a group whose files are of another partition spec.
    pub cluster: Vec<RewriteKey>,
}

/// One table, at the version a row-level statement read, that the statement can change.
pub trait RowLevelTable: Send + Sync + fmt::Debug {
    /// What the table can do.
    fn capabilities(&self) -> RowLevelCapabilities;

    /// Which table at which version the scans read ([`TableIdentity`]). The default does not know.
    fn identity(&self) -> Option<TableIdentity> {
        None
    }

    /// The table at the statement's version. Every scan of one statement reads the same snapshot;
    /// a scan built with `row_id` emits `_krishiv_row_file` and `_krishiv_row_index`.
    ///
    /// # Errors
    /// Errors opening the table.
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>>;

    /// How [`scan`](Self::scan) is read when the table keeps several versions of a row
    /// ([`TableProvider::merge_on_read`](super::TableProvider::merge_on_read)); both reads have the row id
    /// columns. `None`: the scan's rows are the table's.
    fn merge_reads(&self) -> Option<super::MergeOnRead> {
        None
    }

    /// The top-level columns an `UPDATE` must not assign, such as the ones a row is found by. Default: none.
    fn fixed_columns(&self) -> Vec<String> {
        Vec::new()
    }

    /// The top-level columns that name a row under [`CardinalityRule::TableCombines`], where a `MERGE`
    /// deletes by these alone. Default: none.
    fn match_columns(&self) -> Vec<String> {
        Vec::new()
    }

    /// The top-level columns the table writes itself. The `*` of a `MERGE` clause leaves them out. Default: none.
    fn own_columns(&self) -> Vec<String> {
        Vec::new()
    }

    /// Whether `_krishiv_row_file` names one row and not a file. A `MERGE` then keeps no list of what it
    /// touches, and its rewrite reads [`scan`](Self::scan) again instead of [`scan_files`](Self::scan_files).
    fn addresses_rows(&self) -> bool {
        false
    }

    /// [`scan`](Self::scan) restricted to `files` (values of `_krishiv_row_file`): the input of a
    /// rewrite.
    ///
    /// # Errors
    /// Errors opening the table; a file not in the snapshot.
    fn scan_files(&self, files: &[Vec<u8>]) -> Result<Arc<dyn ScanPushdown>>;

    /// The sink of a copy-on-write rewrite. Its finalize commits atomically, with
    /// `request.write_id` as the idempotency key: `request.touched` are removed and the files
    /// written from the sink's rows added, after the table's conflict check against
    /// `request.read_filter`. A failed or cancelled statement leaves nothing visible. It is
    /// called with no touched files too: whether an empty change commits is the table's choice.
    /// The commit is based on this table's own pinned snapshot, the one [`scan`](Self::scan)
    /// read (newer commits are conflict-checked against it); the planner keeps one instance for
    /// the whole statement. A distributed run, where a worker resolves the table again, needs
    /// the read version carried in the request first.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for an operation the table refuses.
    fn rewriter(&self, request: &RowLevelWrite) -> Result<Arc<dyn Sink>>;

    /// The sink of one file-compaction group (`rewrite_data_files`): `request.touched` are the
    /// group's files and the sink's rows are theirs unchanged, committed as a rewrite (a
    /// concurrent append is no conflict). A table that cannot compact refuses.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` unless the table overrides it.
    fn group_rewriter(&self, request: &RowLevelWrite) -> Result<Arc<dyn Sink>> {
        let _ = request;
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "rewriting data files of this table".to_owned(),
        }
        .into())
    }

    /// The order a `rewrite_data_files` call with these arguments writes in.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for an argument the table refuses;
    /// `UNSUPPORTED_FEATURE` unless the table overrides it.
    fn rewrite_order(&self, request: &RewriteOrderRequest<'_>) -> Result<RewriteOrder> {
        let _ = request;
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "rewriting data files of this table".to_owned(),
        }
        .into())
    }

    /// The file groups a `rewrite_data_files` call with `options` compacts in `order`, planned
    /// over the table's snapshot (nothing is read or written). With a `filter`, only files that
    /// may hold a row it keeps are planned; their other rows are rewritten with them.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a bad option or a filter the table cannot
    /// evaluate; `UNSUPPORTED_FEATURE` unless the table overrides it.
    fn plan_rewrite(
        &self,
        options: &BTreeMap<String, String>,
        order: &RewriteOrder,
        filter: Option<&krishiv_io::PushdownExpr>,
    ) -> Result<Vec<RewriteGroup>> {
        let _ = (options, order, filter);
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "rewriting data files of this table".to_owned(),
        }
        .into())
    }

    /// The batch a `rewrite_data_files` call with `options` stages and commits its planned groups
    /// through, over the snapshot [`plan_rewrite`](Self::plan_rewrite) planned.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a bad option; `UNSUPPORTED_FEATURE` unless the
    /// table overrides it.
    fn rewrite_batch(
        &self,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn super::RewriteBatch>> {
        let _ = options;
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "rewriting data files of this table".to_owned(),
        }
        .into())
    }

    /// The statistics a `compute_table_stats` call computes for `snapshot_id` (`None`: the
    /// table's current snapshot) and `columns` (`None`: every column it can), with the arguments
    /// checked; `None` when the table has no snapshot. `memory` is charged for what it collects.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for an unknown snapshot or column or one without a
    /// primitive type; `UNSUPPORTED_FEATURE` unless the table overrides it.
    fn table_stats(
        &self,
        snapshot_id: Option<i64>,
        columns: Option<&[String]>,
        memory: krishiv_memory::Reservation,
    ) -> futures::future::BoxFuture<'static, Result<Option<Box<dyn super::TableStats>>>> {
        let _ = (snapshot_id, columns, memory);
        Box::pin(async {
            Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "computing statistics of this table".to_owned(),
            }
            .into())
        })
    }

    /// How many live data files the table holds now (what a `rewrite_data_files` result's added
    /// count is read from: files after, less files before, plus the files it replaced).
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE` unless the table supports `rewrite_data_files`.
    fn live_data_files(&self) -> Result<usize> {
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "rewriting data files of this table".to_owned(),
        }
        .into())
    }

    /// Whether a statement of this table's operation with `condition` (parsed, unresolved;
    /// `None`: every row) records its changed rows as deletes instead of rewriting their files
    /// (merge-on-read). `qualifier` is the name the statement reads the table under, which the
    /// condition's column names may carry.
    ///
    /// A merge-on-read rewrite ([`MERGE_ON_READ_OPTION`] set in its request) receives the rows
    /// the statement changes or inserts, never the rows it keeps: the table's columns, then
    /// [`ROW_FILE_COLUMN`] and [`ROW_POSITION_COLUMN`] (the target row deleted or replaced, NULL
    /// for an insert) and [`ROW_WRITE_COLUMN`] (whether the table columns are written).
    ///
    /// This is the find-then-mark path (Delta deletion vectors). A table whose
    /// [`RowLevelCapabilities::merge_on_read`] is set takes the session's one-query path instead
    /// (Iceberg position deletes) for `DELETE` and `UPDATE`, and never reaches this method there;
    /// a `MERGE` asks every table.
    /// The default is `false`: copy-on-write.
    fn merge_on_read(&self, condition: Option<&Expr>, qualifier: Option<&str>) -> bool {
        let _ = (condition, qualifier);
        false
    }

    /// Whether this table ever takes a metadata-only `DELETE`. A table that says `false` (the
    /// default) is never asked [`can_delete_where`](Self::can_delete_where), so a `DELETE` of it
    /// pays no second analysis or load.
    fn supports_delete_where(&self) -> bool {
        false
    }

    /// Whether a `DELETE` whose condition is `filter` (translated exactly, Spark semantics) can
    /// be committed from metadata alone, removing whole files of the pinned snapshot without
    /// reading a row (Spark's `SupportsDeleteV2.canDeleteWhere`, asked at planning). A filter
    /// the table cannot take whole answers `false`, so the statement rewrites instead. The
    /// default is `false`.
    ///
    /// # Errors
    /// Errors reading the pinned snapshot's file list.
    fn can_delete_where(&self, filter: &krishiv_io::PushdownExpr) -> Result<bool> {
        let _ = filter;
        Ok(false)
    }

    /// The sink of a metadata-only `DELETE` of the rows matching `filter` (Spark's
    /// `SupportsDeleteV2.deleteWhere`), chosen when [`can_delete_where`](Self::can_delete_where)
    /// said yes. The sink takes no rows; its finalize commits with `request.write_id` as the
    /// idempotency key (`request.touched` is empty and `request.base` names the base). Each
    /// commit attempt decides the removed files on the table's head, so a file a concurrent
    /// commit added is removed too when the filter selects it whole, and the commit fails as a
    /// conflict when the filter matches it only in part.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE` unless the table overrides it.
    fn delete_where(
        &self,
        request: &RowLevelWrite,
        filter: &krishiv_io::PushdownExpr,
    ) -> Result<Arc<dyn Sink>> {
        let _ = (request, filter);
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "a metadata-only DELETE of this table".to_owned(),
        }
        .into())
    }

    /// Whether the statement's snapshot already records the write key `key`
    /// (`krishiv.write.idempotencyKey`), so a retry can stop before it reads its source. The
    /// commit checks the key again, for a write that lands in between.
    ///
    /// # Errors
    /// Errors reading the table's log.
    fn has_idempotency_key<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<bool>> {
        let _ = key;
        Box::pin(std::future::ready(Ok(false)))
    }

    /// The statement's result rows from its counts; `None` gives an empty result, as Spark does
    /// for a v2 table.
    fn output(&self, counts: &RowLevelCounts) -> Option<RecordBatch> {
        let _ = counts;
        None
    }

    /// The error the table raises for `problem` of `op`; `None` leaves the planner's own
    /// (Spark's): the analyzer's error, the rewrite's error as it came, a refusal of a
    /// non-deterministic condition and of a `MERGE` condition with a subquery (a subquery in a
    /// `DELETE` or `UPDATE` condition runs).
    fn error(&self, op: RowLevelOperation, problem: &RowLevelProblem<'_>) -> Option<KrishivError> {
        let _ = (op, problem);
        None
    }
}

/// A scan of a [`RowLevelTable`] whose schema names the row id as two ordinary columns,
/// [`ROW_FILE_COLUMN`] and [`ROW_POSITION_COLUMN`] (appended last), so a statement's SQL can
/// select them: asking for either reads the row id (`ScanPushdowns::row_id`). The file column
/// holds the encoded file reference that [`RowLevelTable::scan_files`] takes back.
///
/// Every filter stays above the scan ([`FilterPushdown::Unsupported`]): a filter may name the
/// row id, which the table's scan does not know.
pub struct RowIdScan {
    inner: Arc<dyn ScanPushdown>,
    schema: SchemaRef,
}

impl fmt::Debug for RowIdScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowIdScan")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl RowIdScan {
    /// `inner` with the row id columns. Its scan must
    /// [`supports_take`](ScanPushdown::supports_take).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `inner` cannot read row ids or already has a column of either name.
    pub fn new(inner: Arc<dyn ScanPushdown>) -> Result<Self> {
        if !inner.supports_take() {
            return Err(crate::error::internal(
                "a row-level scan must read row ids".to_owned(),
            ));
        }
        let table = inner.table_schema();
        if table
            .fields()
            .iter()
            .any(|f| f.name() == ROW_FILE_COLUMN || f.name() == ROW_POSITION_COLUMN)
        {
            return Err(crate::error::internal(
                "a row-level table already has a row id column".to_owned(),
            ));
        }
        let mut fields: Vec<FieldRef> = table.fields().iter().cloned().collect();
        // The type the file scan's row id column has (`FileScan::with_row_id`).
        fields.push(Arc::new(Field::new(
            ROW_FILE_COLUMN,
            DataType::BinaryView,
            false,
        )));
        fields.push(Arc::new(Field::new(
            ROW_POSITION_COLUMN,
            DataType::Int64,
            false,
        )));
        Ok(Self {
            inner,
            schema: Arc::new(Schema::new_with_metadata(fields, table.metadata().clone())),
        })
    }

    /// The inner pushdowns and the order of the output's top-level columns, by name.
    fn split(&self, pushdowns: ScanPushdowns) -> (ScanPushdowns, Option<Vec<String>>) {
        let is_row_id =
            |c: &ColumnPath| c.root() == ROW_FILE_COLUMN || c.root() == ROW_POSITION_COLUMN;
        let mut inner = pushdowns;
        inner.filters.clear();
        match inner.projection.take() {
            None => {
                inner.row_id = true;
                (inner, None)
            }
            Some(paths) => {
                inner.row_id = paths.iter().any(is_row_id);
                let mut order: Vec<String> = Vec::new();
                for p in &paths {
                    if !order.iter().any(|o| o == p.root()) {
                        order.push(p.root().to_owned());
                    }
                }
                inner.projection = Some(paths.into_iter().filter(|p| !is_row_id(p)).collect());
                (inner, Some(order))
            }
        }
    }
}

impl ScanPushdown for RowIdScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        let _ = filter;
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let (inner, order) = self.split(pushdowns);
        let source = self.inner.build(inner)?;
        let Some(order) = order else {
            return Ok(source);
        };
        let built = source.schema();
        let indices = order
            .iter()
            .map(|name| {
                built.index_of(name).map_err(|_| {
                    crate::error::internal(format!("the row-level scan did not return {name}"))
                })
            })
            .collect::<Result<Vec<usize>>>()?;
        if indices.iter().copied().eq(0..built.fields().len()) {
            return Ok(source);
        }
        Ok(Arc::new(Reordered::new(source, indices)?))
    }
}

/// A source whose batches' top-level columns are taken in another order.
struct Reordered {
    inner: Arc<dyn Source>,
    indices: Vec<usize>,
    schema: SchemaRef,
}

impl Reordered {
    fn new(inner: Arc<dyn Source>, indices: Vec<usize>) -> Result<Self> {
        let schema =
            Arc::new(inner.schema().project(&indices).map_err(|e| {
                crate::error::internal(format!("reordering a row-level scan: {e}"))
            })?);
        Ok(Self {
            inner,
            indices,
            schema,
        })
    }
}

impl Source for Reordered {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        self.inner.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.inner.max_parallelism(global)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        self.inner.deterministic_split(global)
    }

    fn partitions(&self, global: &GlobalState) -> usize {
        self.inner.partitions(global)
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        self.inner.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            match self.inner.get_data(local, global).await? {
                Some(b) => Ok(Some(b.project(&self.indices)?)),
                None => Ok(None),
            }
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        self.inner.morsels_claimed(local)
    }

    fn reports_positions(&self) -> bool {
        self.inner.reports_positions()
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        self.inner.position(local)
    }

    fn runtime_filters(&self) -> Vec<FilterId> {
        self.inner.runtime_filters()
    }

    fn unmark_spark_dpp(&self, id: FilterId) {
        self.inner.unmark_spark_dpp(id);
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.inner.extra_metrics()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrow_array::{ArrayRef, BinaryViewArray, Int32Array, Int64Array};
    use krishiv_types::batch::Batch as KBatch;

    use super::*;
    use crate::planner::{MemoryTable, TableProvider as _};

    /// A table of `a INT` whose scan reads the row id as the file scan does (appended last,
    /// `BinaryView` file, `Int64` position), and records the pushdowns it was built with.
    #[derive(Debug, Default)]
    struct Taking {
        built: Mutex<Vec<(Option<Vec<String>>, bool)>>,
    }

    fn table_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]))
    }

    impl ScanPushdown for Taking {
        fn table_schema(&self) -> SchemaRef {
            table_schema()
        }

        fn filter_pushdown(&self, _: &PushedFilter) -> FilterPushdown {
            FilterPushdown::Exact
        }

        fn supports_take(&self) -> bool {
            true
        }

        fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
            self.built
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((
                    pushdowns
                        .projection
                        .as_ref()
                        .map(|p| p.iter().map(|c| c.root().to_owned()).collect()),
                    pushdowns.row_id,
                ));
            let mut fields = vec![Field::new("a", DataType::Int32, true)];
            let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![1, 2]))];
            if pushdowns.row_id {
                fields.push(Field::new(ROW_FILE_COLUMN, DataType::BinaryView, false));
                fields.push(Field::new(ROW_POSITION_COLUMN, DataType::Int64, false));
                columns.push(Arc::new(BinaryViewArray::from_iter_values([b"f", b"f"])));
                columns.push(Arc::new(Int64Array::from(vec![0, 1])));
            }
            let schema = Arc::new(Schema::new(fields));
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
                .map_err(|e| crate::error::internal(e.to_string()))?;
            let inner = ScanPushdowns {
                projection: pushdowns.projection.clone().map(|mut p| {
                    if pushdowns.row_id {
                        p.push(ColumnPath::new(ROW_FILE_COLUMN));
                        p.push(ColumnPath::new(ROW_POSITION_COLUMN));
                    }
                    p
                }),
                ..ScanPushdowns::default()
            };
            MemoryTable::new(schema, vec![KBatch::new(batch)])
                .scan()?
                .build(inner)
        }
    }

    #[test]
    fn the_row_id_is_two_columns_of_the_file_scans_types_and_no_filter_goes_below() {
        let scan = RowIdScan::new(Arc::new(Taking::default())).unwrap();
        let schema = scan.table_schema();
        let types: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect();
        assert_eq!(
            types,
            [
                ("a".to_owned(), DataType::Int32),
                (ROW_FILE_COLUMN.to_owned(), DataType::BinaryView),
                (ROW_POSITION_COLUMN.to_owned(), DataType::Int64),
            ]
        );
        let filter = PushedFilter::opaque(Arc::new(crate::operators::FnPredicate(
            |b: &RecordBatch| Ok(arrow_array::BooleanArray::from(vec![true; b.num_rows()])),
        )));
        assert_eq!(scan.filter_pushdown(&filter), FilterPushdown::Unsupported);
    }

    #[test]
    fn a_projection_asks_for_the_row_id_only_when_it_names_it_and_keeps_its_order() {
        let inner = Arc::new(Taking::default());
        let scan = RowIdScan::new(Arc::clone(&inner) as Arc<dyn ScanPushdown>).unwrap();
        let p = ScanPushdowns {
            projection: Some(vec![ColumnPath::new(ROW_FILE_COLUMN), ColumnPath::new("a")]),
            ..ScanPushdowns::default()
        };
        let source = scan.build(p).unwrap();
        let names: Vec<String> = source
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, [ROW_FILE_COLUMN.to_owned(), "a".to_owned()]);
        let p = ScanPushdowns {
            projection: Some(vec![ColumnPath::new("a")]),
            ..ScanPushdowns::default()
        };
        let source = scan.build(p).unwrap();
        assert_eq!(source.schema().fields().len(), 1);
        let built = inner.built.lock().unwrap().clone();
        assert_eq!(
            built,
            [
                (Some(vec!["a".to_owned()]), true),
                (Some(vec!["a".to_owned()]), false),
            ]
        );
        // No projection: every column and the row id.
        let source = scan.build(ScanPushdowns::default()).unwrap();
        assert_eq!(source.schema().fields().len(), 3);
    }

    #[test]
    fn a_scan_without_row_ids_or_with_a_row_id_column_is_refused() {
        let plain = MemoryTable::new(table_schema(), Vec::new()).scan().unwrap();
        assert!(RowIdScan::new(plain).is_err());
        #[derive(Debug)]
        struct Named(SchemaRef);
        impl ScanPushdown for Named {
            fn table_schema(&self) -> SchemaRef {
                Arc::clone(&self.0)
            }
            fn filter_pushdown(&self, _: &PushedFilter) -> FilterPushdown {
                FilterPushdown::Unsupported
            }
            fn supports_take(&self) -> bool {
                true
            }
            fn build(&self, _: ScanPushdowns) -> Result<Arc<dyn Source>> {
                Err(crate::error::internal("unused".to_owned()))
            }
        }
        let clash = Arc::new(Schema::new(vec![Field::new(
            ROW_POSITION_COLUMN,
            DataType::Int64,
            false,
        )]));
        assert!(RowIdScan::new(Arc::new(Named(clash))).is_err());
    }

    #[test]
    fn a_reordered_scan_reads_its_columns_in_the_asked_order_and_passes_the_rest_through() {
        use futures::FutureExt as _;
        use krishiv_memory::{MemoryConfig, MemoryPool as _, SpillOwner, TreePool};

        use crate::{
            ExecConfig, ExecutorConfig, OperatorId, QueryContext, QueryId, TaskContext,
            TokioExecutor, WorkloadClass,
        };
        let scan = RowIdScan::new(Arc::new(Taking::default())).unwrap();
        let source = scan
            .build(ScanPushdowns {
                projection: Some(vec![
                    ColumnPath::new(ROW_POSITION_COLUMN),
                    ColumnPath::new("a"),
                ]),
                ..ScanPushdowns::default()
            })
            .unwrap();
        let root = TreePool::new(&MemoryConfig::default());
        let q = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            root.child("q", None),
        );
        let exec = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
        let ctx = TaskContext::new(q, exec, SpillOwner::new(), OperatorId(0), "op");
        let global = source.global_state(&ctx).unwrap();
        assert_eq!(source.name(), "MemoryScan");
        assert_eq!(source.max_parallelism(&global), 1);
        assert_eq!(source.partitions(&global), 1);
        let _ = source.deterministic_split(&global);
        assert!(source.runtime_filters().is_empty());
        let _ = source.reports_positions();
        let _ = source.extra_metrics();
        let mut local = source.local_state(&ctx, &global).unwrap();
        let batch = source
            .get_data(&mut local, &global)
            .now_or_never()
            .unwrap()
            .unwrap()
            .unwrap();
        let data = batch.data();
        assert_eq!(data.schema().field(0).name(), ROW_POSITION_COLUMN);
        assert_eq!(
            data.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[0, 1]
        );
        assert_eq!(
            data.column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[1, 2]
        );
        let _ = source.position(&local);
        let _ = source.morsels_claimed(&local);
        assert!(
            source
                .get_data(&mut local, &global)
                .now_or_never()
                .unwrap()
                .unwrap()
                .is_none()
        );
    }

    fn bound(name: &str, id: u64) -> krishiv_plan::BoundColumn {
        krishiv_plan::BoundColumn {
            id: krishiv_plan::AttrId(id),
            name: name.to_owned(),
            data_type: krishiv_types::DataType::Integer,
            nullable: true,
        }
    }

    fn column(name: &str, id: u64) -> Arc<Expr> {
        use krishiv_plan::{ExprNode, ResolvedExpr};
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(bound(
            name, id,
        )))))
    }

    fn call(id: krishiv_plan::FunctionId, args: Vec<Arc<Expr>>, deterministic: bool) -> Arc<Expr> {
        use krishiv_plan::{ExprNode, FunctionKind, ResolvedExpr, ResolvedFunction};
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id,
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: krishiv_types::DataType::Boolean,
                nullable: true,
                deterministic,
            },
        ))))
    }

    fn op(b: krishiv_plan::Builtin, l: Arc<Expr>, r: Arc<Expr>) -> Arc<Expr> {
        call(krishiv_plan::FunctionId::Builtin(b), vec![l, r], true)
    }

    /// `c = 1`.
    fn eq(c: Arc<Expr>) -> Arc<Expr> {
        use krishiv_plan::{Builtin, ExprNode, Literal};
        let one = Arc::new(Expr::new(ExprNode::Literal(Literal::Integer(1))));
        op(Builtin::Eq, c, one)
    }

    /// `name = 1`, pushed down.
    fn is_one(name: &str) -> Option<krishiv_io::PushdownExpr> {
        use krishiv_io::{CmpOp, PushdownExpr, ScalarValue};
        let one = ScalarValue::Int32(1);
        Some(PushdownExpr::cmp(ColumnPath::new(name), CmpOp::Eq, one))
    }

    fn delete(read_filter: Option<Arc<Expr>>) -> RowLevelWrite {
        RowLevelWrite::new(
            RowLevelOperation::Delete,
            "t",
            table_schema(),
            Vec::new(),
            read_filter,
        )
    }

    #[test]
    fn the_read_filter_translates_over_the_input_columns() {
        let mut w = delete(Some(eq(column("a", 1))));
        assert_eq!(w.read_filter_pushdown(), is_one("a"));
        // A column the input lacks, or no filter: every row.
        w.read_filter = Some(eq(column("b", 2)));
        assert_eq!(w.read_filter_pushdown(), None);
        w.read_filter = None;
        assert_eq!(w.read_filter_pushdown(), None);
    }

    /// The columns are the target's by id: the table's own spelling is used whatever the
    /// statement's, and another relation's column is no target column whatever its name.
    #[test]
    fn the_conflict_filter_translates_over_the_target_columns_by_id() {
        use krishiv_plan::Builtin::{And, Or};
        let pushed = |filter: Arc<Expr>| {
            delete(None)
                .with_conflict_filter(Some(filter), vec![bound("a", 1), bound("b", 2)])
                .conflict_filter_pushdown()
        };
        assert_eq!(pushed(eq(column("a", 1))), is_one("a"));
        assert_eq!(pushed(eq(column("A", 1))), is_one("a"));
        // `a` of a `MERGE`'s source.
        let source = eq(column("a", 9));
        assert_eq!(pushed(Arc::clone(&source)), None);
        assert_eq!(
            pushed(op(And, Arc::clone(&source), eq(column("b", 2)))),
            is_one("b")
        );
        assert_eq!(pushed(op(Or, source, eq(column("b", 2)))), None);
    }

    /// A conjunct that differs from one evaluation to the next never narrows the check.
    #[test]
    fn a_non_deterministic_conjunct_never_narrows_the_conflict_filter() {
        use krishiv_plan::Builtin::{And, Gt, Or};
        let pushed = |filter: Arc<Expr>| {
            delete(None)
                .with_conflict_filter(Some(filter), vec![bound("a", 1), bound("b", 2)])
                .conflict_filter_pushdown()
        };
        let rand = krishiv_plan::FunctionId::Registry {
            name: "rand".to_owned(),
            id: 0,
        };
        let random = op(Gt, column("a", 1), call(rand, Vec::new(), false));
        assert_eq!(pushed(Arc::clone(&random)), None);
        assert_eq!(
            pushed(op(And, eq(column("b", 2)), Arc::clone(&random))),
            is_one("b")
        );
        assert_eq!(pushed(op(Or, eq(column("b", 2)), random)), None);
    }

    /// The condition and its columns travel together or not at all.
    #[test]
    fn a_conflict_filter_without_columns_is_dropped() {
        for (filter, columns) in [
            (Some(eq(column("a", 1))), Vec::new()),
            (None, vec![bound("a", 1)]),
        ] {
            let w = delete(None).with_conflict_filter(filter, columns);
            assert!(w.conflict_filter.is_none());
            assert!(w.conflict_columns.is_empty());
            assert_eq!(w.conflict_filter_pushdown(), None);
        }
    }

    #[test]
    fn operations_name_themselves_as_sparks_errors_do() {
        assert_eq!(RowLevelOperation::Delete.name(), "DELETE");
        assert_eq!(RowLevelOperation::Update.name(), "UPDATE");
        assert_eq!(RowLevelOperation::Merge.name(), "MERGE INTO");
        let c = RowLevelCapabilities::copy_on_write(CardinalityRule::SparkMergeCardinality);
        assert!(!c.merge_on_read);
    }

    #[derive(Debug)]
    struct Caps(RowLevelCapabilities);

    impl RowLevelTable for Caps {
        fn capabilities(&self) -> RowLevelCapabilities {
            self.0
        }
        fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
            Err(crate::error::internal("no scan".to_owned()))
        }
        fn scan_files(&self, _files: &[Vec<u8>]) -> Result<Arc<dyn ScanPushdown>> {
            Err(crate::error::internal("no scan".to_owned()))
        }
        fn rewriter(&self, _request: &RowLevelWrite) -> Result<Arc<dyn Sink>> {
            Err(crate::error::internal("no sink".to_owned()))
        }
    }

    #[test]
    fn merge_on_read_is_off_by_default_whatever_the_capabilities() {
        let cow = RowLevelCapabilities::copy_on_write(CardinalityRule::SparkMergeCardinality);
        assert!(!Caps(cow).merge_on_read(None, None));
        let mut one_query = cow;
        one_query.merge_on_read = true;
        // The one-query path (Iceberg) is its own: it never turns on find-then-mark.
        assert!(!Caps(one_query).merge_on_read(None, Some("t")));
        // The rewrite's marker column follows the row id columns.
        assert_ne!(ROW_WRITE_COLUMN, ROW_FILE_COLUMN);
        assert!(MERGE_ON_READ_OPTION.starts_with("__krishiv_"));
        assert!(INSERT_ONLY_OPTION.starts_with("__krishiv_"));
    }

    #[test]
    fn a_table_without_metadata_deletes_rewrites_instead() {
        use krishiv_common::error::ErrorClass;
        let table = Caps(RowLevelCapabilities::copy_on_write(
            CardinalityRule::SparkMergeCardinality,
        ));
        let filter = krishiv_io::PushdownExpr::IsNull(ColumnPath::new("a"));
        // Spark's default `canDeleteWhere` answer: the statement rewrites.
        assert!(!table.can_delete_where(&filter).expect("no error"));
        let request = RowLevelWrite::new(
            RowLevelOperation::Delete,
            "t",
            table_schema(),
            Vec::new(),
            None,
        );
        let err = table
            .delete_where(&request, &filter)
            .err()
            .expect("refused");
        assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    }

    #[test]
    fn a_metadata_only_delete_takes_the_read_filter_only_when_it_translates_exactly() {
        use krishiv_plan::{
            AttrId, BoundColumn, Builtin, ExprNode, FunctionId, FunctionKind, ResolvedExpr,
            ResolvedFunction,
        };
        let a = BoundColumn {
            id: AttrId(1),
            name: "a".to_owned(),
            data_type: krishiv_types::DataType::Integer,
            nullable: true,
        };
        let call = |b: Builtin, args: Vec<Expr>| {
            Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
                ResolvedFunction {
                    id: FunctionId::Builtin(b),
                    kind: FunctionKind::Scalar,
                    args: args.into_iter().map(Arc::new).collect(),
                    distinct: false,
                    filter: None,
                    within_group: Vec::new(),
                    data_type: krishiv_types::DataType::Boolean,
                    nullable: true,
                    deterministic: true,
                },
            )))
        };
        let column = || Expr::new(ExprNode::Resolved(ResolvedExpr::Column(a.clone())));
        let request = |filter: Option<Expr>| {
            RowLevelWrite::new(
                RowLevelOperation::Delete,
                "t",
                table_schema(),
                Vec::new(),
                filter.map(Arc::new),
            )
        };
        // No condition: every row goes.
        assert_eq!(
            request(None).delete_where_filter(),
            Some(krishiv_io::PushdownExpr::Constant(true))
        );
        let is_null = call(Builtin::IsNull, vec![column()]);
        assert_eq!(
            request(Some(is_null.clone())).delete_where_filter(),
            Some(krishiv_io::PushdownExpr::IsNull(ColumnPath::new("a")))
        );
        // `a IS NULL AND (NOT a) IS NULL`: the second conjunct does not translate. The conflict
        // check may keep the superset `a IS NULL`; a delete by it would remove too many rows.
        let partly = request(Some(call(
            Builtin::And,
            vec![
                is_null,
                call(Builtin::IsNull, vec![call(Builtin::Not, vec![column()])]),
            ],
        )));
        assert!(partly.read_filter_pushdown().is_some());
        assert_eq!(partly.delete_where_filter(), None);
    }
}
