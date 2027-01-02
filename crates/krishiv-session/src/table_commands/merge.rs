// SPDX-License-Identifier: Apache-2.0
//! Copy-on-write `MERGE INTO` on a table whose provider offers a row-level table for
//! [`RowLevelOperation::Merge`] (design note P3-T021 sections 2.3 and 6.1, `P3-PR-DML-row-level.md`
//! §3 item 5). The plan is ordinary operators over the one pinned snapshot of the target that
//! [`RowLevelTable::scan`] reads (hash join, aggregate, project, `PhysNode::TableWrite`):
//!
//! 1. **Source.** The source is read twice (find, then rewrite), so both reads must see the same
//!    rows: an insert-only `MERGE` reads it once as it is, a source that is one scan of a pinned
//!    table reads that snapshot, anything else is first streamed into a spill file
//!    (`merge_source.rs`, delta-spark's `MergeIntoMaterializeSource` `auto` rule).
//! 2. **Find** (not for an insert-only `MERGE`): the target with its row id joined to the source
//!    on the `ON` condition, inner without `NOT MATCHED [BY TARGET]` and `NOT MATCHED BY SOURCE`
//!    clauses, keeping the source rows with the former and the target rows with the latter
//!    (delta-spark's `findTouchedFiles`, `ClassicMergeExecutor.scala:72-220`). Each row gets the
//!    clause that fires for it, in clause order within its kind; the rows are grouped per target
//!    row (the source rows that match it) and then per file. The result: the touched files
//!    (files with a matched target row for which some `MATCHED` clause holds when every clause is
//!    `MATCHED`; files with any matched target row otherwise; every file with a `NOT MATCHED BY
//!    SOURCE` clause), the rows of each clause and the target rows more than one source row
//!    matches.
//! 3. **Multiple matches** per the table's [`CardinalityRule`]: Delta's
//!    `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` unless the only `MATCHED` clause is
//!    one unconditional `DELETE` (`MergeIntoCommandBase.scala:265-282`); Spark's
//!    `MERGE_CARDINALITY_VIOLATION` with the same exemption, and none at all without a `MATCHED`
//!    clause (`RewriteMergeIntoTable`, golden `tests/spark-golden/iceberg-oracle/merge.json`).
//!    There a `NOT MATCHED BY SOURCE` statement writes a kept target row once per source row that
//!    matches it, as Spark does.
//! 4. **Rewrite**: the touched files joined to the source (keeping the target rows, and the
//!    source rows when there are `NOT MATCHED` clauses: `writeAllChanges`), the rows the clauses
//!    delete or no clause inserts dropped, every column the first firing clause's value (an
//!    `UPDATE`'s new value or an `INSERT`'s, stored with Spark's ANSI store assignment), else the
//!    target's own, through `PhysNode::TableWrite` into the table's
//!    [`rewriter`](RowLevelTable::rewriter). An insert-only `MERGE` (delta-spark's
//!    `writeOnlyInserts`) writes the source rows no target row matches (a left anti join) and
//!    touches no file; under Spark's rule it is an append, which no concurrent commit conflicts
//!    with ([`RowLevelWrite::read`] is `None`).
//!
//! The counts of each kind of change go to the rewriter as options ([`COUNTS_OPTION`]), with the
//! clauses ([`CLAUSES_OPTION`]) and the `ON` condition as written; the result is the table's
//! [`output`](RowLevelTable::output) of them.
//!
//! Analysis follows delta-spark's `ResolveDeltaMergeInto` and `PreprocessTableMerge`: the `ON`
//! condition and `MATCHED` clauses see the target and the source, `NOT MATCHED` clauses only the
//! source and `NOT MATCHED BY SOURCE` clauses only the target; `UPDATE SET *` and `INSERT *` assign
//! every target column the source column of its name; an `INSERT` without a column gives it
//! `NULL`; conditions must be deterministic and hold no subquery.
//!
//! The table raises its own error classes through [`RowLevelTable::error`]: the planner holds no
//! table format's code beyond the [`CardinalityRule`] it reads.
//!
//! Schema evolution (`WITH SCHEMA EVOLUTION`, `spark.databricks.delta.schema.autoMerge.enabled`):
//! `UPDATE SET *` and `INSERT *` add the source's columns and nested fields a Delta target
//! lacks; another table refuses a `MERGE` that would add a column. `UPDATE SET *` keeps the
//! target's struct fields the source lacks; an explicit assignment writes NULL to them.
//!
//! Not here yet: `spark.sql.caseSensitive = true` (refused), nested assignment keys and column
//! defaults for an omitted `INSERT` column (its default, else `NULL`, is written).

use krishiv_common::error::ErrorClass;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::StreamExt;
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTableOperation,
};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{
    CardinalityRule, INSERT_ONLY_OPTION, MERGE_ON_READ_OPTION, ROW_WRITE_COLUMN, ReadContext,
    ReadFiles, RowLevelCounts, RowLevelOperation, RowLevelWrite, TableProviderResolver as _,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_plan::analyzer::TableColumn;
use krishiv_sql::ast::{DdlName, TableOption};
use krishiv_types::DataType;

use super::row_level::{
    ALIAS_OPTION, Assignment, CONDITION_OPTION, SCAN_MS_OPTION, Target, hidden_columns, ident,
    logical_scan,
};
use crate::Column;
use crate::dataframe::{DataFrame, JoinType};
use crate::functions::{call_function, col, expr, lit};
use crate::session::{Session, internal};

/// The position of a source row, carried so that the rows are written in the source's order.
const SOURCE_ORDINAL: &str = "__krishiv_source_ordinal";

/// The rewrite's option holding the statement's counts, a JSON object: `source_rows`,
/// `matched_updated`, `matched_deleted`, `not_matched_by_source_updated`,
/// `not_matched_by_source_deleted`, `inserted` (`null`: every written row is an insert),
/// `materialize_ms` and `source_rows_observation` (with `source_rows` `null`: the name of the
/// rewrite's observation that counts the source, [`SOURCE_ROWS_OBSERVATION`]).
pub(crate) const COUNTS_OPTION: &str = "__krishiv_row_level_merge_counts";

/// The observation of an insert-only `MERGE`'s rewrite counting its source rows (`count(*)`
/// over the source, before the anti join): the source is read once.
const SOURCE_ROWS_OBSERVATION: &str = "__krishiv_merge_source_rows";

/// The rewrite's option holding the clauses, a JSON array in statement order of objects
/// `{"kind": "matched" | "notMatched" | "notMatchedBySource", "action": "update" | "delete" |
/// "insert", "condition": text | null}`.
pub(crate) const CLAUSES_OPTION: &str = "__krishiv_row_level_merge_clauses";

/// delta-spark's insert-only path (`merge.optimizeInsertOnlyMerge.enabled`, default true): an
/// insert-only `MERGE` skips the multiple-match check.
const INSERT_ONLY_CONF: &str = "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled";

/// delta-spark's automatic schema evolution (`schema.autoMerge.enabled`, default false).
pub(super) const AUTO_MERGE_CONF: &str = "spark.databricks.delta.schema.autoMerge.enabled";

/// The column marking a target row of the join (a suffix is added if a column has the name).
const TARGET_PRESENT: &str = "__krishiv_merge_target_present";

/// The column marking a source row of the join (a suffix is added if a column has the name).
const SOURCE_PRESENT: &str = "__krishiv_merge_source_present";

/// Which rows a clause fires on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClauseKind {
    /// `WHEN MATCHED`.
    Matched,
    /// `WHEN NOT MATCHED [BY TARGET]`.
    NotMatched,
    /// `WHEN NOT MATCHED BY SOURCE`.
    NotMatchedBySource,
}

impl ClauseKind {
    fn json(self) -> &'static str {
        match self {
            Self::Matched => "matched",
            Self::NotMatched => "notMatched",
            Self::NotMatchedBySource => "notMatchedBySource",
        }
    }
}

/// What a clause does; values are SQL text of the statement.
#[derive(Debug, Clone)]
pub(crate) enum ClauseAction {
    /// `UPDATE SET c = v, ...`.
    Update(Vec<Assignment<MergeExpr>>),
    /// `UPDATE SET *`.
    UpdateStar,
    /// `DELETE`.
    Delete,
    /// `INSERT *`.
    InsertStar,
    /// `INSERT (c, ...) VALUES (v, ...)`.
    Insert(Vec<Assignment<MergeExpr>>),
}

impl ClauseAction {
    fn json(&self) -> &'static str {
        match self {
            Self::Update(_) | Self::UpdateStar => "update",
            Self::Delete => "delete",
            Self::InsertStar | Self::Insert(_) => "insert",
        }
    }
}

/// One `WHEN ... THEN ...`.
#[derive(Debug, Clone)]
pub(crate) struct MergeClause {
    pub(crate) kind: ClauseKind,
    /// `AND ...` as written.
    pub(crate) condition: Option<MergeExpr>,
    pub(crate) action: ClauseAction,
}

/// An expression of a `MERGE`: the text a statement wrote, or a column `DataFrame.mergeInto` got.
#[derive(Debug, Clone)]
pub(crate) enum MergeExpr {
    Sql(String),
    /// The column and how messages print it.
    Column {
        column: Box<Column>,
        text: String,
    },
}

impl MergeExpr {
    /// The expression, parsed when it is text.
    pub(crate) fn column(
        &self,
        parser: &krishiv_sql::ParserOptions,
    ) -> Result<Column, KrishivError> {
        match self {
            Self::Sql(text) => crate::functions::expr_with(text, parser),
            Self::Column { column, .. } => Ok((**column).clone()),
        }
    }

    /// The text messages and the commit's metadata show.
    pub(crate) fn text(&self) -> &str {
        match self {
            Self::Sql(text) | Self::Column { text, .. } => text,
        }
    }
}

impl From<String> for MergeExpr {
    fn from(text: String) -> Self {
        Self::Sql(text)
    }
}

impl From<&str> for MergeExpr {
    fn from(text: &str) -> Self {
        Self::Sql(text.to_owned())
    }
}

impl From<Column> for MergeExpr {
    fn from(column: Column) -> Self {
        let text = column.expr.to_string();
        Self::Column {
            column: Box::new(column),
            text,
        }
    }
}

/// The source of a `MERGE`: a query's text, or the frame `DataFrame.mergeInto` was called on.
#[derive(Debug, Clone)]
pub(crate) enum MergeSourceFrame {
    Query(String),
    Frame(Box<DataFrame>),
}

impl From<String> for MergeSourceFrame {
    fn from(query: String) -> Self {
        Self::Query(query)
    }
}

/// What `DataFrame.mergeInto` gives a `MERGE` besides its target.
#[derive(Debug)]
pub(crate) struct MergeFrameParts {
    pub(crate) source: DataFrame,
    pub(crate) source_alias: String,
    pub(crate) on: Column,
    pub(crate) clauses: Vec<MergeFrameClause>,
}

/// A clause of `DataFrame.mergeInto`.
#[derive(Debug, Clone)]
pub(crate) struct MergeFrameClause {
    pub(crate) kind: ClauseKind,
    pub(crate) condition: Option<Column>,
    pub(crate) action: MergeFrameAction,
}

/// What such a clause does; a target column is the name parts of its key.
#[derive(Debug, Clone)]
pub(crate) enum MergeFrameAction {
    Update(Vec<(Vec<String>, Column)>),
    UpdateStar,
    Delete,
    Insert(Vec<(Vec<String>, Column)>),
    InsertStar,
}

/// A `MERGE INTO` statement or `DataFrame.mergeInto`, its parts as SQL text or as frames and columns.
#[derive(Debug, Clone)]
pub(crate) struct MergeStatement {
    /// `MERGE WITH SCHEMA EVOLUTION` was written.
    pub(crate) with_schema_evolution: bool,
    /// The target as Spark's errors print it (a name the session reads).
    pub(crate) target: String,
    /// The name the statement reads the target under.
    pub(crate) target_alias: String,
    /// The source: a query or a frame.
    pub(crate) source: MergeSourceFrame,
    /// The name the statement reads the source under.
    pub(crate) source_alias: String,
    /// The `ON` condition.
    pub(crate) on: MergeExpr,
    pub(crate) clauses: Vec<MergeClause>,
}

/// A clause after analysis: per target column the value it stores (`None`: the target's own for
/// an `UPDATE`, `NULL` for an `INSERT`).
#[derive(Debug, Clone)]
pub(super) struct Resolved {
    pub(super) kind: ClauseKind,
    pub(super) condition: Option<String>,
    /// The condition parsed, a one-sided clause's references qualified by its side's alias.
    pub(super) cond: Option<krishiv_plan::Expr>,
    pub(super) delete: bool,
    pub(super) insert: bool,
    /// `UPDATE SET *`: under schema evolution it keeps the target's struct fields the source
    /// lacks.
    pub(super) star_update: bool,
    /// Per target column the value a clause assigns, parsed, qualified as `cond`.
    pub(super) exprs: Vec<Option<krishiv_plan::Expr>>,
    /// Per target column the type of that value, set under schema evolution only (the value is
    /// then stored with its struct fields paired by name).
    pub(super) types: Vec<Option<DataType>>,
    /// Per target column whether that value is the `DEFAULT` the column declares.
    pub(super) defaults: Vec<bool>,
}

/// What the find query found.
#[derive(Debug, Default)]
struct Found {
    touched: Vec<Vec<u8>>,
    /// Target rows more than one source row matched.
    multiple: u64,
    /// Target rows of each clause.
    per_clause: Vec<u64>,
    /// Source rows an `INSERT` clause fires for.
    inserted: u64,
}

/// `base`, or `base_<n>` for the first `n` that no name of `taken` spells, case-insensitively.
fn fresh(base: &str, taken: &[&str]) -> String {
    let clash = |name: &str| taken.iter().any(|t| t.eq_ignore_ascii_case(name));
    let mut name = base.to_owned();
    let mut n = 0u32;
    while clash(&name) {
        n += 1;
        name = format!("{base}_{n}");
    }
    name
}

fn qualified(alias: &str, column: &str) -> String {
    format!("{}.{}", ident(alias), ident(column))
}

/// Whether a clause's condition holds (`NULL` does not; no condition always does).
fn hit(c: &Resolved) -> Column {
    c.cond.as_ref().map_or_else(
        || lit(true),
        |e| call_function("coalesce", [Column::new(e.clone()), lit(false)]),
    )
}

/// `if(c1, v1, if(c2, v2, .. otherwise))`: the first branch whose condition holds.
fn first_of(branches: Vec<(Column, Column)>, otherwise: Column) -> Column {
    branches
        .into_iter()
        .rev()
        .fold(otherwise, |acc, (c, v)| call_function("if", [c, v, acc]))
}

impl Session {
    /// Runs `m` if its target's provider offers a row-level table for `MERGE`; `None` leaves the
    /// statement to the caller's refusal. Its queries (find, rewrite) share one query start.
    pub(crate) async fn run_merge(
        &self,
        m: &MergeStatement,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let done = Box::pin(self.at_one_start().run_merge_queries(m)).await?;
        Ok(done.map(|frame| self.hand_back(frame)))
    }

    /// [`Self::run_merge`] on a session whose query start is fixed.
    #[expect(
        clippy::too_many_lines,
        reason = "the statement's steps in order: analysis, source, find, check, rewrite"
    )]
    async fn run_merge_queries(
        &self,
        m: &MergeStatement,
    ) -> Result<Option<DataFrame>, KrishivError> {
        // The target is opened as a write target, so its files are written with a write key.
        let plain = self.for_rewrite();
        let Ok(probe) = plain
            .analyze_variable_query(&format!("SELECT * FROM {}", m.target))
            .await
        else {
            return Ok(None);
        };
        match plain.physical(&probe.analyzed, &probe.env).await {
            Ok(_) => {}
            // A catalog that refuses the write is the statement's error, not a missing ability.
            Err(e) if e.error_class() == ErrorClass::KrishivCatalogFailure => return Err(e),
            Err(_) => return Ok(None),
        }
        // The logical scan: a physical plan may read one table in parts, which take no writes.
        let Some(scan) = logical_scan(probe.analyzed.plan.root()) else {
            return Ok(None);
        };
        let Ok(provider) = probe.env.catalog.provider(&scan) else {
            return Ok(None);
        };
        let Some(table) = provider.row_level(RowLevelOperation::Merge) else {
            return Ok(None);
        };
        super::row_level::note_target_read(&*provider);
        // A Delta table's root, to find a reread of the target in the rewrite (`row_level.rs`).
        #[cfg(feature = "delta")]
        let delta_root = probe.env.catalog.delta_root(&scan).transpose()?;
        #[cfg(feature = "delta")]
        let is_delta = delta_root.is_some();
        #[cfg(not(feature = "delta"))]
        let is_delta = false;
        let caps = table.capabilities();
        let mut key_options = std::collections::BTreeMap::new();
        if caps.idempotent_commit {
            super::row_level::apply_idempotency_key(&probe.env.config, &mut key_options)?;
        } else {
            super::row_level::refuse_idempotency_key(&probe.env.config)?;
        }
        let rule = caps.cardinality;
        // Spark's own rule: Delta's settings below do not apply to such a table.
        let spark_rule = caps.cardinality == CardinalityRule::SparkMergeCardinality;
        // The flags come from the statement's own snapshot, the one its probe analysis read.
        let conf = &probe.env.config;
        let flag =
            |key: &str| crate::conf::get(conf, key).map(|v| v.trim().eq_ignore_ascii_case("true"));
        super::merge_checks::clause_order(&m.clauses)?;
        // Names resolve case-insensitively here: Spark's case-sensitive resolution is refused.
        if flag("spark.sql.caseSensitive") == Some(true) {
            return Err(KrishivUnsupportedFeature {
                feature: "MERGE INTO with spark.sql.caseSensitive = true".to_owned(),
            }
            .into());
        }
        // An app session changes no schema (DP-E2): a statement that asks for it is refused, and a
        // server-wide default does not apply to it.
        if m.with_schema_evolution {
            self.refuse_app(
                krishiv_sql::StatementClass::Write,
                "a write that changes the table's schema",
            )?;
        }
        let evolve = m.with_schema_evolution
            || (!spark_rule && flag(AUTO_MERGE_CONF) == Some(true) && !self.is_app());
        let columns: Vec<TableColumn> = probe
            .analyzed
            .output
            .iter()
            .zip(&probe.analyzed.output_declared)
            .map(|(c, declared)| TableColumn {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                char_varchar: declared.clone(),
            })
            .collect();
        let with_row_id = hidden_columns::with_row_id(&columns, &*table);
        // The source is a query of the statement: inside a script it reads the script's locals
        // (only the target probe above runs without them).
        let source = match &m.source {
            MergeSourceFrame::Query(query) => self.nested_frame(query).await?,
            // A frame plans on its own session: it reads the statement's clock too.
            MergeSourceFrame::Frame(frame) => {
                let mut source = frame.as_ref().clone();
                source.session.query_start = self.query_start;
                source
            }
        };
        let source_schema = source.schema().await?;
        let source_columns: Vec<String> = source_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        // `*` under schema evolution adds the source's columns and nested fields the target lacks.
        let star = m.clauses.iter().any(|c| {
            matches!(
                c.action,
                ClauseAction::UpdateStar | ClauseAction::InsertStar
            )
        });
        // An explicit assignment of a column the target has adds the nested fields of the
        // source's column of that name too; the fields a value lacks become NULL (unlike `*`).
        let evolved: Vec<TableColumn> = if evolve && star {
            evolved_columns(&columns, &source_schema, is_delta, &m.target)?
        } else if evolve {
            let assigned = assigned_by_name(m, &columns, &source_schema);
            evolved_columns(&columns, &assigned, is_delta, &m.target)?
        } else {
            columns.clone()
        };
        // The presence markers take names that no target or source column spells.
        let taken: Vec<&str> = columns
            .iter()
            .map(|c| c.name.as_str())
            .chain(source_columns.iter().map(String::as_str))
            .collect();
        let target_present = fresh(TARGET_PRESENT, &taken);
        let source_present = fresh(SOURCE_PRESENT, &taken);
        let ordinal = fresh(SOURCE_ORDINAL, &taken);
        let target_frame = |files: Option<Vec<Vec<u8>>>| {
            let (name, entry) = self.state.catalog.put_hidden_provider(
                with_row_id.clone(),
                Arc::new(Target {
                    table: Arc::clone(&table),
                    op: RowLevelOperation::Merge,
                    files,
                }),
            );
            let frame = self
                .hidden_frame(&name, entry, &with_row_id)
                .with_column(&target_present, lit(true))
                .alias(&m.target_alias);
            (name, frame)
        };
        let source_frame = |df: &DataFrame| {
            df.with_column(&source_present, lit(true))
                .alias(&m.source_alias)
        };

        // Analysis, on frames that read nothing.
        let (_, empty_target) = target_frame(Some(Vec::new()));
        let probe_source = source_frame(&source);
        let checks = super::merge_checks::Checks {
            target: &m.target,
            source_alias: &m.source_alias,
            target_alias: &m.target_alias,
            columns: &columns,
            target_columns: &with_row_id,
            evolved: &evolved,
            source_columns: &source_columns,
            table: &table,
            evolve,
            parser: &probe.env.parser,
        };
        let (probe_join, conflict) = checks.on(&empty_target, &probe_source, &m.on).await?;
        let (resolved, value_types) = checks
            .clauses(&m.clauses, &empty_target, &probe_source, &probe_join)
            .await?;
        // Off the source as the statement wrote it, before it is pinned or spilled.
        let lineage = self
            .merge_lineage(&probe.env, m, &resolved, &evolved, &source)
            .await;
        #[cfg(feature = "delta")]
        let lineage = self.retain_in_merge(lineage, m, &resolved, &columns).await;

        let has = |k: ClauseKind| resolved.iter().any(|c| c.kind == k);
        let (matched, inserts, by_source) = (
            has(ClauseKind::Matched),
            has(ClauseKind::NotMatched),
            has(ClauseKind::NotMatchedBySource),
        );
        let insert_only =
            !matched && !by_source && (spark_rule || flag(INSERT_ONLY_CONF) != Some(false));
        // One unconditional `DELETE` is the only `MATCHED` clause.
        let exempt = {
            let mut m_clauses = resolved.iter().filter(|c| c.kind == ClauseKind::Matched);
            matches!(
                (m_clauses.next(), m_clauses.next()),
                (Some(c), None) if c.delete && c.condition.is_none()
            )
        };
        if let CardinalityRule::TableCombines { deletes } = rule {
            // Spark with Hudi 1.2.1 deletes by key, also a row the rest of `ON` excludes.
            let by_key = || {
                let on = on_of(&m.on, &probe.env.parser)?;
                let keys = table.match_columns();
                Ok::<_, KrishivError>(equates_only(&on, &m.target_alias, &m.source_alias, &keys))
            };
            let refused = if by_source {
                Some("a NOT MATCHED BY SOURCE clause")
            } else if resolved.iter().any(|c| c.delete) && !(exempt && deletes) {
                // Spark with Hudi 1.2.1 keeps such rows or updates them.
                Some(
                    "a DELETE clause, unless it is the only MATCHED clause, has no condition and the \
                     table is copy-on-write with an ordering column",
                )
            } else if resolved.iter().any(|c| c.delete) && !by_key()? {
                Some("a DELETE clause and an ON condition other than equalities of its key columns")
            } else {
                None
            };
            if let Some(what) = refused {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("MERGE INTO a table of this format with {what}"),
                }
                .into());
            }
        }

        // A retry of a committed MERGE stops here: its source would join the merged table, where a
        // row the first run inserted can match twice and fail the statement.
        if let Some(key) = krishiv_exec::planner::idempotency_key_option(&key_options)
            && table.has_idempotency_key(&key).await?
        {
            tracing::info!(
                target: "krishiv::dml",
                key = key.as_str(),
                table = m.target.as_str(),
                "MERGE skipped: the table already records its idempotency key"
            );
            return match table.output(&RowLevelCounts::affected(0)) {
                Some(batch) => self
                    .script_result(batch.schema(), vec![batch])
                    .await
                    .map(Some),
                None => self.empty_frame().await.map(Some),
            };
        }

        // 1. The source: as it is (insert-only), a pinned snapshot, or a spilled copy
        // (`merge_source.rs`).
        let materialize_started = std::time::Instant::now();
        let held = self.merge_source(&source, insert_only).await?;
        let source_rows = match held.rows {
            Some(n) => Some(n),
            // An insert-only MERGE reads its source once, in the rewrite, which counts it (the
            // observation `SOURCE_ROWS_OBSERVATION`, read by the table at commit), as delta-spark
            // counts `numSourceRows` in the same pass (`incrSourceRowCountExpr`).
            None if insert_only => None,
            // Only the metric needs it.
            None => Some(held.frame.clone().internal().count().await?),
        };
        let materialize_ms = if held.kind == super::merge_source::SourceKind::Spilled {
            materialize_started.elapsed().as_millis()
        } else {
            0
        };
        let s = source_frame(&held.frame);
        let on = m.on.column(&probe.env.parser)?;
        let tp = qualified(&m.target_alias, &target_present);
        let sp = qualified(&m.source_alias, &source_present);
        let guards: Vec<Column> = resolved
            .iter()
            .map(|c| {
                let kind = match c.kind {
                    ClauseKind::Matched => format!("{tp} IS NOT NULL AND {sp} IS NOT NULL"),
                    ClauseKind::NotMatched => format!("{tp} IS NULL"),
                    ClauseKind::NotMatchedBySource => {
                        format!("{tp} IS NOT NULL AND {sp} IS NULL")
                    }
                };
                Ok(expr(&kind)?.and(hit(c)))
            })
            .collect::<Result<_, KrishivError>>()?;
        // The clause that fires for a joined row (its index), -1 to copy a target row, -2 to drop
        // a source row.
        let action = first_of(
            guards
                .iter()
                .zip(0_i64..)
                .map(|(g, i)| (g.clone(), lit(i)))
                .collect(),
            call_function(
                "if",
                [
                    expr(&format!("{tp} IS NOT NULL"))?,
                    lit(-1_i64),
                    lit(-2_i64),
                ],
            ),
        );

        // 2. The touched files and the counts.
        let find_started = std::time::Instant::now();
        let found = if insert_only {
            Found {
                per_clause: vec![0; resolved.len()],
                ..Found::default()
            }
        } else {
            let (_, whole) = target_frame(None);
            let how = match (inserts, by_source) {
                (true, true) => JoinType::FullOuter,
                (true, false) => JoinType::RightOuter,
                (false, true) => JoinType::LeftOuter,
                (false, false) => JoinType::Inner,
            };
            let touch = if !inserts && !by_source {
                // Every clause is `MATCHED`: a file is touched by a row some clause holds for.
                let any = resolved
                    .iter()
                    .map(hit)
                    .reduce(Column::or)
                    .unwrap_or_else(|| lit(false));
                expr(&format!("{sp} IS NOT NULL"))?.and(any)
            } else {
                expr(&format!("{tp} IS NOT NULL"))?
            };
            let insert_codes: Vec<String> = resolved
                .iter()
                .zip(0_i64..)
                .filter(|(c, _)| c.insert)
                .map(|(_, i)| i.to_string())
                .collect();
            let rows = whole.join(&s, on.clone(), how).select([
                expr(&qualified(&m.target_alias, ROW_FILE_COLUMN))?.alias("f"),
                expr(&qualified(&m.target_alias, ROW_POSITION_COLUMN))?.alias("i"),
                expr(&sp)?.alias("sp"),
                action.clone().alias("act"),
                call_function("if", [touch, lit(1_i64), lit(0_i64)]).alias("touch"),
            ]);
            let ins = if insert_codes.is_empty() {
                "0".to_owned()
            } else {
                format!("if(act IN ({}), 1, 0)", insert_codes.join(", "))
            };
            let per_row = rows.group_by([col("f"), col("i")]).agg([
                crate::functions::count(col("sp")).alias("pairs"),
                crate::functions::max(col("touch")).alias("touch"),
                crate::functions::max(col("act")).alias("act"),
                crate::functions::sum(expr(&ins)?).alias("ins"),
            ]);
            // A row's address is not a file to list: what counts is whether there is a target row.
            let per_row = if table.addresses_rows() {
                per_row.with_column("f", expr("if(f IS NULL, f, CAST('' AS BINARY))")?)
            } else {
                per_row
            };
            let per_file = per_row.group_by([col("f"), col("act")]).agg([
                expr("count(*)")?.alias("rows"),
                crate::functions::max(col("touch")).alias("touch"),
                crate::functions::sum(expr("if(f IS NOT NULL AND pairs > 1, 1, 0)")?)
                    .alias("multiple"),
                crate::functions::sum(col("ins")).alias("ins"),
            ]);
            // Folded a batch at a time: the summary (a row per file and action) is not held.
            let mut fold = FoundFold::new(resolved.len());
            let mut stream = per_file.internal().execute_stream().await?;
            while let Some(batch) = stream.next().await {
                fold.add(&batch?)?;
            }
            fold.finish()
        };
        let scan_ms = find_started.elapsed().as_millis();

        // 3. The multiple-match check (an insert-only `MERGE` skips it).
        let combines = matches!(rule, CardinalityRule::TableCombines { .. });
        // Spark checks the cardinality of `MATCHED` clauses only.
        let exempt = exempt || (spark_rule && !matched);
        if found.multiple > 0 && !exempt && !combines {
            if spark_rule {
                return Err(krishiv_common::error::MergeCardinalityViolation {}.into());
            }
            return Err(
                krishiv_common::error::DeltaMultipleSourceRowMatchingTargetRowInMerge {
                    usage_reference: super::merge_checks::USAGE_REFERENCE.to_owned(),
                }
                .into(),
            );
        }

        // 4. The rewrite. Merge-on-read (the table records changed rows as deletes,
        // `RowLevelTable::merge_on_read`): only the rows a clause fires for, each target row
        // with its row id and whether it is written (`UPDATE`) or only deleted.
        let merge_on_read = !insert_only
            && table.merge_on_read(
                Some(&on_of(&m.on, &probe.env.parser)?),
                Some(&m.target_alias),
            );
        let (target_name, rewrite) = if insert_only {
            // Every row of the anti join is a source row no target row matches: the clauses'
            // own conditions decide.
            let (name, whole) = target_frame(None);
            let counted = s.observe_named(SOURCE_ROWS_OBSERVATION, [expr("count(*)")?]);
            let rows = counted.join(&whole, on, JoinType::LeftAnti);
            let guards: Vec<Column> = resolved.iter().map(hit).collect();
            let keep = first_of(
                guards.iter().map(|g| (g.clone(), lit(true))).collect(),
                lit(false),
            );
            (
                name,
                merge_project(
                    &rows.filter(keep),
                    &resolved,
                    &guards,
                    (&columns, &evolved),
                    None,
                    Vec::new(),
                )?,
            )
        } else {
            let files = (!table.addresses_rows()).then(|| found.touched.clone());
            let (name, touched) = target_frame(files);
            let how = if inserts {
                JoinType::FullOuter
            } else {
                JoinType::LeftOuter
            };
            // A table that combines the rows of one key itself keeps the last one it is given (with
            // no ordering column), as Spark's write does: the join does not keep the source's order.
            let rows = if combines && (found.multiple > 0 || inserts) {
                let numbered = source_frame(&held.frame.with_column(
                    &ordinal,
                    call_function("monotonically_increasing_id", Vec::<Column>::new()),
                ));
                touched.join(&numbered, on, how).sort([col(&ordinal)])
            } else {
                touched.join(&s, on, how)
            };
            // The rows an `UPDATE` or `INSERT` clause writes; the rest are moved as they are.
            let changed = first_of(
                resolved
                    .iter()
                    .zip(&guards)
                    .map(|(c, g)| (g.clone(), lit(!c.delete)))
                    .collect(),
                lit(false),
            );
            // Merge-on-read writes no row that only matches, so it repeats none.
            let mut extra = hidden_columns::carried(
                caps.row_lineage,
                &m.target_alias,
                Some(changed.clone()),
                found.multiple > 0 && !merge_on_read,
            )?;
            if merge_on_read {
                let fires = first_of(
                    guards.iter().map(|g| (g.clone(), lit(true))).collect(),
                    lit(false),
                );
                extra.extend([
                    expr(&qualified(&m.target_alias, ROW_FILE_COLUMN))?.alias(ROW_FILE_COLUMN),
                    expr(&qualified(&m.target_alias, ROW_POSITION_COLUMN))?
                        .alias(ROW_POSITION_COLUMN),
                    changed.alias(ROW_WRITE_COLUMN),
                ]);
                let project = merge_project(
                    &rows.filter(fires),
                    &resolved,
                    &guards,
                    (&columns, &evolved),
                    Some(&m.target_alias),
                    extra,
                )?;
                (name, project)
            } else {
                let keep = first_of(
                    resolved
                        .iter()
                        .zip(&guards)
                        .map(|(c, g)| (g.clone(), lit(!c.delete)))
                        .collect(),
                    expr(&format!("{tp} IS NOT NULL"))?,
                );
                (
                    name,
                    merge_project(
                        &rows.filter(keep),
                        &resolved,
                        &guards,
                        (&columns, &evolved),
                        Some(&m.target_alias),
                        extra,
                    )?,
                )
            }
        };
        let analysis = rewrite.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let target = find_scan(analysis.analyzed.plan.root(), &target_name)
            .ok_or_else(|| internal("a MERGE rewrite that reads no target".to_owned()))?;
        // The rewrite's own read of the target is the hidden provider: a scan of the target in it
        // is an assignment subquery's read of the table. The source is read before the rewrite (a
        // snapshot or a spilled copy), so its own plan is asked too.
        let source_analysis = source.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &source_analysis.analyzed)?;
        let rereads = |plan: &krishiv_plan::LogicalPlan, catalog: &crate::catalog::QueryCatalog| {
            #[cfg(feature = "delta")]
            if let Some(root) = &delta_root {
                return crate::catalog::reads_delta_root(plan, root, catalog);
            }
            let _ = catalog;
            crate::catalog::reads_source(plan, &scan.source)
        };
        let rereads_target = rereads(analysis.analyzed.plan.root(), &analysis.env.catalog)
            || rereads(
                source_analysis.analyzed.plan.root(),
                &source_analysis.env.catalog,
            );
        // The conflict check reads the table by the `ON` condition's target conjuncts; a `NOT
        // MATCHED BY SOURCE` clause reads every row, and so does a rewrite that reads the target
        // again (as an `UPDATE` does: `row_level.rs` `read_filter`).
        let read_filter = if by_source || rereads_target {
            None
        } else {
            Some(Arc::new(on_of(&m.on, &probe.env.parser)?))
        };
        let mut request = RowLevelWrite::new(
            RowLevelOperation::Merge,
            m.target.clone(),
            Arc::clone(physical.schema()),
            found.touched.clone(),
            read_filter.clone(),
        )
        // Spark plans an insert-only `MERGE` as an append: no conflict check of its read.
        .with_read(
            (!(spark_rule && insert_only))
                .then(|| ReadContext::new(read_filter, ReadFiles::Unknown)),
        );
        // An older worker does not read the filter: the commit then takes every row as read.
        let unread = !self.every_worker_reads(krishiv_plan_codec::Feature::TableWriteConflict);
        request = conflict.on(request, by_source || rereads_target || unread);
        #[cfg(test)]
        super::row_level::tests::READ_FILTERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((
                m.target.clone(),
                request.read_filter.is_some(),
                request.conflict_filter.is_some(),
            ));
        request.write_id = Some(crate::session::job_uuid());
        if evolved.len() != columns.len()
            || evolved
                .iter()
                .zip(&columns)
                .any(|(new, old)| new.data_type != old.data_type)
        {
            request
                .options
                .insert("mergeSchema".to_owned(), "true".to_owned());
        }
        let count_of = |pick: &dyn Fn(&Resolved) -> bool| -> u64 {
            resolved
                .iter()
                .zip(&found.per_clause)
                .filter(|(c, _)| pick(c))
                .map(|(_, n)| *n)
                .sum()
        };
        let matched_updated =
            count_of(&|c| c.kind == ClauseKind::Matched && !c.delete && !c.insert);
        let matched_deleted = count_of(&|c| c.kind == ClauseKind::Matched && c.delete);
        let by_source_updated =
            count_of(&|c| c.kind == ClauseKind::NotMatchedBySource && !c.delete);
        let by_source_deleted = count_of(&|c| c.kind == ClauseKind::NotMatchedBySource && c.delete);
        let counts = serde_json::json!({
            "source_rows": source_rows,
            "source_rows_observation": source_rows.is_none().then_some(SOURCE_ROWS_OBSERVATION),
            "matched_updated": matched_updated,
            "matched_deleted": matched_deleted,
            "not_matched_by_source_updated": by_source_updated,
            "not_matched_by_source_deleted": by_source_deleted,
            "inserted": (!insert_only).then_some(found.inserted),
            "materialize_ms": u64::try_from(materialize_ms).unwrap_or(u64::MAX),
        });
        let clauses: Vec<serde_json::Value> = m
            .clauses
            .iter()
            .map(|c| {
                serde_json::json!({
                    "kind": c.kind.json(),
                    "action": c.action.json(),
                    "condition": c.condition.as_ref().map(MergeExpr::text),
                })
            })
            .collect();
        let options = [
            (COUNTS_OPTION, counts.to_string()),
            (
                CLAUSES_OPTION,
                serde_json::Value::Array(clauses).to_string(),
            ),
            (CONDITION_OPTION, m.on.text().to_owned()),
            (SCAN_MS_OPTION, scan_ms.to_string()),
            (ALIAS_OPTION, m.target_alias.clone()),
        ];
        if merge_on_read {
            request
                .options
                .insert(MERGE_ON_READ_OPTION.to_owned(), "true".to_owned());
        }
        let combines = matches!(rule, CardinalityRule::TableCombines { .. });
        // A table that finds rows by key must know it also when the rewrite is not the short one.
        if (spark_rule && insert_only) || (combines && !matched && !by_source) {
            request
                .options
                .insert(INSERT_ONLY_OPTION.to_owned(), "true".to_owned());
        }
        for (k, v) in options {
            request.options.insert(k.to_owned(), v);
        }
        request.options.extend(key_options);
        request.options = super::row_level::with_conf_write_options(
            std::mem::take(&mut request.options),
            &analysis.env.config,
        );
        let plan =
            physical.map(|p| p.into_table_write(target, TableWriteRequest::RowLevel(request)));
        let written = async {
            let mut stream = self.run_internal(&plan, &analysis.env).await?;
            while let Some(batch) = stream.next().await {
                batch?;
            }
            Ok::<(), KrishivError>(())
        }
        .await;
        if let Err(e) = written {
            return Err(super::row_level::write_failed(
                &table,
                RowLevelOperation::Merge,
                e,
                &evolved,
                &value_types,
            ));
        }
        self.refresh_files();
        self.record_lineage(crate::session::command_row(), lineage);

        let mut out = RowLevelCounts::affected(0);
        out.updated = matched_updated + by_source_updated;
        out.deleted = matched_deleted + by_source_deleted;
        out.inserted = if insert_only { 0 } else { found.inserted };
        out.affected = out.updated + out.deleted + out.inserted;
        match table.output(&out) {
            Some(batch) => self
                .script_result(batch.schema(), vec![batch])
                .await
                .map(Some),
            None => self.empty_frame().await.map(Some),
        }
    }
}

/// The written rows of `rows` (the join, filtered): each target column (`evolved`: the target's
/// `columns`, then those the statement adds) the value of the first
/// clause that fires (an `UPDATE`'s value or the target's own, an `INSERT`'s value or `NULL`),
/// else the target's own (`target`: the target's alias; `None`: no target row is read, an
/// insert-only `MERGE`), then `extra`.
fn merge_project(
    rows: &DataFrame,
    resolved: &[Resolved],
    guards: &[Column],
    (columns, evolved): (&[TableColumn], &[TableColumn]),
    target: Option<&str>,
    extra: Vec<Column>,
) -> Result<DataFrame, KrishivError> {
    let mut select = Vec::with_capacity(evolved.len() + extra.len());
    for (i, c) in evolved.iter().enumerate() {
        let null = || {
            Column::new(krishiv_plan::Expr::literal(krishiv_plan::Literal::Null(
                Some(c.data_type.clone()),
            )))
        };
        let own = match (target, columns.get(i)) {
            (Some(t), Some(old)) => {
                let own = expr(&qualified(t, &c.name))?;
                if old.data_type == c.data_type {
                    own
                } else {
                    cast_by_name(own, &old.data_type, &c.data_type.as_nullable())
                }
            }
            // No target row is read, or the statement adds the column.
            _ => null(),
        };
        let mut branches = Vec::new();
        for (clause, guard) in resolved.iter().zip(guards) {
            if clause.delete {
                continue;
            }
            let value = match clause.exprs.get(i).cloned().flatten() {
                Some(v) => match clause.types.get(i).cloned().flatten() {
                    Some(from) => match (target, columns.get(i)) {
                        (Some(t), Some(old)) if clause.star_update => update_star(
                            Column::new(v),
                            &from,
                            expr(&qualified(t, &c.name))?,
                            &old.data_type,
                            &c.data_type.as_nullable(),
                        ),
                        _ => cast_by_name(Column::new(v), &from, &c.data_type.as_nullable()),
                    },
                    None => Column::new(v).cast_ansi(c.data_type.clone()),
                },
                None if clause.insert => null(),
                None => own.clone(),
            };
            branches.push((guard.clone(), value));
        }
        select.push(first_of(branches, own).alias(&c.name));
    }
    select.extend(extra);
    Ok(rows.select(select))
}

impl Session {
    /// The frame of `query`, analysed from inside a statement `sql` is already running. Boxed
    /// as `dyn` because `sql` awaits statements that await this.
    pub(super) fn nested_frame<'a>(
        &'a self,
        query: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<DataFrame, KrishivError>> + Send + 'a>> {
        Box::pin(async move { self.sql(query).await })
    }
}

/// The query a `MERGE` from the table `name` reads, whose spans index `text`: a plain read with its own
/// `WITH (...)` options, each as written, as Spark reads it (AstBuilder.scala 1286-1290 at v4.3.0).
/// A statement check analyzes the same query.
pub(crate) fn table_source_text(name: &DdlName, options: &[TableOption], text: &str) -> String {
    let slice = |span: krishiv_sql::ast::Span| text.get(span.start..span.end).unwrap_or_default();
    let with = if options.is_empty() {
        String::new()
    } else {
        let written: Vec<&str> = options.iter().map(|o| slice(o.span)).collect();
        format!(" WITH ({})", written.join(", "))
    };
    format!("SELECT * FROM {}{with}", slice(name.span()))
}

/// The scan of the table `name`, depth first. Looked up in the logical plan: a physical plan may
/// read one table in parts, which take no writes.
fn find_scan(plan: &krishiv_plan::LogicalPlan, name: &str) -> Option<krishiv_plan::Scan> {
    if let krishiv_plan::PlanNode::Scan(s) = &plan.node
        && let krishiv_plan::ReadSource::Table { name: parts, .. } = &s.source
        && parts.last().is_some_and(|p| p == name)
    {
        return Some(s.clone());
    }
    let mut found = None;
    plan.for_each_child(&mut |c| {
        if found.is_none() {
            found = find_scan(c, name);
        }
    });
    found
}

/// Whether every conjunct of `on` is `target.key = source.column` for a column of `keys`.
fn equates_only(on: &krishiv_plan::Expr, target: &str, source: &str, keys: &[String]) -> bool {
    use krishiv_plan::ExprNode;
    let ExprNode::Function(f) = &on.node else {
        return false;
    };
    let [left, right] = f.args.as_slice() else {
        return false;
    };
    if f.name.eq_ignore_ascii_case("and") {
        return [left, right]
            .iter()
            .all(|e| equates_only(e, target, source, keys));
    }
    let qualified = |e: &krishiv_plan::Expr, alias: &str| match &e.node {
        ExprNode::Column(c) => match c.name.as_slice() {
            [.., a, column] if a.eq_ignore_ascii_case(alias) => Some(column.clone()),
            _ => None,
        },
        _ => None,
    };
    let key_of = |t: &krishiv_plan::Expr, s: &krishiv_plan::Expr| {
        let column = qualified(t, target);
        column.is_some_and(|c| keys.iter().any(|k| k.eq_ignore_ascii_case(&c)))
            && qualified(s, source).is_some()
    };
    f.name == "==" && (key_of(left, right) || key_of(right, left))
}

/// The `ON` condition as the table's conflict check takes it (parsed, unresolved).
fn on_of(
    on: &MergeExpr,
    parser: &krishiv_sql::ParserOptions,
) -> Result<krishiv_plan::Expr, KrishivError> {
    Ok(on.column(parser)?.expr)
}

/// The find query's rows (`f`, `act`, `rows`, `touch`, `multiple`, `ins`) folded into a
/// [`Found`], a batch at a time.
struct FoundFold {
    found: Found,
    touched: BTreeSet<Vec<u8>>,
}

impl FoundFold {
    fn new(clauses: usize) -> Self {
        Self {
            found: Found {
                per_clause: vec![0; clauses],
                ..Found::default()
            },
            touched: BTreeSet::new(),
        }
    }

    fn add(&mut self, b: &RecordBatch) -> Result<(), KrishivError> {
        let long = |b: &RecordBatch, i: usize| -> Result<Vec<Option<i64>>, KrishivError> {
            let c = b
                .column(i)
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| internal("a MERGE count that is not a long".to_owned()))?;
            Ok((0..c.len())
                .map(|r| c.is_valid(r).then(|| c.value(r)))
                .collect())
        };
        let n = |v: Option<i64>| u64::try_from(v.unwrap_or(0)).unwrap_or(0);
        let file = b.column(0);
        let files: Vec<Option<Vec<u8>>> = match file.data_type() {
            ArrowType::Binary => file
                .as_binary::<i32>()
                .iter()
                .map(|v| v.map(<[u8]>::to_vec))
                .collect(),
            ArrowType::BinaryView => file
                .as_binary_view()
                .iter()
                .map(|v| v.map(<[u8]>::to_vec))
                .collect(),
            other => return Err(internal(format!("a touched file column of type {other}"))),
        };
        let (act, rows, touch, multiple, ins) = (
            long(b, 1)?,
            long(b, 2)?,
            long(b, 3)?,
            long(b, 4)?,
            long(b, 5)?,
        );
        let found = &mut self.found;
        for (r, f) in files.into_iter().enumerate() {
            let get = |v: &[Option<i64>]| v.get(r).copied().flatten();
            match f {
                None => found.inserted += n(get(&ins)),
                Some(f) => {
                    if get(&touch).unwrap_or(0) > 0 {
                        self.touched.insert(f);
                    }
                    found.multiple += n(get(&multiple));
                    if let Some(a) = get(&act).and_then(|a| usize::try_from(a).ok())
                        && let Some(slot) = found.per_clause.get_mut(a)
                    {
                        *slot += n(get(&rows));
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Found {
        let mut found = self.found;
        found.touched = self.touched.into_iter().collect();
        found
    }
}

#[cfg(all(test, feature = "delta"))]
#[test]
fn the_delta_connector_reads_the_same_merge_option_keys() {
    use krishiv_connectors_delta::write::merge as d;
    assert_eq!(COUNTS_OPTION, d::MERGE_COUNTS_OPTION);
    assert_eq!(CLAUSES_OPTION, d::MERGE_CLAUSES_OPTION);
}

impl Session {
    /// `MERGE INTO`: run through the target's row-level table when its provider offers one for
    /// `MERGE`, else Spark's v1 refusal after the table resolves.
    pub(crate) async fn exec_merge(
        &self,
        m: &krishiv_sql::ast::Merge,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        self.exec_merge_with(m, original, None).await
    }

    /// `DataFrame.mergeInto`: `target` (SQL text of its name) resolved and authorized exactly as
    /// the statement's target is, with the source, the condition and the clauses of `parts`.
    pub(crate) async fn exec_merge_frame(
        &self,
        target: &str,
        parts: MergeFrameParts,
    ) -> Result<DataFrame, KrishivError> {
        // Only the target of this statement is used; its source, condition and clause stand in for
        // the frame's, so the target takes the one path every `MERGE INTO` takes.
        let text =
            format!("MERGE INTO {target} USING (SELECT 1) AS s ON true WHEN MATCHED THEN DELETE");
        let env = self.query_env();
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, &env).await?;
        let krishiv_sql::ast::Statement::Merge(m) = &statement else {
            return Err(internal(
                "mergeInto did not build a MERGE statement".to_owned(),
            ));
        };
        self.exec_merge_with(m, &text, Some(parts)).await
    }

    async fn exec_merge_with(
        &self,
        m: &krishiv_sql::ast::Merge,
        original: &str,
        frame: Option<MergeFrameParts>,
    ) -> Result<DataFrame, KrishivError> {
        use krishiv_sql::ast::{MergeAction, MergeInsert, MergeMatched, MergeSource};
        let env = self.query_env();
        // What Spark analyzes before the target: the `ON` and clause expressions' subqueries and a
        // source that is a subquery (a time travel clause there is the error).
        let more: Vec<&krishiv_sql::ast::Expr> = std::iter::once(&m.on)
            .chain(m.clauses.iter().flat_map(|c| {
                let action: Vec<&krishiv_sql::ast::Expr> = match &c.action {
                    MergeAction::Update(assignments) => {
                        assignments.iter().map(|a| &a.value).collect()
                    }
                    MergeAction::Insert(MergeInsert::Values { values, .. }) => {
                        values.iter().collect()
                    }
                    _ => Vec::new(),
                };
                c.condition.iter().chain(action)
            }))
            .collect();
        let sources: Vec<&krishiv_sql::ast::Query> = match &m.source {
            MergeSource::Query { query, .. } => vec![&**query],
            _ => Vec::new(),
        };
        let changes = super::RowChanges {
            targets: &[],
            values: &[],
            condition: None,
            options: &m.options,
            more: &more,
            sources: &sources,
        };
        // The target's `WITH (...)` options reach no table of the session catalog: refused there.
        if !m.options.is_empty() {
            return self
                .exec_row_level_change(&m.target, None, "MERGE INTO TABLE", &changes, original)
                .await;
        }
        let target = self
            .row_level_target_checked(&m.target, "MERGE INTO TABLE", &env, &changes, original)
            .await?;
        let (name, quoted) = target.clone();
        // `DEFAULT` in a clause: delta-spark 4.4.1 on Spark 4.2.0 fails there with an
        // `INTERNAL_ERROR` (its `DELTA_MERGE_UNRESOLVED_EXPRESSION` is missing from Spark's
        // registry, `DEFAULTS.json` `update_and_merge`), so Krishiv refuses it by name rather than
        // guess what it would write. The refusal covers every MERGE target, not only Delta
        // (a `DEFAULT` there wrote NULL before). An `INSERT` column list that leaves a column out still takes
        // the column's default.
        let defaulted = m.clauses.iter().any(|c| match &c.action {
            MergeAction::Update(assignments) => assignments
                .iter()
                .any(|a| crate::command::is_bare_default(&a.value)),
            MergeAction::Insert(MergeInsert::Values { values, .. }) => {
                values.iter().any(crate::command::is_bare_default)
            }
            _ => false,
        });
        if defaulted {
            return Err(UnsupportedFeatureTableOperation {
                table_name: quoted,
                operation: "MERGE INTO TABLE with DEFAULT in a clause".to_owned(),
            }
            .into());
        }
        // The target's columns and defaults as its log has them now (a path target has no entry).
        let declared = self.declared_write_parts(&m.target, &env)?;
        let target_columns = self
            .target_columns(&name, &quoted, declared.clone(), &env)
            .await?;
        let slice = |span: krishiv_sql::ast::Span| {
            original
                .get(span.start..span.end)
                .unwrap_or_default()
                .to_owned()
        };
        // A declared target is known by its name as written: `t.branch_b` is `branch_b`.
        let written = declared.filter(|_| m.target_alias.is_none());
        let target_alias = m.target_alias.as_ref().map_or_else(
            || {
                let last = written.as_ref().and_then(|w| w.last());
                last.unwrap_or(&name.name).clone()
            },
            |a| a.value.clone(),
        );
        let (source, source_alias) = match &m.source {
            MergeSource::Table {
                name,
                options,
                alias,
                ..
            } => {
                let last = match name {
                    krishiv_sql::ast::DdlName::Parts(p) => {
                        p.parts.last().map(|i| i.value.clone()).unwrap_or_default()
                    }
                    other => slice(other.span()),
                };
                (
                    table_source_text(name, options, original),
                    alias.as_ref().map_or(last, |a| a.value.clone()),
                )
            }
            MergeSource::Query { query, alias, .. } => (
                slice(query.span),
                alias.as_ref().map_or_else(
                    || "__auto_generated_subquery_name".to_owned(),
                    |a| a.value.clone(),
                ),
            ),
            _ => return Err(internal("a MERGE source of an unknown form".to_owned())),
        };
        // A `SET` or `INSERT` column resolves against the target as delta-spark resolves it (a
        // delta-spark 4.4.1 run): under an alias only the alias qualifies it, else the table's
        // name, `namespace.name` or `spark_catalog.namespace.name` (any case). Any other first part
        // stays, so it is a nested field or, naming no target column, an unresolved name.
        let explicit_alias = m.target_alias.is_some();
        let target_key = |parts: &[&str]| -> (String, Vec<String>) {
            if let Some(written) = &written {
                let rest = super::declared_writes::unqualified(parts, written);
                return (
                    rest.join("."),
                    rest.iter().map(|p| (*p).to_owned()).collect(),
                );
            }
            let qualifiers: Vec<Vec<&str>> = if explicit_alias {
                vec![vec![target_alias.as_str()]]
            } else {
                vec![
                    vec!["spark_catalog", name.namespace.as_str(), name.name.as_str()],
                    vec![name.namespace.as_str(), name.name.as_str()],
                    vec![name.name.as_str()],
                ]
            };
            let skip = qualifiers
                .iter()
                .find(|q| {
                    parts.len() > q.len()
                        && q.iter()
                            .zip(parts.iter())
                            .all(|(a, b)| a.eq_ignore_ascii_case(b))
                })
                .map_or(0, Vec::len);
            let rest = &parts[skip..];
            (
                rest.join("."),
                rest.iter().map(|p| (*p).to_owned()).collect(),
            )
        };
        fn names(parts: &[krishiv_sql::ast::Ident]) -> Vec<&str> {
            parts.iter().map(|p| p.value.as_str()).collect()
        }
        // A column an `INSERT` clause leaves out takes its default (Spark's
        // `ResolveDefaultColumns` on the `INSERT` action; `DEFAULTS.json` `update_and_merge`),
        // else `NULL`.
        let with_defaults = |mut assignments: Vec<Assignment<MergeExpr>>| {
            for c in target_columns.iter().flatten() {
                let written = assignments
                    .iter()
                    .any(|a| !a.nested() && a.column.eq_ignore_ascii_case(&c.name));
                if let (false, Some(d)) = (written, &c.default) {
                    assignments.push(Assignment {
                        parts: vec![c.name.clone()],
                        declared_default: true,
                        column: c.name.clone(),
                        value: Some(format!("CAST(({d}) AS {})", c.data_type.sql()).into()),
                    });
                }
            }
            assignments
        };
        let mut clauses = Vec::with_capacity(m.clauses.len());
        for c in &m.clauses {
            let kind = match c.matched {
                MergeMatched::Matched => ClauseKind::Matched,
                MergeMatched::NotMatchedBySource => ClauseKind::NotMatchedBySource,
                _ => ClauseKind::NotMatched,
            };
            let action = match &c.action {
                MergeAction::Update(assignments) => ClauseAction::Update(
                    assignments
                        .iter()
                        .map(|a| {
                            let (column, parts) = target_key(&names(&a.target.parts));
                            Assignment {
                                column,
                                parts,
                                declared_default: false,
                                value: (!crate::command::is_bare_default(&a.value))
                                    .then(|| slice(a.value.span).into()),
                            }
                        })
                        .collect(),
                ),
                MergeAction::UpdateStar => ClauseAction::UpdateStar,
                MergeAction::Delete => ClauseAction::Delete,
                MergeAction::Insert(MergeInsert::Star) => ClauseAction::InsertStar,
                MergeAction::Insert(MergeInsert::Values {
                    columns, values, ..
                }) => {
                    let assignments: Vec<Assignment<MergeExpr>> = columns
                        .iter()
                        .zip(values)
                        .map(|(c, v)| {
                            let (column, parts) = target_key(&names(&c.parts));
                            Assignment {
                                parts,
                                column,
                                declared_default: false,
                                value: (!crate::command::is_bare_default(v))
                                    .then(|| slice(v.span).into()),
                            }
                        })
                        .collect();
                    ClauseAction::Insert(with_defaults(assignments))
                }
                _ => return Err(internal("a MERGE action of an unknown form".to_owned())),
            };
            clauses.push(MergeClause {
                kind,
                condition: c.condition.as_ref().map(|e| slice(e.span).into()),
                action,
            });
        }
        let (source, source_alias, on, clauses) = match frame {
            None => (
                source.into(),
                source_alias,
                slice(m.on.span).into(),
                clauses,
            ),
            Some(parts) => {
                let assigned = |set: Vec<(Vec<String>, Column)>| -> Vec<Assignment<MergeExpr>> {
                    set.into_iter()
                        .map(|(key, value)| {
                            let key: Vec<&str> = key.iter().map(String::as_str).collect();
                            let (column, parts) = target_key(&key);
                            Assignment {
                                column,
                                parts,
                                declared_default: false,
                                value: Some(value.into()),
                            }
                        })
                        .collect()
                };
                let clauses = parts
                    .clauses
                    .into_iter()
                    .map(|c| MergeClause {
                        kind: c.kind,
                        condition: c.condition.map(MergeExpr::from),
                        action: match c.action {
                            MergeFrameAction::Update(set) => ClauseAction::Update(assigned(set)),
                            MergeFrameAction::UpdateStar => ClauseAction::UpdateStar,
                            MergeFrameAction::Delete => ClauseAction::Delete,
                            MergeFrameAction::Insert(set) => {
                                ClauseAction::Insert(with_defaults(assigned(set)))
                            }
                            MergeFrameAction::InsertStar => ClauseAction::InsertStar,
                        },
                    })
                    .collect();
                (
                    MergeSourceFrame::Frame(Box::new(parts.source)),
                    parts.source_alias,
                    parts.on.into(),
                    clauses,
                )
            }
        };
        let statement = MergeStatement {
            with_schema_evolution: m.with_schema_evolution,
            target: quoted.clone(),
            target_alias,
            source,
            source_alias,
            on,
            clauses,
        };
        // The statement's hidden tables (the target's scans, the source's copy) go at its end,
        // a cancelled one's too.
        let ran = super::row_level::Swept::new(
            Arc::clone(&self.state.catalog),
            self.run_merge(&statement),
        )
        .await;
        if let Some(done) = ran? {
            // The table's data changed: what read it is stale (as after an `INSERT`).
            self.state.catalog.store.bump();
            self.forget_column_stats(&name);
            self.forget_cached(&name);
            #[cfg(feature = "delta")]
            {
                use crate::store::CatalogStore as _;
                // Every catalog table at the target's location follows the log: a target named
                // by path has no entry of its own, and others may name the same location.
                let location = match self.state.catalog.store.table(&name.namespace, &name.name) {
                    Some(entry) => Some(entry.location.display().to_string()),
                    None => match crate::access::ddl_parts(&m.target, &env)?.as_slice() {
                        [format, path] if format.eq_ignore_ascii_case("delta") => {
                            Some(path.clone())
                        }
                        _ => None,
                    },
                };
                if let Some(location) = location {
                    self.follow_path_write(&self.qualify_path(&location)?)
                        .await?;
                }
            }
            return Ok(done);
        }
        // No MERGE-capable row-level table: the refusal path, on the target already checked.
        self.exec_row_level_change_on(
            &m.target,
            target,
            None,
            "MERGE INTO TABLE",
            &changes,
            original,
        )
        .await
    }
}

/// The fields of `source` named like a column of the target that a clause of `m` assigns
/// (`UPDATE SET c = ..`, `INSERT (c) VALUES (..)`). Only the target path counts, whatever the
/// value is (delta-spark 4.4.1, `filterSchema` in `ResolveDeltaMergeInto`).
fn assigned_by_name(
    m: &MergeStatement,
    columns: &[TableColumn],
    source: &arrow_schema::Schema,
) -> arrow_schema::Schema {
    let same = |a: &str, b: &str| a.trim().trim_matches('`').eq_ignore_ascii_case(b);
    let assigns = |name: &str| {
        m.clauses.iter().any(|c| match &c.action {
            ClauseAction::Update(assignments) | ClauseAction::Insert(assignments) => {
                assignments.iter().any(|a| match a.parts.as_slice() {
                    [column] => same(column, name),
                    [alias, column] => same(alias, &m.target_alias) && same(column, name),
                    _ => false,
                })
            }
            _ => false,
        })
    };
    arrow_schema::Schema::new(
        source
            .fields()
            .iter()
            .filter(|f| {
                columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(f.name()))
                    && assigns(f.name())
            })
            .cloned()
            .collect::<Vec<_>>(),
    )
}

/// The target's columns after a `*` clause under schema evolution: with the columns and nested
/// fields only the source has. Delta tables alone take new columns; another table refuses them.
fn evolved_columns(
    columns: &[TableColumn],
    source: &arrow_schema::Schema,
    delta: bool,
    target: &str,
) -> Result<Vec<TableColumn>, KrishivError> {
    #[cfg(feature = "delta")]
    if delta {
        let source = source
            .fields()
            .iter()
            .map(|f| Ok((f.name().clone(), DataType::from_arrow_field(f)?)))
            .collect::<Result<Vec<_>, KrishivError>>()?;
        return super::delta_evolution::merged_columns(columns, &source, true, target);
    }
    let _ = (delta, target);
    let new = source.fields().iter().find(|f| {
        !columns
            .iter()
            .any(|c| c.name.to_lowercase() == f.name().to_lowercase())
    });
    match new {
        Some(f) => Err(KrishivUnsupportedFeature {
            feature: format!(
                "MERGE INTO with schema evolution (adding the column `{}`)",
                f.name()
            ),
        }
        .into()),
        None => Ok(columns.to_vec()),
    }
}

/// [`cast_by_name`] for an `UPDATE SET *` value: the fields of the target's struct `own` (type
/// `old`) that the source lacks keep their value.
fn update_star(
    value: Column,
    from: &DataType,
    own: Column,
    old: &DataType,
    to: &DataType,
) -> Column {
    #[cfg(feature = "delta")]
    {
        super::delta_evolution::by_name_keeping(value, from, own, old, to, 0)
    }
    #[cfg(not(feature = "delta"))]
    {
        let _ = (own, old);
        cast_by_name(value, from, to)
    }
}

/// `value` of type `from` stored as `to`, its struct fields paired by name.
fn cast_by_name(value: Column, from: &DataType, to: &DataType) -> Column {
    #[cfg(feature = "delta")]
    {
        super::delta_evolution::by_name(value, from, to, 0)
    }
    #[cfg(not(feature = "delta"))]
    {
        let _ = from;
        value.cast_ansi(to.clone())
    }
}
