// SPDX-License-Identifier: Apache-2.0
//! Relation nodes, unresolved and resolved, and the versioned [`Plan`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use krishiv_common::error::KrishivError;

use crate::dag::{self, Memo};
use crate::walk::{self, Node};
use crate::{AttrId, BoundColumn, Expr, Origin, PythonUdfRef, SortOrder};

mod asof;
mod generator;
pub use asof::{AsOfDirection, AsOfMatch};
pub use generator::{GeneratorKind, generator_arg};
mod source;
pub(crate) use source::GENERATED_METADATA_KEY;
pub use source::{
    ApproxNearest, ReadSource, Scan, TableVersion, TableVersionSpec, TimeTravel, TimeTravelOption,
    without_generated_marker,
};

/// The IR version a [`Plan`] is written in. It changes when a node changes
/// meaning; adding a node or field does not change it before 1.0.
pub const IR_VERSION: u32 = 1;

/// A logical plan with the IR version it is written in, checked to be
/// within [`crate::MAX_DEPTH`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    ir_version: u32,
    root: Arc<LogicalPlan>,
}

impl Plan {
    /// A plan in the current [`IR_VERSION`].
    ///
    /// # Errors
    /// `FAILED_TO_PARSE_TOO_COMPLEX` when the plan nests deeper than
    /// [`crate::MAX_DEPTH`] (see [`crate::check_depth`]).
    pub fn try_new(root: impl Into<Arc<LogicalPlan>>) -> Result<Self, KrishivError> {
        let root = root.into();
        crate::check_depth(&root)?;
        Ok(Self {
            ir_version: IR_VERSION,
            root,
        })
    }

    /// [`Plan::try_new`] with the heights of nodes the caller already measured (see
    /// [`crate::walk::too_deep_known`]); the analyzer's, for a result whose prefix it checked before.
    pub(crate) fn try_new_known(
        root: Arc<LogicalPlan>,
        heights: &mut crate::walk::PtrMap<usize, usize>,
    ) -> Result<Self, KrishivError> {
        if crate::walk::too_deep_known(crate::walk::Node::Plan(&root), heights) {
            return Err(krishiv_common::error::FailedToParseTooComplex {}.into());
        }
        Ok(Self {
            ir_version: IR_VERSION,
            root,
        })
    }

    /// The IR version.
    #[must_use]
    pub const fn ir_version(&self) -> u32 {
        self.ir_version
    }

    /// The root node.
    #[must_use]
    pub const fn root(&self) -> &Arc<LogicalPlan> {
        &self.root
    }
}

/// A relation: a node and its [`Origin`]. Children are shared through `Arc`.
///
/// `PartialEq` compares everything, origins included (see [`Expr`]), in
/// time linear in the distinct nodes even when subtrees are shared;
/// `Debug` prints a shared subtree once. Dropping a plan never recurses.
#[derive(Clone)]
pub struct LogicalPlan {
    /// What the relation is.
    pub node: PlanNode,
    /// Where it came from.
    pub origin: Origin,
}

/// What joins the parts of a qualified table-function name in
/// [`PlanNode::TableFunction`]: a control character no identifier holds, so a
/// quoted name with a dot in it stays one part.
pub const TABLE_FUNCTION_NAME_SEP: char = '\u{1f}';

/// What joins the parts of a multi-part [`PlanNode::SubqueryAlias`] alias (a
/// global temporary view's `global_temp.v`): a control character no identifier
/// holds, so a quoted alias with a dot in it stays one part.
pub const ALIAS_PART_SEP: char = '\u{1e}';

/// The kept range `[lower, upper)` of a [`PlanNode::Sample`]'s draws,
/// compared bit for bit (so a plan stays `Eq`).
#[derive(Debug, Clone, Copy)]
pub struct SampleBounds {
    /// Inclusive lower bound (Spark's `lowerBound`).
    pub lower: f64,
    /// Exclusive upper bound (Spark's `upperBound`).
    pub upper: f64,
}

impl PartialEq for SampleBounds {
    fn eq(&self, other: &Self) -> bool {
        self.lower.to_bits() == other.lower.to_bits()
            && self.upper.to_bits() == other.upper.to_bits()
    }
}

impl Eq for SampleBounds {}

/// The query vector of a [`PlanNode::VectorSearch`], compared bit for bit (so a plan stays `Eq`).
#[derive(Debug, Clone)]
pub struct QueryVector(pub Arc<[f32]>);

impl PartialEq for QueryVector {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(other.0.iter())
                .all(|(a, b)| a.to_bits() == b.to_bits())
    }
}

impl Eq for QueryVector {}

/// What a [`PlanNode::ColumnNames`] does with its input's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnNamesOp {
    /// `toDF(names)`: every column renamed by position (Spark's
    /// `UnresolvedSubqueryColumnAliases`); the count must match.
    ToDf(Vec<String>),
    /// `withColumnsRenamed`: each `(existing, new)` pair in turn renames every column whose
    /// name matches `existing` under the session's case rule; names that match nothing are
    /// ignored (Spark's `UnresolvedStarWithColumnsRenames`).
    Rename(Vec<(String, String)>),
    /// `drop`: the columns whose name matches any of `names` are left out, every match, and
    /// names that match nothing are ignored (Spark's `Dataset.drop(colNames*)`). Each of
    /// `columns` (a plain one-part column written as an expression, `drop(col("a"))`) is
    /// resolved like any column reference over the input instead: several matches are
    /// `AMBIGUOUS_REFERENCE`, none is ignored, and the one found is dropped by id (Spark's
    /// `ResolveDataFrameDropColumns`).
    Drop {
        /// Names dropped by name.
        names: Vec<String>,
        /// Column references resolved over the input.
        columns: Vec<String>,
    },
    /// `na.drop`: keeps the rows with at least `min_non_nulls` values that are neither NULL
    /// nor, for a float or double column, NaN, among the columns `subset` names (all of the
    /// input's columns when it is empty), as Spark's `AtLeastNNonNulls`. `None` is Spark's
    /// `how = "any"`: every column of the subset must hold one. A name that matches no column
    /// is `UNRESOLVED_COLUMN`.
    DropNa {
        /// The columns looked at.
        subset: Vec<String>,
        /// The least count of values that count.
        min_non_nulls: Option<u32>,
    },
    /// `dropDuplicates(subset)`: one row per group of equal `subset` columns, the other columns
    /// from the first row of the group (Spark's `Deduplicate`, planned as an aggregate with
    /// `first`); the columns keep the input's order. A name that matches no column is
    /// `UNRESOLVED_COLUMN`.
    Deduplicate {
        /// The key columns.
        subset: Vec<String>,
    },
    /// `na.fill`: a NULL (and a NaN, in a float or double column) becomes the value, in the
    /// columns whose type the value's matches (Spark's `DataFrameNaFunctions.fillValue`: a
    /// number fills a numeric column, a string a string column, a boolean a boolean column; the
    /// value is cast to the column's type). With no `cols` the single value goes to every
    /// column; with one value it goes to the named `cols`; otherwise `values[i]` goes to
    /// `cols[i]`.
    FillNa {
        /// The named columns.
        cols: Vec<String>,
        /// Literal expressions.
        values: Vec<Arc<Expr>>,
    },
    /// `na.replace`: in the named `cols` (every column when empty) whose type the first old value's
    /// kind reaches (a number: the numeric columns; a string; a boolean), each old value becomes its
    /// new value, cast to the column's type; other values stay (Spark's
    /// `DataFrameNaFunctions.replace`). `pairs` is `[old0, new0, old1, new1, ...]`, literals.
    Replace {
        /// The named columns.
        cols: Vec<String>,
        /// Alternating old and new literal values.
        pairs: Vec<Arc<Expr>>,
    },
}

/// The relation node kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlanNode {
    /// An unresolved read of a table, view, CTE or files.
    Read(ReadSource),
    /// Unresolved SQL text, as `spark.sql(...)` sends it.
    Sql {
        /// The statement.
        query: String,
        /// Parameter values.
        args: SqlArgs,
    },
    /// A resolved read with its output attributes and pinned version.
    Scan(Scan),
    /// One row without columns: the input of a `SELECT` without `FROM`
    /// (Spark's `OneRowRelation`).
    OneRowRelation,
    /// `SELECT exprs`.
    Project {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Output expressions.
        exprs: Vec<Arc<Expr>>,
    },
    /// DataFrame `withColumn(s)`: adds or replaces columns by name. The
    /// analyzer rewrites it to a [`PlanNode::Project`].
    WithColumns {
        /// Input.
        input: Arc<LogicalPlan>,
        /// `(name, value)` pairs, in order.
        columns: Vec<(String, Arc<Expr>)>,
    },
    /// `WHERE` / `HAVING` / `filter`.
    Filter {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The predicate.
        predicate: Arc<Expr>,
    },
    /// `GROUP BY` with aggregate output expressions.
    Aggregate {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Grouping keys.
        grouping: Grouping,
        /// Output expressions: keys and aggregates.
        aggregates: Vec<Arc<Expr>>,
        /// Under Spark profiles before 4.3, the grouping keys from this
        /// position on are the distinct arguments `RewriteDistinctAggregates`
        /// added (the analyzer's distinct rewrite): their map values group by
        /// entry order, as Spark 4.2 compares maps, instead of sorted entries.
        /// `None` everywhere else: every key compares maps as sorted entries.
        unsorted_map_keys_from: Option<usize>,
    },
    /// The partial phase of an aggregation: each call's mergeable state
    /// instead of its result. Only the optimizer produces it. Unmerged, it
    /// has one row per key per task (below a join, or below a shared rollup
    /// level), and an [`PlanNode::Aggregate`] above merges the states through
    /// [`ResolvedExpr::StateInput`](crate::ResolvedExpr). Merged, it has one
    /// row per key over the whole input, so a
    /// [`ResolvedExpr::FinalizeState`](crate::ResolvedExpr) can finish each
    /// row on its own.
    PartialAggregate {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Grouping keys: columns of the input, which keep their attributes.
        keys: Vec<Arc<Expr>>,
        /// The aggregate calls, over raw input columns.
        aggregates: Vec<Arc<Expr>>,
        /// The state columns of the calls in order
        /// ([`partial_state_columns`](crate::partial_state_columns)); the
        /// output is the keys, then these.
        states: Vec<BoundColumn>,
        /// One row per key over the whole input rather than per task: the
        /// exec planner merges the states by key (an exchange on the keys
        /// and a merge phase, unless the input is already clustered on them).
        merged: bool,
    },
    /// A join; a comma in `FROM` is an inner join without a condition.
    Join {
        /// Left input.
        left: Arc<LogicalPlan>,
        /// Right input.
        right: Arc<LogicalPlan>,
        /// Join type.
        kind: JoinKind,
        /// Join condition.
        condition: JoinCondition,
    },
    /// An as-of join (Spark 4.3's `AsOfJoin`): each left row with the one right row
    /// nearest to it by `as_of` among those `condition` keeps. `kind` is
    /// [`JoinKind::Inner`] or [`JoinKind::LeftOuter`]; the output is the left columns,
    /// then the right ones. The optimizer never reorders it.
    AsOfJoin {
        /// Left input.
        left: Arc<LogicalPlan>,
        /// Right input.
        right: Arc<LogicalPlan>,
        /// Join type.
        kind: JoinKind,
        /// The `ON` condition or `USING` columns (resolved: `On` or `None`).
        condition: JoinCondition,
        /// The match.
        as_of: Arc<AsOfMatch>,
    },
    /// `ORDER BY` (global) or `SORT BY` / `sortWithinPartitions`.
    Sort {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Sort keys, most significant first.
        order: Vec<SortOrder>,
        /// Whether the sort is total rather than per partition.
        global: bool,
    },
    /// `LIMIT n`; `n` is a foldable expression or a parameter.
    Limit {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Row count.
        limit: Arc<Expr>,
    },
    /// `OFFSET n`, skipping the first `n` rows; `n` is a foldable expression or a
    /// parameter. `LIMIT l OFFSET n` is a [`PlanNode::Limit`] over this node.
    Offset {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Number of rows to skip.
        offset: Arc<Expr>,
    },
    /// The last `n` rows of `input` in plan order (Spark's `Dataset.tail`; not
    /// a `Sort` and a `Limit`); `n` is a foldable expression or a parameter.
    /// Spark plans `Tail` only at the plan root (`ReturnAnswer`); Krishiv also
    /// runs a nested one, a deliberate superset the Connect client cannot reach.
    Tail {
        /// Input.
        input: Arc<LogicalPlan>,
        /// Number of rows to keep.
        limit: Arc<Expr>,
    },
    /// `input AS alias (columns)`, a derived table or `df.alias(...)`.
    SubqueryAlias {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The alias.
        alias: String,
        /// Output column names; empty to keep the input's.
        columns: Vec<String>,
    },
    /// `WITH name AS (plan), ... input`.
    WithCte {
        /// The main query.
        input: Arc<LogicalPlan>,
        /// The definitions, in order.
        ctes: Vec<Cte>,
    },
    /// A resolved reference to a `WITH` definition (see [`CteRef`]).
    CteRef(CteRef),
    /// A fresh instance of a resolved subtree: every attribute id inside
    /// `input` (outputs, references and aliases, subquery plans included;
    /// not a [`CteRef::source`]) reads as `id + offset`. The analyzer adds
    /// it where a subtree shared through `Arc` meets itself, as in a
    /// DataFrame self-join, so the instances need no copy and the plan
    /// stays linear in its distinct nodes. The subtree has no outer
    /// references.
    Shift {
        /// The shared subtree.
        input: Arc<LogicalPlan>,
        /// What each attribute id inside gains.
        offset: u64,
    },
    /// A hint, `/*+ name(params) */` or `df.hint(name, params)` (Spark's
    /// `UnresolvedHint`). The analyzer resolves a join strategy hint into
    /// [`PlanNode::JoinHint`]s on the relations it names and drops every
    /// hint node.
    Hint {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The hint name, as written.
        name: String,
        /// Its parameters.
        params: Vec<Arc<Expr>>,
    },
    /// A DataFrame call that works on column names the input's schema decides
    /// (`toDF`, `withColumnsRenamed`, `drop(names)`): the analyzer resolves
    /// it to a projection over the input and does not keep the node.
    ColumnNames {
        /// Input.
        input: Arc<LogicalPlan>,
        /// What to do with the names.
        op: ColumnNamesOp,
    },
    /// The boundary Spark puts between pipe operators (`PipeOperator`):
    /// a `WHERE` or `ORDER BY` after `|>` reads only what the operator
    /// before it output, never a column that operator dropped. The
    /// analyzer resolves it to its input and drops the node.
    PipeOperator {
        /// Input.
        input: Arc<LogicalPlan>,
    },
    /// `DISTRIBUTE BY exprs` (Spark's `RepartitionByExpression`; `CLUSTER
    /// BY` and `SORT BY` put a local [`PlanNode::Sort`] above it). The
    /// analyzer checks the expressions against the input (a column a
    /// projection below dropped resolves) and keeps the node with them
    /// bound: rows pass through, placed in partitions by a hash of the
    /// expressions' values, which are evaluated (and may raise) as Spark's
    /// shuffle evaluates them.
    Repartition {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The partitioning expressions.
        exprs: Vec<Arc<Expr>>,
    },
    /// `TABLESAMPLE (x PERCENT)` or `(BUCKET x OUT OF y)`: Spark's `Sample`
    /// without replacement (Bernoulli). Each row of input partition `i`
    /// takes one draw of `XORShiftRandom(seed + i)` and is kept when
    /// `lower <= x < upper`; no draw when `upper - lower <= 0`. The output
    /// is the input's attributes. Rewrites never move a filter or a
    /// projection across it, and never drop it.
    Sample {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The kept range of the draw.
        bounds: SampleBounds,
        /// The `REPEATABLE` seed; `None` draws one per physical plan.
        seed: Option<i64>,
    },
    /// `vector_search(TABLE t, 'c', q)` (Krishiv's own): the `top_k` rows of
    /// `input` whose vector `column` is nearest to `query`, best first, then
    /// the score. Rows without a score are not returned. The metric is the
    /// one of the table's AI index (cosine without one), so it is chosen by
    /// the physical planner, not here. Rewrites never move a filter or a
    /// limit across it.
    VectorSearch {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The vector column of `input`.
        column: Arc<Expr>,
        /// The vector searched for: finite and not empty.
        query: QueryVector,
        /// Rows returned at most.
        top_k: u32,
        /// Read every row instead of an index's candidates.
        exact: bool,
        /// The `score` column, after the input's columns.
        output: BoundColumn,
    },
    /// `ai_search(TABLE t, 'words', mode => 'keyword')` (Krishiv's own): the
    /// `top_k` rows of `input` whose text `column` has the best BM25 scores
    /// for `words`, best first, then the score. A row with none of the words
    /// is not returned. The scoring constants are those of the table's AI
    /// index, so the physical planner chooses them. Rewrites never move a
    /// filter or a limit across it: they would change the statistics.
    KeywordSearch {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The text column of `input`.
        column: Arc<Expr>,
        /// The different words searched for, as the tokenizer cuts them.
        words: Arc<[String]>,
        /// The statistics of `input` the scores use when no index has them, a
        /// scalar subquery: its texts, their words, then for each of `words`
        /// the texts that have it.
        stats: Arc<Expr>,
        /// Rows returned at most.
        top_k: u32,
        /// Read every row instead of an index's candidates.
        exact: bool,
        /// The `score` column, after the input's columns.
        output: BoundColumn,
    },
    /// `Dataset.observe(name, metrics)` (Spark's `CollectMetrics`): rows
    /// pass through unchanged while the metrics (aggregate expressions, as
    /// a global aggregate with no grouping) are folded over the rows that
    /// flow through; the result is reported under `name`, not as rows.
    CollectMetrics {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The observation name.
        name: String,
        /// The metric expressions (aliased once resolved).
        metrics: Vec<Arc<Expr>>,
    },
    /// A join strategy hint on a relation (Spark's `ResolvedHint`): a join
    /// this relation is a side of prefers `strategy`. Rows pass through.
    JoinHint {
        /// The hinted relation.
        input: Arc<LogicalPlan>,
        /// The strategy.
        strategy: JoinStrategy,
    },
    /// A policy fence (design `P3-E14-security-barrier.md`): the rows of `input`, unchanged, with
    /// its attribute ids. The optimizer moves no expression that is not leakproof into `input`,
    /// nothing out of it, and reads `input`'s rows only through this node; the physical planner
    /// plans `input` with no node of its own.
    SecurityBarrier {
        /// The guarded subtree: the policy's mask projection over its filter over the scan.
        input: Arc<LogicalPlan>,
        /// The policy applied.
        policy: crate::PolicyRef,
    },
    /// `UNION ALL`, `df.union`, `df.unionByName`: the rows of every input.
    /// Columns match by position, or by name with `by_name` (then a column
    /// some input lacks reads NULL there if `allow_missing_columns`).
    /// Resolved, the inputs match by position with equal types and the
    /// output is the first input's attributes, nullable where any input's
    /// column is (Spark's `Union`).
    Union {
        /// The inputs, two or more.
        inputs: Vec<Arc<LogicalPlan>>,
        /// Match columns by name.
        by_name: bool,
        /// With `by_name`: a missing column reads NULL.
        allow_missing_columns: bool,
    },
    /// `SELECT DISTINCT`, `UNION` (distinct), `df.distinct()`: the input's
    /// distinct rows. The analyzer rewrites it to an aggregate grouping
    /// every column.
    Distinct {
        /// Input.
        input: Arc<LogicalPlan>,
    },
    /// `INTERSECT`, `EXCEPT` / `MINUS` (`DISTINCT` or `ALL`),
    /// `df.intersect`, `df.intersectAll`, `df.subtract`, `df.exceptAll`
    /// (Spark's `Intersect` / `Except`): columns match by position and
    /// rows compare as Spark's null-safe equality (`NULL` equals `NULL`).
    /// The analyzer rewrites it as Spark's optimizer does: the `DISTINCT`
    /// forms to a semi or anti join on every column under a distinct, the
    /// `ALL` forms to per-row counts of each side and
    /// [`PlanNode::ReplicateRows`].
    SetOp {
        /// The rows kept or removed.
        left: Arc<LogicalPlan>,
        /// The rows compared with.
        right: Arc<LogicalPlan>,
        /// Intersect or except.
        op: SetOperation,
        /// Keep duplicates (`ALL`): a row `m` times on the left and `n`
        /// times on the right appears `min(m, n)` times (intersect) or
        /// `max(m - n, 0)` times (except).
        all: bool,
    },
    /// DataFrame `zip` (Spark 4.3's `Zip`): the columns of `left` followed by those of `right`, row
    /// by row. Both sides derive from one base through projection chains; the analyzer merges them
    /// into one [`PlanNode::Project`] chain over that base (`ZIP_PLANS_NOT_MERGEABLE` when they
    /// do not). Unresolved plans only.
    Zip {
        /// The columns that come first.
        left: Arc<LogicalPlan>,
        /// The columns that follow.
        right: Arc<LogicalPlan>,
    },
    /// Window functions over `input` (Spark's `Window`): every input row,
    /// with one column per window expression after the input's. Resolved
    /// plans only; the analyzer makes one node per distinct partitioning
    /// and ordering (Spark's `ExtractWindowExpressions`).
    Window {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The window expressions, each a [`crate::ResolvedExpr::Alias`] of
        /// an [`crate::ExprNode::Window`] whose partitioning and ordering
        /// are this node's.
        exprs: Vec<Arc<Expr>>,
        /// The partitioning expressions.
        partition_by: Vec<Arc<Expr>>,
        /// The ordering within a partition.
        order_by: Vec<SortOrder>,
    },
    /// Each input row `count` times; a row whose count is NULL or below 1
    /// is dropped (Spark's `Generate(ReplicateRows)` in its rewrite of
    /// `INTERSECT ALL` and `EXCEPT ALL`). Resolved plans only: the output
    /// is the input's attributes.
    ReplicateRows {
        /// Input.
        input: Arc<LogicalPlan>,
        /// A `BIGINT` expression over the input: the copies of each row.
        count: Arc<Expr>,
    },
    /// Each input row once per projection (Spark's `Expand`, the first step
    /// of `ROLLUP`, `CUBE` and `GROUPING SETS`): row `i` of the output for
    /// an input row is the row evaluated by `projections[i]`. Resolved
    /// plans only: the analyzer builds it, with one expression per output
    /// column in every projection.
    Expand {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The projections, in output order; at least one.
        projections: Vec<Vec<Arc<Expr>>>,
        /// The output attributes, aligned with each projection.
        output: Vec<BoundColumn>,
    },
    /// `PIVOT (aggregates FOR columns IN (values))`, unresolved (Spark's
    /// `Pivot`): the analyzer rewrites it to an [`PlanNode::Aggregate`]
    /// grouping every input column the pivot columns and the aggregates do
    /// not reference, with one aggregate per (value, aggregate) pair of the
    /// form `agg(if(pivot_col <=> value, expr, NULL))` (Spark's
    /// `PivotTransformer`, always its non-`PivotFirst` path, chosen to match
    /// its results).
    Pivot {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The pivot columns: one unresolved column reference, or several
        /// (standing for a struct, as Spark's `CreateStruct` does).
        pivot_columns: Vec<Arc<Expr>>,
        /// The pivot values: one expression per pivot column, with an
        /// optional alias (as Spark's parser builds them, `Alias`d when
        /// aliased; several columns stand for a struct value).
        values: Vec<PivotValue>,
        /// The aggregate expressions, each with an optional alias
        /// ([`crate::ExprNode::Alias`]).
        aggregates: Vec<Arc<Expr>>,
    },
    /// `UNPIVOT ... (values FOR name IN (columns))`, unresolved (Spark's
    /// `Unpivot`): the analyzer rewrites it to an [`PlanNode::Expand`]
    /// (one projection per column set) and, without `INCLUDE NULLS`, a
    /// [`PlanNode::Filter`] dropping rows whose values are all null (as
    /// Spark's `UnpivotTransformer` and parser do).
    Unpivot {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The value column names.
        value_columns: Vec<String>,
        /// The name column.
        name_column: String,
        /// The unpivoted column sets, with optional aliases.
        column_sets: Vec<UnpivotColumnSet>,
        /// `INCLUDE NULLS`.
        include_nulls: bool,
    },
    /// An unresolved inline table (`VALUES ...`, Spark's
    /// `UnresolvedInlineTable`): each row's expressions over no input.
    /// Unresolved plans only: the analyzer resolves the expressions and
    /// rewrites the node into a [`PlanNode::Project`] over
    /// [`PlanNode::OneRowRelation`] for a single row, or into a
    /// [`PlanNode::Expand`] over [`PlanNode::OneRowRelation`] with one
    /// projection per row otherwise (row order is the projections'
    /// order, so a downstream `LIMIT` without a sort keeps the first
    /// rows; Spark's `ResolveInlineTables`).
    InlineTable {
        /// One expression per column per row; row aliases (`VALUES (1 AS
        /// a)`) are stripped at lowering, the schema comes from `columns`.
        rows: Vec<Vec<Arc<Expr>>>,
        /// Output column names (`col1`, ... unless the table alias renames
        /// them).
        columns: Vec<String>,
    },
    /// An unresolved table-valued function call (`FROM f(args)`), as
    /// lowering shapes it: the name as written (a qualified name `ns.f` has
    /// its parts joined by [`TABLE_FUNCTION_NAME_SEP`]) and the argument
    /// expressions. Unresolved plans only: the analyzer resolves it
    /// through the [`crate::analyzer::TableFunctionRegistry`] into a
    /// [`PlanNode::Range`] (or an inline relation for `sql_keywords`),
    /// and rejects anything else. No per-function logic lives in
    /// lowering. The table alias (if any) wraps this node as a
    /// [`PlanNode::SubqueryAlias`], as for every other table factor.
    TableFunction {
        /// The function name, as written; the parts of a qualified name are
        /// joined by [`TABLE_FUNCTION_NAME_SEP`].
        name: String,
        /// The argument expressions.
        args: Vec<Arc<Expr>>,
    },
    /// A generator over `input` (Spark's `Generate`): every input row, with
    /// the generator's columns after the input's, once per element of
    /// `arg` (an array, or a map for `explode` and `posexplode`). Resolved,
    /// `arg` is a column of `input` that is not part of the output (see
    /// [`generator_arg`]); the analyzer computes the argument in a projection
    /// below when it is an expression. With
    /// `outer`, a row whose argument is NULL or empty is kept once, with
    /// NULL generated columns; without, it is dropped. Resolved plans only.
    Generate {
        /// Input.
        input: Arc<LogicalPlan>,
        /// What is generated.
        kind: GeneratorKind,
        /// Keep a row whose argument produces no element (`explode_outer`).
        outer: bool,
        /// The argument, evaluated over the input.
        arg: Arc<Expr>,
        /// The generated columns, in order, with analyzer-assigned ids.
        /// Empty in the unresolved form that lowering builds (see
        /// [`Self::names`](PlanNode::Generate)); the analyzer fills it.
        output: Vec<BoundColumn>,
        /// Unresolved form only: the column names written after `AS`
        /// (`LATERAL VIEW explode(a) t AS x`), empty for the generator's
        /// default names (`col`, `pos`, `key`, `value`, the struct's field
        /// names).
        names: Vec<String>,
        /// Unresolved form only: the alias that qualifies the generated
        /// columns (`t` in `LATERAL VIEW explode(a) t AS x`).
        qualifier: Option<String>,
    },
    /// `range(start, end, step, numSlices)` (Spark's `Range`): the
    /// `id BIGINT NOT NULL` values `start, start + step, ...` below
    /// `end` (above for a negative step). Resolved plans only. `start`
    /// defaults to 0, `step` to 1; `num_slices` is the partition count
    /// when written, else the task's default parallelism decides at
    /// execution. The plan never stores a count it did not get from
    /// `numSlices`.
    Range {
        /// First value (inclusive).
        start: i64,
        /// End (exclusive).
        end: i64,
        /// Step (never zero).
        step: i64,
        /// The partition count, when `numSlices` was written.
        num_slices: Option<u32>,
        /// The output attribute (`id BIGINT NOT NULL`), with the
        /// analyzer-assigned id.
        output: BoundColumn,
    },
    /// A recursive common table expression (Spark's `UnionLoop`): `anchor`
    /// runs once; `recursive` then runs again and again, reading in its
    /// [`PlanNode::UnionLoopRef`] (the same `id`) the rows the previous round
    /// produced, until a round is empty. The node's rows are the anchor's
    /// and every round's, in order. `recursive` is wrapped in a
    /// [`PlanNode::WithCte`] that defines the CTE's name as the reference
    /// while unresolved. The session executes the loop before physical
    /// planning and replaces the node by a scan of its result.
    UnionLoop {
        /// Ties the node to its [`PlanNode::UnionLoopRef`]s.
        id: u32,
        /// The non-recursive term.
        anchor: Arc<LogicalPlan>,
        /// The recursive term.
        recursive: Arc<LogicalPlan>,
        /// `MAX RECURSION LEVEL n`; else the session's
        /// `spark.sql.cteRecursionLevelLimit` applies.
        max_level: Option<u32>,
        /// The rows the readers of the loop need at most (every read sits
        /// under a `LIMIT`, set by the session before physical planning):
        /// the loop stops once it produced this many.
        limit: Option<u64>,
        /// The output columns (empty until resolved), named by the anchor.
        output: Vec<BoundColumn>,
    },
    /// The recursive term's read of the previous round of its
    /// [`PlanNode::UnionLoop`].
    UnionLoopRef {
        /// The loop's id.
        id: u32,
        /// The columns (empty until resolved).
        output: Vec<BoundColumn>,
    },
    /// `mapInPandas` / `mapInArrow` (Spark's `MapInPandas`, `MapInArrow`;
    /// design P3-T085 §3.1): each partition of `input`, every column, goes to
    /// the Python UDF as an iterator of batches; its rows are whatever the
    /// function yields, typed as `output` declares. A front end may build it
    /// over an unresolved input; the analyzer resolves it (its `output` ids
    /// are kept once per analysis, then made fresh).
    MapPartitions {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The UDF (a map kind: 205, 207).
        udf: PythonUdfRef,
        /// The declared result columns, with analyzer-assigned ids.
        output: Vec<BoundColumn>,
        /// Barrier execution mode (`isBarrier`): representable, refused by
        /// the physical planner.
        barrier: bool,
    },
    /// `groupBy(keys).applyInPandas` / `applyInArrow` (Spark's
    /// `FlatMapGroupsInPandas`, `FlatMapGroupsInArrow`): the rows of `input`
    /// clustered by `keys` (one group without keys) and sorted by them; the
    /// UDF sees each group's rows, every column, and yields any rows, typed as
    /// `output` declares. A front end may build it over an unresolved input
    /// with unresolved keys; the analyzer binds them over `input`.
    GroupMap {
        /// Input.
        input: Arc<LogicalPlan>,
        /// The grouping expressions over `input`.
        keys: Vec<Arc<Expr>>,
        /// The UDF (a grouped-map kind: 201, 209, 215, 216).
        udf: PythonUdfRef,
        /// The declared result columns.
        output: Vec<BoundColumn>,
    },
    /// `groupBy(..).cogroup(groupBy(..)).applyInPandas` / `applyInArrow`
    /// (Spark's `FlatMapCoGroupsInPandas`, `FlatMapCoGroupsInArrow`): the
    /// UDF sees, per key, the left rows then the right rows of that key (an
    /// empty side for a key on one side only). A front end may build it over
    /// unresolved inputs and keys, as [`PlanNode::GroupMap`].
    CoGroupMap {
        /// The left relation.
        left: Arc<LogicalPlan>,
        /// The right relation.
        right: Arc<LogicalPlan>,
        /// The grouping expressions over `left`.
        left_keys: Vec<Arc<Expr>>,
        /// The grouping expressions over `right`, as many as `left_keys`.
        right_keys: Vec<Arc<Expr>>,
        /// The UDF (a cogrouped-map kind: 206, 210).
        udf: PythonUdfRef,
        /// The declared result columns.
        output: Vec<BoundColumn>,
    },
    /// A Python table function in `FROM` (Spark's resolved `PythonUDTF`
    /// call): `args` over no input, and at most one `TABLE` argument with
    /// its partitioning. Resolved plans only.
    PythonTableFunction {
        /// The scalar arguments.
        args: Vec<Arc<Expr>>,
        /// The `TABLE(...)` argument, if any.
        table_arg: Option<TableArg>,
        /// The UDF (a table kind: 300, 301, 302).
        udf: PythonUdfRef,
        /// The declared (or analyzed) result columns.
        output: Vec<BoundColumn>,
        /// A `LATERAL` call's left side (Spark's `Generate(PythonUDTF)`
        /// over it): `args` read its columns, and the node's rows are each
        /// input row's columns then the rows the call gave for it (the last
        /// input row's for `terminate`'s rows). `None` in `FROM`.
        lateral: Option<Arc<LogicalPlan>>,
        /// `analyze`'s pickled `AnalyzeResult`, for a UDTF analyzed per call
        /// (passed to its `__init__`); kept in the plan so that a cached
        /// plan never runs `analyze` again.
        analyzed: Option<Arc<[u8]>>,
    },
    /// A read of a metric view (Spark's `MetricViewPlaceholder`, design note
    /// `P3-metric-views.md` §4): its one child is the source with the view's
    /// filter applied; its output is the stored schema, the dimensions then the
    /// measures. An aggregate over it rewrites it (`analyzer/metric_view.rs`);
    /// a resolved plan may still hold it, and planning refuses it.
    MetricViewRead {
        /// The source, with the view's filter.
        input: Arc<LogicalPlan>,
        /// The view's name (catalog, namespace, name).
        name: Vec<String>,
        /// The dimensions, in order.
        dimensions: Vec<MetricColumn>,
        /// The measures, in order.
        measures: Vec<MetricColumn>,
        /// The output attributes; empty until resolved.
        output: Vec<BoundColumn>,
        /// `spark.sql.ansi.enabled` when the view was created: the arithmetic operators its
        /// dimensions and measures write evaluate in it whatever the reader's mode is (Spark's parser
        /// builds them with the mode it parses the view's expressions under). `None` follows the
        /// reader's. Casts carry their mode in [`CastMode`](crate::CastMode) already.
        ansi: Option<bool>,
    },
}

/// A dimension or measure of a [`PlanNode::MetricViewRead`]: its name, its
/// parsed (unresolved) expression and the stored type of its column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricColumn {
    /// The column name.
    pub name: String,
    /// The expression as parsed from the view's YAML; never resolved in place.
    pub expr: Arc<Expr>,
    /// The stored column type.
    pub data_type: krishiv_types::DataType,
    /// The stored nullability.
    pub nullable: bool,
}

/// The `TABLE(t)` argument of a [`PlanNode::PythonTableFunction`] (Spark's
/// `FunctionTableSubqueryArgumentExpression`): the relation and how its rows
/// reach the function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableArg {
    /// The relation.
    pub input: Arc<LogicalPlan>,
    /// `PARTITION BY` expressions over `input` (a hash exchange on them).
    pub partition_by: Vec<Arc<Expr>>,
    /// `ORDER BY` within a partition (a local sort after the partitioning).
    pub order_by: Vec<SortOrder>,
    /// `WITH SINGLE PARTITION`: every row in one partition.
    pub single_partition: bool,
    /// What the function receives of each row (`analyze`'s `select`, each
    /// expression over `input` named as the function sees it); empty for
    /// every column of `input`.
    pub select: Vec<Arc<Expr>>,
    /// Its position among the call's arguments (the node's `args` hold
    /// the others, in order).
    pub position: usize,
    /// Its name, when it is a named argument (`row => TABLE(t)`).
    pub name: Option<String>,
}

/// One value of a [`PlanNode::Pivot`]: one expression per pivot column,
/// with an optional alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PivotValue {
    /// One foldable expression per pivot column.
    pub exprs: Vec<Arc<Expr>>,
    /// The value alias.
    pub alias: Option<String>,
}

/// One column set of a [`PlanNode::Unpivot`]: `(cols) [AS alias]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnpivotColumnSet {
    /// The set's columns: unresolved column references.
    pub columns: Vec<Arc<Expr>>,
    /// The set alias: the name column's value for this set.
    pub alias: Option<String>,
}

/// The operation of a [`PlanNode::SetOp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOperation {
    /// `INTERSECT`: the left rows the right input has too.
    Intersect,
    /// `EXCEPT` / `MINUS`: the left rows the right input lacks.
    Except,
}

impl SetOperation {
    /// The SQL keyword, as Spark's errors name the operator.
    #[must_use]
    pub fn sql(self, all: bool) -> &'static str {
        match (self, all) {
            (Self::Intersect, false) => "INTERSECT",
            (Self::Intersect, true) => "INTERSECT ALL",
            (Self::Except, false) => "EXCEPT",
            (Self::Except, true) => "EXCEPT ALL",
        }
    }
}

/// A join strategy hint (`BROADCAST`, `MERGE`, `SHUFFLE_HASH`,
/// `SHUFFLE_REPLICATE_NL`), in Spark's precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum JoinStrategy {
    /// `BROADCAST`, `BROADCASTJOIN`, `MAPJOIN`: build a hash table (or a
    /// nested-loop build) from this side.
    Broadcast,
    /// `MERGE`, `SHUFFLE_MERGE`, `MERGEJOIN`: a sort-merge join.
    ShuffleMerge,
    /// `SHUFFLE_HASH`: a hash join building this side.
    ShuffleHash,
    /// `SHUFFLE_REPLICATE_NL`: a nested-loop join over every pair of rows
    /// (inner joins only).
    ShuffleReplicateNl,
}

impl JoinStrategy {
    /// The strategy a hint name stands for (case-insensitive).
    #[must_use]
    pub fn from_hint(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "BROADCAST" | "BROADCASTJOIN" | "MAPJOIN" => Some(Self::Broadcast),
            "MERGE" | "SHUFFLE_MERGE" | "MERGEJOIN" => Some(Self::ShuffleMerge),
            "SHUFFLE_HASH" => Some(Self::ShuffleHash),
            "SHUFFLE_REPLICATE_NL" => Some(Self::ShuffleReplicateNl),
            _ => None,
        }
    }

    /// Spark's display name (`HintInfo` prints `(strategy=<name>)`).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Broadcast => "broadcast",
            Self::ShuffleMerge => "merge",
            Self::ShuffleHash => "shuffle_hash",
            Self::ShuffleReplicateNl => "shuffle_replicate_nl",
        }
    }
}

/// A resolved reference to a `WITH` definition: the definition is planned
/// once, and each reference reads its rows under attributes of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CteRef {
    /// The definition's name.
    pub name: String,
    /// The definition's output attributes, which identify it.
    pub source: Vec<crate::AttrId>,
    /// This reference's attributes, one per source attribute.
    pub output: Vec<BoundColumn>,
}

/// Parameters of a [`PlanNode::Sql`] statement.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum SqlArgs {
    /// No parameters.
    #[default]
    None,
    /// `?` markers, in order.
    Positional(Vec<Arc<Expr>>),
    /// `:name` markers.
    Named(BTreeMap<String, Arc<Expr>>),
}

/// Grouping of an [`PlanNode::Aggregate`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Grouping {
    /// `GROUP BY exprs`; empty for a global aggregate.
    GroupBy(Vec<Arc<Expr>>),
    /// `GROUP BY ROLLUP(exprs)`.
    Rollup(Vec<Arc<Expr>>),
    /// `GROUP BY CUBE(exprs)`.
    Cube(Vec<Arc<Expr>>),
    /// `GROUP BY exprs GROUPING SETS (sets)`.
    GroupingSets {
        /// All grouping expressions.
        exprs: Vec<Arc<Expr>>,
        /// The sets.
        sets: Vec<Vec<Arc<Expr>>>,
    },
}

/// Join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JoinKind {
    /// `INNER`.
    Inner,
    /// `LEFT OUTER`.
    LeftOuter,
    /// `RIGHT OUTER`.
    RightOuter,
    /// `FULL OUTER`.
    FullOuter,
    /// `LEFT SEMI`.
    LeftSemi,
    /// `LEFT ANTI`.
    LeftAnti,
    /// `CROSS`.
    Cross,
    /// Every left row plus a non-nullable boolean column (the attribute)
    /// that says whether the condition matched any right row. Spark's
    /// `ExistenceJoin(exists)`: how an `EXISTS` or `IN` subquery that is
    /// not a whole filter conjunct is evaluated.
    Existence(AttrId),
    /// `LEFT OUTER` that fails with `SCALAR_SUBQUERY_TOO_MANY_ROWS` when a
    /// left row matches more than one right row: how a correlated scalar
    /// subquery without an aggregate is evaluated (Spark's single join).
    Single,
    /// `[CROSS] JOIN LATERAL (q)`, an inner join whose right side reads the
    /// left side's columns. Unresolved plans only: Resolve reads the right
    /// side with the left side in scope and the subquery rewrite plans an
    /// ordinary [`JoinKind::Inner`] join.
    LateralInner,
    /// `LEFT JOIN LATERAL (q)`; unresolved plans only, like
    /// [`JoinKind::LateralInner`].
    LateralLeft,
}

impl JoinKind {
    /// The `exists` column an [`JoinKind::Existence`] join appends.
    #[must_use]
    pub fn existence_column(id: AttrId) -> BoundColumn {
        BoundColumn {
            id,
            name: "exists".to_owned(),
            data_type: krishiv_types::DataType::Boolean,
            nullable: false,
        }
    }
}

/// Join condition.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinCondition {
    /// No condition.
    None,
    /// `ON expr`.
    On(Arc<Expr>),
    /// `USING (columns)`.
    Using(Vec<String>),
    /// `NATURAL [INNER|LEFT|RIGHT|FULL] JOIN`: the analyzer replaces it by
    /// the `USING` join over the common column names (a cross join when
    /// there are none), so resolved plans never hold it.
    Natural,
}

/// One `WITH` definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cte {
    /// The name.
    pub name: String,
    /// The definition.
    pub plan: Arc<LogicalPlan>,
}

impl LogicalPlan {
    /// A relation of unknown origin.
    #[must_use]
    pub const fn new(node: PlanNode) -> Self {
        Self {
            node,
            origin: Origin::UNKNOWN,
        }
    }

    /// The same relation with `origin`.
    #[must_use]
    pub fn with_origin(mut self, origin: Origin) -> Self {
        self.origin = origin;
        self
    }

    /// An unresolved read of a table by its name parts, without options.
    #[must_use]
    pub fn table<S: Into<String>>(name: impl IntoIterator<Item = S>) -> Self {
        Self::new(PlanNode::Read(ReadSource::Table {
            time_travel: None,
            name: name.into_iter().map(Into::into).collect(),
            options: BTreeMap::new(),
        }))
    }

    /// `SELECT exprs FROM self`.
    #[must_use]
    pub fn project(self, exprs: Vec<Expr>) -> Self {
        Self::new(PlanNode::Project {
            input: Arc::new(self),
            exprs: arcs(exprs),
        })
    }

    /// `self WHERE predicate`.
    #[must_use]
    pub fn filter(self, predicate: impl Into<Arc<Expr>>) -> Self {
        Self::new(PlanNode::Filter {
            input: Arc::new(self),
            predicate: predicate.into(),
        })
    }

    /// `SELECT aggregates FROM self GROUP BY group_by`.
    #[must_use]
    pub fn aggregate(self, group_by: Vec<Expr>, aggregates: Vec<Expr>) -> Self {
        Self::new(PlanNode::Aggregate {
            input: Arc::new(self),
            grouping: Grouping::GroupBy(arcs(group_by)),
            aggregates: arcs(aggregates),
            unsorted_map_keys_from: None,
        })
    }

    /// `self kind JOIN right condition`.
    #[must_use]
    pub fn join(self, right: Self, kind: JoinKind, condition: JoinCondition) -> Self {
        Self::new(PlanNode::Join {
            left: Arc::new(self),
            right: Arc::new(right),
            kind,
            condition,
        })
    }

    /// `self kind ASOF JOIN right` matching by `as_of` among the rows `condition` keeps.
    #[must_use]
    pub fn as_of_join(
        self,
        right: Self,
        kind: JoinKind,
        condition: JoinCondition,
        as_of: AsOfMatch,
    ) -> Self {
        Self::new(PlanNode::AsOfJoin {
            left: Arc::new(self),
            right: Arc::new(right),
            kind,
            condition,
            as_of: Arc::new(as_of),
        })
    }

    /// `self ORDER BY order` (a global sort).
    #[must_use]
    pub fn sort(self, order: Vec<SortOrder>) -> Self {
        Self::new(PlanNode::Sort {
            input: Arc::new(self),
            order,
            global: true,
        })
    }

    /// `self LIMIT limit`.
    #[must_use]
    pub fn limit(self, limit: impl Into<Arc<Expr>>) -> Self {
        Self::new(PlanNode::Limit {
            input: Arc::new(self),
            limit: limit.into(),
        })
    }

    /// `self OFFSET offset`.
    #[must_use]
    pub fn offset(self, offset: impl Into<Arc<Expr>>) -> Self {
        Self::new(PlanNode::Offset {
            input: Arc::new(self),
            offset: offset.into(),
        })
    }

    /// The last `limit` rows of `self` in plan order (`Dataset.tail`).
    #[must_use]
    pub fn tail(self, limit: impl Into<Arc<Expr>>) -> Self {
        Self::new(PlanNode::Tail {
            input: Arc::new(self),
            limit: limit.into(),
        })
    }

    /// `(self) AS alias`.
    #[must_use]
    pub fn alias(self, alias: impl Into<String>) -> Self {
        Self::new(PlanNode::SubqueryAlias {
            input: Arc::new(self),
            alias: alias.into(),
            columns: Vec::new(),
        })
    }

    /// `input` behind a policy barrier (design `P3-E14-security-barrier.md`).
    #[must_use]
    pub fn security_barrier(self, policy: crate::PolicyRef) -> Self {
        Self::new(PlanNode::SecurityBarrier {
            input: Arc::new(self),
            policy,
        })
    }

    /// Calls `f` on each child relation, in order: CTE definitions before
    /// the main query. Plans inside subquery expressions are not children.
    pub fn for_each_child<'a>(&'a self, f: &mut impl FnMut(&'a Arc<Self>)) {
        match &self.node {
            PlanNode::Read(_)
            | PlanNode::Sql { .. }
            | PlanNode::Scan(_)
            | PlanNode::CteRef(_)
            | PlanNode::InlineTable { .. }
            | PlanNode::TableFunction { .. }
            | PlanNode::Range { .. }
            | PlanNode::UnionLoopRef { .. }
            | PlanNode::OneRowRelation => {}
            PlanNode::UnionLoop {
                anchor, recursive, ..
            } => {
                f(anchor);
                f(recursive);
            }
            PlanNode::Project { input, .. }
            | PlanNode::WithColumns { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Aggregate { input, .. }
            | PlanNode::PartialAggregate { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::SubqueryAlias { input, .. }
            | PlanNode::Shift { input, .. }
            | PlanNode::Hint { input, .. }
            | PlanNode::ColumnNames { input, .. }
            | PlanNode::PipeOperator { input }
            | PlanNode::Repartition { input, .. }
            | PlanNode::CollectMetrics { input, .. }
            | PlanNode::SecurityBarrier { input, .. }
            | PlanNode::MetricViewRead { input, .. }
            | PlanNode::JoinHint { input, .. }
            | PlanNode::Distinct { input }
            | PlanNode::Expand { input, .. }
            | PlanNode::Generate { input, .. }
            | PlanNode::Pivot { input, .. }
            | PlanNode::Unpivot { input, .. }
            | PlanNode::Window { input, .. }
            | PlanNode::Sample { input, .. }
            | PlanNode::VectorSearch { input, .. }
            | PlanNode::KeywordSearch { input, .. }
            | PlanNode::ReplicateRows { input, .. }
            | PlanNode::MapPartitions { input, .. }
            | PlanNode::GroupMap { input, .. } => f(input),
            PlanNode::Join { left, right, .. }
            | PlanNode::AsOfJoin { left, right, .. }
            | PlanNode::SetOp { left, right, .. }
            | PlanNode::Zip { left, right }
            | PlanNode::CoGroupMap { left, right, .. } => {
                f(left);
                f(right);
            }
            PlanNode::PythonTableFunction {
                table_arg, lateral, ..
            } => {
                if let Some(l) = lateral {
                    f(l);
                }
                if let Some(t) = table_arg {
                    f(&t.input);
                }
            }
            PlanNode::Union { inputs, .. } => inputs.iter().for_each(f),
            PlanNode::WithCte { input, ctes } => {
                ctes.iter().for_each(|c| f(&c.plan));
                f(input);
            }
        }
    }

    fn for_each_child_mut(&mut self, f: &mut dyn FnMut(&mut Arc<Self>)) {
        match &mut self.node {
            PlanNode::Read(_)
            | PlanNode::Sql { .. }
            | PlanNode::Scan(_)
            | PlanNode::CteRef(_)
            | PlanNode::InlineTable { .. }
            | PlanNode::TableFunction { .. }
            | PlanNode::Range { .. }
            | PlanNode::UnionLoopRef { .. }
            | PlanNode::OneRowRelation => {}
            PlanNode::UnionLoop {
                anchor, recursive, ..
            } => {
                f(anchor);
                f(recursive);
            }
            PlanNode::Project { input, .. }
            | PlanNode::WithColumns { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Aggregate { input, .. }
            | PlanNode::PartialAggregate { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::SubqueryAlias { input, .. }
            | PlanNode::Shift { input, .. }
            | PlanNode::Hint { input, .. }
            | PlanNode::ColumnNames { input, .. }
            | PlanNode::PipeOperator { input }
            | PlanNode::Repartition { input, .. }
            | PlanNode::CollectMetrics { input, .. }
            | PlanNode::SecurityBarrier { input, .. }
            | PlanNode::MetricViewRead { input, .. }
            | PlanNode::JoinHint { input, .. }
            | PlanNode::Distinct { input }
            | PlanNode::Expand { input, .. }
            | PlanNode::Generate { input, .. }
            | PlanNode::Pivot { input, .. }
            | PlanNode::Unpivot { input, .. }
            | PlanNode::Window { input, .. }
            | PlanNode::Sample { input, .. }
            | PlanNode::VectorSearch { input, .. }
            | PlanNode::KeywordSearch { input, .. }
            | PlanNode::ReplicateRows { input, .. }
            | PlanNode::MapPartitions { input, .. }
            | PlanNode::GroupMap { input, .. } => f(input),
            PlanNode::Join { left, right, .. }
            | PlanNode::AsOfJoin { left, right, .. }
            | PlanNode::SetOp { left, right, .. }
            | PlanNode::Zip { left, right }
            | PlanNode::CoGroupMap { left, right, .. } => {
                f(left);
                f(right);
            }
            PlanNode::PythonTableFunction {
                table_arg, lateral, ..
            } => {
                if let Some(l) = lateral {
                    f(l);
                }
                if let Some(t) = table_arg {
                    f(&mut t.input);
                }
            }
            PlanNode::Union { inputs, .. } => inputs.iter_mut().for_each(f),
            PlanNode::WithCte { input, ctes } => {
                ctes.iter_mut().for_each(|c| f(&mut c.plan));
                f(input);
            }
        }
    }

    /// Calls `f` on each expression this node holds (not its children's),
    /// in order.
    pub fn for_each_expr<'a>(&'a self, f: &mut impl FnMut(&'a Arc<Expr>)) {
        match &self.node {
            PlanNode::Read(_)
            | PlanNode::Scan(_)
            | PlanNode::SubqueryAlias { .. }
            | PlanNode::WithCte { .. }
            | PlanNode::CteRef(_)
            | PlanNode::OneRowRelation
            | PlanNode::Range { .. }
            | PlanNode::UnionLoop { .. }
            | PlanNode::UnionLoopRef { .. }
            | PlanNode::Shift { .. }
            | PlanNode::PipeOperator { .. }
            | PlanNode::SecurityBarrier { .. }
            | PlanNode::JoinHint { .. }
            | PlanNode::Union { .. }
            | PlanNode::SetOp { .. }
            | PlanNode::Zip { .. }
            | PlanNode::Sample { .. }
            | PlanNode::MapPartitions { .. }
            | PlanNode::Distinct { .. }
            // Its dimensions and measures are never resolved in place.
            | PlanNode::MetricViewRead { .. } => {}
            PlanNode::Hint { params, .. }
            | PlanNode::Repartition { exprs: params, .. }
            | PlanNode::CollectMetrics {
                metrics: params, ..
            } => {
                params.iter().for_each(f);
            }
            PlanNode::ColumnNames { op, .. } => match op {
                ColumnNamesOp::FillNa { values, .. } => values.iter().for_each(f),
                ColumnNamesOp::Replace { pairs, .. } => pairs.iter().for_each(f),
                ColumnNamesOp::ToDf(_)
                | ColumnNamesOp::Rename(_)
                | ColumnNamesOp::Drop { .. }
                | ColumnNamesOp::DropNa { .. }
                | ColumnNamesOp::Deduplicate { .. } => {}
            },
            PlanNode::Sql { args, .. } => match args {
                SqlArgs::None => {}
                SqlArgs::Positional(v) => v.iter().for_each(f),
                SqlArgs::Named(m) => m.values().for_each(f),
            },
            PlanNode::Project { exprs, .. } => exprs.iter().for_each(f),
            PlanNode::VectorSearch { column, .. } => f(column),
            PlanNode::KeywordSearch { column, stats, .. } => {
                f(column);
                f(stats);
            }
            PlanNode::PartialAggregate {
                keys, aggregates, ..
            } => keys.iter().chain(aggregates).for_each(f),
            PlanNode::WithColumns { columns, .. } => columns.iter().for_each(|(_, e)| f(e)),
            PlanNode::Filter { predicate: e, .. }
            | PlanNode::Limit { limit: e, .. }
            | PlanNode::Offset { offset: e, .. }
            | PlanNode::Tail { limit: e, .. }
            | PlanNode::ReplicateRows { count: e, .. } => f(e),
            PlanNode::Aggregate {
                grouping,
                aggregates,
                ..
            } => {
                match grouping {
                    Grouping::GroupBy(v) | Grouping::Rollup(v) | Grouping::Cube(v) => {
                        v.iter().for_each(&mut *f);
                    }
                    Grouping::GroupingSets { exprs, sets } => {
                        exprs.iter().chain(sets.iter().flatten()).for_each(&mut *f);
                    }
                }
                aggregates.iter().for_each(f);
            }
            PlanNode::Join { condition, .. } => match condition {
                JoinCondition::On(e) => f(e),
                JoinCondition::None | JoinCondition::Using(_) | JoinCondition::Natural => {}
            },
            PlanNode::AsOfJoin {
                condition, as_of, ..
            } => {
                as_of.exprs().for_each(&mut *f);
                if let JoinCondition::On(e) = condition {
                    f(e);
                }
            }
            PlanNode::Sort { order, .. } => order.iter().for_each(|o| f(&o.expr)),
            PlanNode::Expand { projections, .. } => projections.iter().flatten().for_each(f),
            PlanNode::Generate { arg, .. } => f(arg),
            PlanNode::Pivot {
                pivot_columns,
                values,
                aggregates,
                ..
            } => {
                pivot_columns.iter().for_each(&mut *f);
                values.iter().flat_map(|v| v.exprs.iter()).for_each(&mut *f);
                aggregates.iter().for_each(f);
            }
            PlanNode::Unpivot { column_sets, .. } => column_sets
                .iter()
                .flat_map(|s| s.columns.iter())
                .for_each(f),
            PlanNode::InlineTable { rows, .. } => rows.iter().flatten().for_each(f),
            PlanNode::TableFunction { args, .. } => args.iter().for_each(f),
            PlanNode::GroupMap { keys, .. } => keys.iter().for_each(f),
            PlanNode::CoGroupMap {
                left_keys,
                right_keys,
                ..
            } => left_keys.iter().chain(right_keys).for_each(f),
            PlanNode::PythonTableFunction {
                args, table_arg, ..
            } => {
                args.iter().for_each(&mut *f);
                if let Some(t) = table_arg {
                    t.partition_by.iter().for_each(&mut *f);
                    t.order_by.iter().for_each(|o| f(&o.expr));
                    t.select.iter().for_each(&mut *f);
                }
            }
            PlanNode::Window {
                exprs,
                partition_by,
                order_by,
                ..
            } => {
                exprs.iter().chain(partition_by).for_each(&mut *f);
                order_by.iter().for_each(|o| f(&o.expr));
            }
        }
    }

    fn for_each_expr_mut(&mut self, f: &mut dyn FnMut(&mut Arc<Expr>)) {
        match &mut self.node {
            PlanNode::Read(_)
            | PlanNode::Scan(_)
            | PlanNode::SubqueryAlias { .. }
            | PlanNode::WithCte { .. }
            | PlanNode::CteRef(_)
            | PlanNode::OneRowRelation
            | PlanNode::Range { .. }
            | PlanNode::UnionLoop { .. }
            | PlanNode::UnionLoopRef { .. }
            | PlanNode::Shift { .. }
            | PlanNode::PipeOperator { .. }
            | PlanNode::SecurityBarrier { .. }
            | PlanNode::JoinHint { .. }
            | PlanNode::Union { .. }
            | PlanNode::SetOp { .. }
            | PlanNode::Zip { .. }
            | PlanNode::Sample { .. }
            | PlanNode::MapPartitions { .. }
            | PlanNode::Distinct { .. }
            // Its dimensions and measures are never resolved in place.
            | PlanNode::MetricViewRead { .. } => {}
            PlanNode::Hint { params, .. }
            | PlanNode::Repartition { exprs: params, .. }
            | PlanNode::CollectMetrics {
                metrics: params, ..
            } => {
                params.iter_mut().for_each(f);
            }
            PlanNode::ColumnNames { op, .. } => match op {
                ColumnNamesOp::FillNa { values, .. } => values.iter_mut().for_each(f),
                ColumnNamesOp::Replace { pairs, .. } => pairs.iter_mut().for_each(f),
                ColumnNamesOp::ToDf(_)
                | ColumnNamesOp::Rename(_)
                | ColumnNamesOp::Drop { .. }
                | ColumnNamesOp::DropNa { .. }
                | ColumnNamesOp::Deduplicate { .. } => {}
            },
            PlanNode::Sql { args, .. } => match args {
                SqlArgs::None => {}
                SqlArgs::Positional(v) => v.iter_mut().for_each(f),
                SqlArgs::Named(m) => m.values_mut().for_each(f),
            },
            PlanNode::Project { exprs, .. } => exprs.iter_mut().for_each(f),
            PlanNode::VectorSearch { column, .. } => f(column),
            PlanNode::KeywordSearch { column, stats, .. } => {
                f(column);
                f(stats);
            }
            PlanNode::WithColumns { columns, .. } => {
                columns.iter_mut().for_each(|(_, e)| f(e));
            }
            PlanNode::PartialAggregate {
                keys, aggregates, ..
            } => keys.iter_mut().chain(aggregates).for_each(f),
            PlanNode::Filter { predicate: e, .. }
            | PlanNode::Limit { limit: e, .. }
            | PlanNode::Offset { offset: e, .. }
            | PlanNode::Tail { limit: e, .. }
            | PlanNode::ReplicateRows { count: e, .. } => f(e),
            PlanNode::Aggregate {
                grouping,
                aggregates,
                ..
            } => {
                match grouping {
                    Grouping::GroupBy(v) | Grouping::Rollup(v) | Grouping::Cube(v) => {
                        v.iter_mut().for_each(&mut *f);
                    }
                    Grouping::GroupingSets { exprs, sets } => exprs
                        .iter_mut()
                        .chain(sets.iter_mut().flatten())
                        .for_each(&mut *f),
                }
                aggregates.iter_mut().for_each(f);
            }
            PlanNode::Join { condition, .. } => match condition {
                JoinCondition::On(e) => f(e),
                JoinCondition::None | JoinCondition::Using(_) | JoinCondition::Natural => {}
            },
            PlanNode::AsOfJoin {
                condition, as_of, ..
            } => {
                Arc::make_mut(as_of).exprs_mut().for_each(&mut *f);
                if let JoinCondition::On(e) = condition {
                    f(e);
                }
            }
            PlanNode::Sort { order, .. } => order.iter_mut().for_each(|o| f(&mut o.expr)),
            PlanNode::Generate { arg, .. } => f(arg),
            PlanNode::Expand { projections, .. } => {
                projections.iter_mut().flatten().for_each(f);
            }
            PlanNode::Pivot {
                pivot_columns,
                values,
                aggregates,
                ..
            } => {
                pivot_columns.iter_mut().for_each(&mut *f);
                values
                    .iter_mut()
                    .flat_map(|v| v.exprs.iter_mut())
                    .for_each(&mut *f);
                aggregates.iter_mut().for_each(f);
            }
            PlanNode::Unpivot { column_sets, .. } => column_sets
                .iter_mut()
                .flat_map(|s| s.columns.iter_mut())
                .for_each(f),
            PlanNode::InlineTable { rows, .. } => {
                rows.iter_mut().flatten().for_each(f);
            }
            PlanNode::TableFunction { args, .. } => {
                args.iter_mut().for_each(f);
            }
            PlanNode::GroupMap { keys, .. } => keys.iter_mut().for_each(f),
            PlanNode::CoGroupMap {
                left_keys,
                right_keys,
                ..
            } => left_keys.iter_mut().chain(right_keys).for_each(f),
            PlanNode::PythonTableFunction {
                args, table_arg, ..
            } => {
                args.iter_mut().for_each(&mut *f);
                if let Some(t) = table_arg {
                    t.partition_by.iter_mut().for_each(&mut *f);
                    t.order_by.iter_mut().for_each(|o| f(&mut o.expr));
                    t.select.iter_mut().for_each(&mut *f);
                }
            }
            PlanNode::Window {
                exprs,
                partition_by,
                order_by,
                ..
            } => {
                exprs.iter_mut().chain(partition_by).for_each(&mut *f);
                order_by.iter_mut().for_each(|o| f(&mut o.expr));
            }
        }
    }

    /// The output attributes of a resolved relation, as the analyzer
    /// produced them; `None` when the relation (or a relation it reads) is
    /// unresolved. Later passes use it rather than re-deriving outputs:
    /// inside a [`PlanNode::Shift`], every attribute id reads `id +
    /// offset`; a [`PlanNode::CteRef`] outputs its own attributes, one per
    /// attribute of the definition its `source` names; outer joins make the
    /// other side nullable. Attribute ids are unique within a plan but not
    /// dense: never index by them.
    #[must_use]
    pub fn resolved_output(&self) -> Option<Vec<BoundColumn>> {
        let mut p = self;
        loop {
            match &p.node {
                PlanNode::Filter { input, .. }
                | PlanNode::Sort { input, .. }
                | PlanNode::Limit { input, .. }
                | PlanNode::Offset { input, .. }
                | PlanNode::Tail { input, .. }
                | PlanNode::WithCte { input, .. }
                | PlanNode::SecurityBarrier { input, .. }
                | PlanNode::JoinHint { input, .. }
                | PlanNode::Repartition { input, .. }
                | PlanNode::Sample { input, .. }
                | PlanNode::CollectMetrics { input, .. }
                | PlanNode::ReplicateRows { input, .. } => p = input,
                PlanNode::VectorSearch { input, output, .. }
                | PlanNode::KeywordSearch { input, output, .. } => {
                    let mut out = input.resolved_output()?;
                    out.push(output.clone());
                    return Some(out);
                }
                PlanNode::Union { inputs, .. } => {
                    let mut out = inputs.first()?.resolved_output()?;
                    for i in &inputs[1..] {
                        let o = i.resolved_output()?;
                        if o.len() != out.len() {
                            return None;
                        }
                        for (c, d) in out.iter_mut().zip(o) {
                            c.nullable |= d.nullable;
                        }
                    }
                    return Some(out);
                }
                PlanNode::SubqueryAlias { input, columns, .. } => {
                    let out = input.resolved_output()?;
                    if columns.is_empty() {
                        return Some(out);
                    }
                    if columns.len() != out.len() {
                        return None;
                    }
                    let renamed = out.into_iter().zip(columns);
                    return Some(
                        renamed
                            .map(|(c, name)| BoundColumn {
                                name: name.clone(),
                                ..c
                            })
                            .collect(),
                    );
                }
                PlanNode::OneRowRelation => return Some(Vec::new()),
                PlanNode::Expand { output, .. } => return Some(output.clone()),
                PlanNode::Generate {
                    input, arg, output, ..
                } => {
                    let mut out = input.resolved_output()?;
                    // The argument column is read, not carried.
                    if let Some(id) = generator_arg(arg) {
                        out.retain(|c| c.id != id);
                    }
                    out.extend(output.iter().cloned());
                    return Some(out);
                }
                PlanNode::Range { output, .. } => return Some(vec![output.clone()]),
                PlanNode::UnionLoop { output, .. }
                | PlanNode::UnionLoopRef { output, .. }
                | PlanNode::MetricViewRead { output, .. }
                | PlanNode::MapPartitions { output, .. }
                | PlanNode::GroupMap { output, .. }
                | PlanNode::CoGroupMap { output, .. }
                | PlanNode::PythonTableFunction {
                    output,
                    lateral: None,
                    ..
                } => {
                    return Some(output.clone());
                }
                PlanNode::PythonTableFunction {
                    output,
                    lateral: Some(input),
                    ..
                } => {
                    let mut out = input.resolved_output()?;
                    out.extend(output.iter().cloned());
                    return Some(out);
                }
                PlanNode::Scan(s) => return Some(s.output.clone()),
                PlanNode::CteRef(r) => return Some(r.output.clone()),
                PlanNode::Shift { input, offset } => {
                    let out = input.resolved_output()?;
                    return out
                        .into_iter()
                        .map(|c| {
                            Some(BoundColumn {
                                id: crate::AttrId(c.id.0.checked_add(*offset)?),
                                ..c
                            })
                        })
                        .collect();
                }
                PlanNode::PartialAggregate { keys, states, .. } => {
                    return keys
                        .iter()
                        .map(|e| match &e.node {
                            crate::ExprNode::Resolved(crate::ResolvedExpr::Column(c)) => {
                                Some(c.clone())
                            }
                            _ => None,
                        })
                        .chain(states.iter().cloned().map(Some))
                        .collect();
                }
                PlanNode::Project { exprs, .. }
                | PlanNode::Aggregate {
                    aggregates: exprs, ..
                } => {
                    return exprs
                        .iter()
                        .map(|e| match &e.node {
                            crate::ExprNode::Resolved(
                                crate::ResolvedExpr::Column(c)
                                | crate::ResolvedExpr::Alias { output: c, .. },
                            ) => Some(c.clone()),
                            _ => None,
                        })
                        .collect();
                }
                PlanNode::Window { input, exprs, .. } => {
                    let mut out = input.resolved_output()?;
                    for e in exprs {
                        match &e.node {
                            crate::ExprNode::Resolved(crate::ResolvedExpr::Alias {
                                output,
                                ..
                            }) => out.push(output.clone()),
                            _ => return None,
                        }
                    }
                    return Some(out);
                }
                PlanNode::Join {
                    left, right, kind, ..
                }
                | PlanNode::AsOfJoin {
                    left, right, kind, ..
                } => {
                    let nullable = |v: Vec<BoundColumn>, yes: bool| {
                        v.into_iter()
                            .map(|c| BoundColumn {
                                nullable: c.nullable || yes,
                                ..c
                            })
                            .collect::<Vec<_>>()
                    };
                    let (l, r) = (left.resolved_output()?, right.resolved_output()?);
                    let mut out = nullable(
                        l,
                        matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter),
                    );
                    if let JoinKind::Existence(id) = kind {
                        out.push(JoinKind::existence_column(*id));
                    } else if !matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
                        let r = nullable(
                            r,
                            matches!(
                                kind,
                                JoinKind::LeftOuter | JoinKind::FullOuter | JoinKind::Single
                            ),
                        );
                        out.extend(r);
                    }
                    return Some(out);
                }
                PlanNode::Read(_)
                | PlanNode::Sql { .. }
                | PlanNode::WithColumns { .. }
                | PlanNode::Hint { .. }
                | PlanNode::ColumnNames { .. }
                | PlanNode::PipeOperator { .. }
                | PlanNode::SetOp { .. }
                | PlanNode::Zip { .. }
                | PlanNode::Pivot { .. }
                | PlanNode::Unpivot { .. }
                | PlanNode::InlineTable { .. }
                | PlanNode::TableFunction { .. }
                | PlanNode::Distinct { .. } => {
                    return None;
                }
            }
        }
    }

    /// Whether no unresolved node remains anywhere in the plan, subquery
    /// plans included. It does not recurse.
    #[must_use]
    pub fn is_resolved(&self) -> bool {
        walk::all_resolved(Node::Plan(self))
    }

    /// Replaces each child relation by `f(child)`; returns `self` itself
    /// when every child comes back unchanged (`Arc::ptr_eq`).
    ///
    /// # Errors
    /// The first error `f` returns.
    pub fn map_children<E>(
        self: Arc<Self>,
        mut f: impl FnMut(Arc<Self>) -> Result<Arc<Self>, E>,
    ) -> Result<Arc<Self>, E> {
        let mut old = Vec::new();
        self.for_each_child(&mut |c| old.push(Arc::clone(c)));
        rebuild(self, old, &mut f, Self::for_each_child_mut)
    }

    /// Replaces each expression of this node by `f(expr)`; returns `self`
    /// itself when every expression comes back unchanged.
    ///
    /// # Errors
    /// The first error `f` returns.
    pub fn map_expressions<E>(
        self: Arc<Self>,
        mut f: impl FnMut(Arc<Expr>) -> Result<Arc<Expr>, E>,
    ) -> Result<Arc<Self>, E> {
        let mut old = Vec::new();
        self.for_each_expr(&mut |e| old.push(Arc::clone(e)));
        rebuild(self, old, &mut f, Self::for_each_expr_mut)
    }

    /// Applies `f` to every relation, children first. Subquery plans are not
    /// entered. A relation shared by several parents (`Arc`) is rewritten
    /// once and its rewrite shared, so `f` runs once per distinct relation.
    /// Recurses once per level: call it only on plans within
    /// [`crate::MAX_DEPTH`].
    ///
    /// # Errors
    /// The first error `f` returns.
    pub fn transform_up<E>(
        self: Arc<Self>,
        f: &mut impl FnMut(Arc<Self>) -> Result<Arc<Self>, E>,
    ) -> Result<Arc<Self>, E> {
        self.up(f, &mut Memo::default())
    }

    fn up<E>(
        self: Arc<Self>,
        f: &mut impl FnMut(Arc<Self>) -> Result<Arc<Self>, E>,
        done: &mut Memo<Self>,
    ) -> Result<Arc<Self>, E> {
        if let Some((_, out)) = done.get(&Arc::as_ptr(&self)) {
            return Ok(Arc::clone(out));
        }
        let rebuilt = Arc::clone(&self).map_children(|c| c.up(f, done))?;
        let out = f(rebuilt)?;
        done.insert(Arc::as_ptr(&self), (self, Arc::clone(&out)));
        Ok(out)
    }

    /// Applies `f` to every relation, parents first; see
    /// [`Self::transform_up`].
    ///
    /// # Errors
    /// The first error `f` returns.
    pub fn transform_down<E>(
        self: Arc<Self>,
        f: &mut impl FnMut(Arc<Self>) -> Result<Arc<Self>, E>,
    ) -> Result<Arc<Self>, E> {
        self.down(f, &mut Memo::default())
    }

    fn down<E>(
        self: Arc<Self>,
        f: &mut impl FnMut(Arc<Self>) -> Result<Arc<Self>, E>,
        done: &mut Memo<Self>,
    ) -> Result<Arc<Self>, E> {
        if let Some((_, out)) = done.get(&Arc::as_ptr(&self)) {
            return Ok(Arc::clone(out));
        }
        let out = f(Arc::clone(&self))?.map_children(|c| c.down(f, done))?;
        done.insert(Arc::as_ptr(&self), (self, Arc::clone(&out)));
        Ok(out)
    }
}

impl PartialEq for LogicalPlan {
    fn eq(&self, other: &Self) -> bool {
        dag::eq(Node::Plan(self), Node::Plan(other), || {
            self.origin == other.origin
                && std::mem::discriminant(&self.node) == std::mem::discriminant(&other.node)
                && children_eq(self, other)
                && self.node == other.node
        })
    }
}

/// Whether the children of two nodes of one kind are equal, pair by pair.
/// Compared before the nodes' fields, so the derived `PlanNode` comparison
/// (a large frame in an unoptimised build) finds each child pair already
/// equal in the walk's memo instead of recursing: a chain of
/// [`MAX_DEPTH`](crate::MAX_DEPTH) nodes needs only this small frame per
/// level.
fn children_eq(a: &LogicalPlan, b: &LogicalPlan) -> bool {
    let mut left = Vec::new();
    a.for_each_child(&mut |c| left.push(c));
    let mut right = Vec::new();
    b.for_each_child(&mut |c| right.push(c));
    left.len() == right.len() && left.iter().zip(&right).all(|(l, r)| l == r)
}

impl Eq for LogicalPlan {}

impl fmt::Debug for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        dag::debug(Node::Plan(self), f, "LogicalPlan", |f, name| {
            f.debug_struct(name)
                .field("node", &self.node)
                .field("origin", &self.origin)
                .finish()
        })
    }
}

/// Visits a node's `Arc` slots of one kind (children or expressions).
type Slots<T> = fn(&mut LogicalPlan, &mut dyn FnMut(&mut Arc<T>));

/// Maps `old` (the current slots, in visiting order) through `f` and writes
/// the results back with `slots` when any changed.
fn rebuild<T, E>(
    plan: Arc<LogicalPlan>,
    old: Vec<Arc<T>>,
    f: &mut impl FnMut(Arc<T>) -> Result<Arc<T>, E>,
    slots: Slots<T>,
) -> Result<Arc<LogicalPlan>, E> {
    let mut new = Vec::with_capacity(old.len());
    let mut changed = false;
    for item in old {
        let next = f(Arc::clone(&item))?;
        changed |= !Arc::ptr_eq(&next, &item);
        new.push(next);
    }
    if !changed {
        return Ok(plan);
    }
    let mut plan = Arc::unwrap_or_clone(plan);
    let mut new = new.into_iter();
    slots(&mut plan, &mut |slot| {
        if let Some(next) = new.next() {
            *slot = next;
        }
    });
    Ok(Arc::new(plan))
}

fn arcs(exprs: Vec<Expr>) -> Vec<Arc<Expr>> {
    exprs.into_iter().map(Arc::new).collect()
}

impl Drop for LogicalPlan {
    fn drop(&mut self) {
        walk::teardown_plan(self);
    }
}
