// SPDX-License-Identifier: Apache-2.0
//! Krishiv's logical-plan IR (layer L3; ADR 0003, updates of 2026-10-17).
//!
//! Every front end lowers into one model: the SQL parser's AST, Spark
//! Connect protobuf (translated at the API boundary in `krishiv-connect`),
//! and the native Python and Rust DataFrame APIs. The analyzer turns an
//! unresolved plan into a resolved one in the same model. This crate never
//! depends on `prost`, `tonic` or `krishiv-connect` (`cargo xtask layering`).
//!
//! # Model
//!
//! - A [`Plan`] is a root [`LogicalPlan`] and its [`IR_VERSION`], checked to
//!   nest no deeper than [`MAX_DEPTH`].
//! - A [`LogicalPlan`] is a [`PlanNode`] plus its [`Origin`]; an [`Expr`]
//!   is an [`ExprNode`] plus its [`Origin`]. Children are `Arc`s, so
//!   rewrites (`map_children`, `transform_up`, `transform_down`) share
//!   unchanged subtrees. Dropping never recurses.
//! - An [`Origin`] holds an optional DataFrame [`PlanId`] and an optional
//!   SQL [`SourceId`] and [`Span`].
//! - Unresolved operators are [`ExprNode::Function`] calls with canonical
//!   names ([`function`]); resolved calls carry a typed [`FunctionId`] and
//!   [`FunctionKind`].
//! - Data types are [`krishiv_types::DataType`].
//! - `PartialEq` compares everything, origins included, and like `Debug`
//!   and `transform_*` takes time linear in the distinct nodes when
//!   subtrees are shared. The canonical
//!   encoding ([`Plan::canonical_encoding`]) leaves origins out and is the
//!   structural equality ([`Plan::structurally_eq`]); [`StructuralHash`] is
//!   its 128-bit Merkle hash, stable across processes and platforms
//!   (within one process for plans holding inline secrets, ADR 0038).
//! - Read options are [`krishiv_common::secret::OptionValue`]s: secrets are
//!   typed, so no `Display`, `Debug` or encoding of a plan holds their
//!   plaintext.
//! - `Display` prints a plan as a tree in the style of Spark's `treeString`.
//!
//! ```
//! use krishiv_plan::{Builtin, Expr, Literal, LogicalPlan, Origin, Plan, SourceId, Span};
//!
//! // SELECT a FROM t WHERE 1 < a
//! let lt = Expr::builtin(Builtin::Lt, vec![Literal::Integer(1).into(), Expr::column(["a"])]);
//! let plan = LogicalPlan::table(["t"]).filter(lt).project(vec![Expr::column(["a"])]);
//! assert_eq!(plan.to_string(), "Project [a]\n+- Filter (1 < a)\n   +- Read t\n");
//! // Origins change neither the encoding nor the hash.
//! let spanned = plan.clone().with_origin(Origin::sql(SourceId(0), Span::new(0, 28)));
//! let (a, b) = (Plan::try_new(plan)?, Plan::try_new(spanned)?);
//! assert!(a.structurally_eq(&b));
//! assert_eq!(a.structural_hash(), b.structural_hash());
//! # Ok::<(), krishiv_common::error::KrishivError>(())
//! ```
//!
//! Unresolved and resolved nodes share one tree. The analyzer replaces the
//! unresolved-only nodes (marked U below) by resolved ones (R);
//! [`LogicalPlan::is_resolved`] is true when none is left.
//!
//! # Node inventory
//!
//! Which nodes the TPC-H queries and the DataFrame slice need. Tests build
//! the 22 TPC-H plans by hand and each DataFrame-slice operation, and check
//! both columns against the nodes they use.
//!
//! | Node | Form | TPC-H | DataFrame slice |
//! |---|---|---|---|
//! | `PlanNode::Read` | U | all | `read.table`, `read.parquet` |
//! | `PlanNode::Sql` | U | - | `sql` |
//! | `PlanNode::OneRowRelation` | U, R | - | - |
//! | `PlanNode::Scan` | R | - | - |
//! | `PlanNode::StreamScan` | U, R | - | `readStream` |
//! | `PlanNode::Project` | U, R | Q2, Q4, Q6-Q9, Q11, Q14-Q17, Q19-Q22 | `select` |
//! | `PlanNode::WithColumns` | U | - | `withColumn` |
//! | `PlanNode::Filter` | U, R | Q1-Q12, Q14-Q22 | `filter`, `where` |
//! | `PlanNode::Aggregate` | U, R | Q1, Q3-Q5, Q7-Q13, Q15, Q16, Q18, Q21, Q22 | `groupBy.agg`, `rollup.agg`, `cube.agg` |
//! | `PlanNode::PartialAggregate` | R | - | - |
//! | `PlanNode::Join` | U, R | Q2, Q3, Q5, Q7-Q21 | `join` |
//! | `PlanNode::AsOfJoin` | U, R | - | - |
//! | `PlanNode::Sort` | U, R | Q1-Q5, Q7-Q13, Q15, Q16, Q18, Q20-Q22 | `orderBy`, `sort` |
//! | `PlanNode::Limit` | U, R | Q2, Q3, Q10, Q18, Q21 | `limit` |
//! | `PlanNode::Offset` | U, R | - | `offset` |
//! | `PlanNode::Tail` | U, R | - | - |
//! | `PlanNode::SubqueryAlias` | U, R | Q7-Q9, Q13, Q21, Q22 | `df.alias` |
//! | `PlanNode::WithCte` | U, R | Q15 | - |
//! | `PlanNode::CteRef` | R | - | - |
//! | `PlanNode::Shift` | R | - | - |
//! | `PlanNode::Hint` | U | - | - |
//! | `PlanNode::PipeOperator` | U | - | - |
//! | `PlanNode::ColumnNames` | U | - | - |
//! | `PlanNode::Repartition` | U, R | - | - |
//! | `PlanNode::CollectMetrics` | U, R | - | `observe` |
//! | `PlanNode::EventTimeWatermark` | U, R | - | `withWatermark` |
//! | `PlanNode::StreamDeduplicate` | R | - | `dropDuplicates`, `dropDuplicatesWithinWatermark` |
//! | `PlanNode::MetricViewRead` | U, R | - | - |
//! | `PlanNode::JoinHint` | R | - | - |
//! | `PlanNode::SecurityBarrier` | R | - | - |
//! | `PlanNode::Union` | U, R | - | - |
//! | `PlanNode::Distinct` | U | - | - |
//! | `PlanNode::SetOp` | U | - | - |
//! | `PlanNode::Zip` | U | - | `zip` |
//! | `PlanNode::ReplicateRows` | R | - | - |
//! | `PlanNode::Sample` | U, R | - | - |
//! | `PlanNode::Pivot` | U | - | - |
//! | `PlanNode::Unpivot` | U | - | - |
//! | `PlanNode::Expand` | R | - | - |
//! | `PlanNode::Generate` | U, R | - | - |
//! | `PlanNode::InlineTable` | U | - | - |
//! | `PlanNode::Window` | R | - | - |
//! | `PlanNode::StatefulMap` | U, R | - | - |
//! | `ExprNode::Column` | U | all | `col`, `df["a"]` |
//! | `ExprNode::Literal` | U, R | all | `lit` |
//! | `ExprNode::Star` | U | Q1, Q4, Q13, Q21, Q22 | `select("*")` |
//! | `ExprNode::Function` | U | all | `operators`, `functions` |
//! | `ExprNode::Cast` | U, R | Q1, Q3-Q8, Q10, Q12, Q14, Q15, Q20 | `cast` |
//! | `ExprNode::Collate` | U | - | - |
//! | `ExprNode::StoredField` | U | - | - |
//! | `ExprNode::WithMetadata` | U | - | - |
//! | `ExprNode::Alias` | U | Q1, Q3-Q17, Q19, Q21, Q22 | `col.alias` |
//! | `ExprNode::Field` | U | - | - |
//! | `ExprNode::UpdateFields` | U | - | - |
//! | `ExprNode::Subquery` | U, R | Q2, Q4, Q11, Q15-Q18, Q20-Q22 | - |
//! | `ExprNode::Window` | U, R | - | - |
//! | `ExprNode::Lambda` | U, R | - | - |
//! | `ResolvedExpr::Column` | R | - | - |
//! | `ResolvedExpr::OuterColumn` | R | - | - |
//! | `ResolvedExpr::Function` | R | - | - |
//! | `ResolvedExpr::LambdaVar` | R | - | - |
//! | `ResolvedExpr::Alias` | R | - | - |
//! | `ResolvedExpr::Field` | R | - | - |
//! | `ResolvedExpr::StateInput` | R | - | - |
//! | `ResolvedExpr::FinalizeState` | R | - | - |
//! | `ResolvedExpr::EvalMode` | R | - | - |
//!
//! `ReadSource::Local` (Spark's `LocalRelation`, see [`LocalRelation`]) is a
//! `PlanNode::Read` of data held in the session's relation store; it resolves
//! to a `PlanNode::Scan` and is not a node of its own.
//!
//! Not in v1 (spec 13 §9; added with the features that need them):
//! `Generate`, `Hint`, `Pivot`, `Command`,
//! `Extension`, `ToDF`, `Offset`, `Deduplicate` and `Range`
//! relations; lambda, extract-value and extension expressions.

#![forbid(unsafe_code)]

pub mod analyzer;
mod barrier;
pub mod cache;
mod dag;
mod display;
mod encode;
pub mod event_time;
mod expr;
mod fingerprint;
pub mod function;
pub mod ivm;
mod literal;
mod local;
mod nearest_by;
mod order;
mod origin;
mod partial;
mod pivot_build;
mod plan;
pub mod procedure;
mod python;
mod raises;
mod select_generators;
pub(crate) mod spark_fmt;
#[cfg(test)]
mod tests;
pub mod udtf;
mod walk;

/// The helper column a `NEAREST BY` join's lowering gives each left row (its id); the analyzer finds the
/// join's ranking window by it.
pub const NEAREST_BY_ID_COLUMN: &str = "__nearest_qid__";

/// The first part of a two-part table name `[this, name]`: the session's temporary table `name`, read
/// where a `WITH` definition of that name would capture a bare read (`session.name` in a query's own
/// text). The analyzer binds it as the bare name and asks the catalog for temporary entries only. The
/// session writes it during view expansion and refuses a read that already holds it.
pub const TEMPORARY_TABLE_PART: &str = "\u{1}krishiv_temporary";

/// The namespace a catalog names a temporary table in, in an analyzed plan, when a stored table
/// has the same name: the two would otherwise be one name to a scan and to the relation cache.
/// SQL does not spell it, and the session refuses a read that already holds it: a temporary table
/// resolves for an unqualified name only.
pub const SHADOWING_TEMPORARY_NAMESPACE: &str = "\u{1}krishiv_shadowing";

/// The first part of a four-part table name `[this, catalog, format, path]`: a temporary view's text
/// wrote `format.path`, and the session put the view's catalog before it. The analyzer binds the
/// table `catalog.format.path`, and where the catalog has none reads `format.path` as written, as files
/// (Spark's `ResolveSQLOnFile`). The session writes it and refuses a read that already holds it.
pub const VIEW_CATALOG_PART: &str = "\u{1}krishiv_view_catalog";

/// The parts of a table name without [`VIEW_CATALOG_PART`].
pub(crate) fn table_parts(name: &[String]) -> &[String] {
    match name {
        [mark, rest @ ..] if mark == VIEW_CATALOG_PART => rest,
        _ => name,
    }
}

/// The parts of a table name as the query wrote them: [`table_parts`] without the catalog
/// [`VIEW_CATALOG_PART`] added. Spark's errors name a table this way.
pub(crate) fn written_parts(name: &[String]) -> &[String] {
    match name {
        [mark, _, written @ ..] if mark == VIEW_CATALOG_PART => written,
        _ => name,
    }
}

pub use barrier::PolicyRef;
pub use cache::{
    CacheKey, DefinitionHasher, normalized_plan_hash, normalized_subtree_hash, plan_shape_hash,
    semantic_plan_hash,
};
pub use display::Annotated;
#[doc(hidden)]
pub use display::identity_string;
pub use encode::{ENCODING_VERSION, StructuralHash};
pub use expr::{
    AttrId, BoundColumn, CastMode, ColumnRef, Expr, ExprNode, FieldOp, FrameBound, FrameUnits,
    FunctionCall, NullOrdering, PipeClause, ResolvedExpr, ResolvedFunction, SortDirection,
    SortOrder, Star, SubqueryKind, TableArgSpec, TypedLiteralKind, WindowExpr, WindowFrame,
    WindowSpec, WindowSpecRef,
};
pub use fingerprint::{FINGERPRINT_VERSION, PlanFingerprint, key_fingerprint, plan_fingerprint};
pub use function::{
    Builtin, FunctionId, FunctionKind, PythonEvalType, PythonUdfKind, PythonUdfRef, QuantifiedLike,
};
pub use literal::{DayTimeField, Literal, YearMonthField};
pub use local::LocalRelation;
pub use nearest_by::{NearestBy, nearest_by_join};
pub use origin::{Origin, PlanId, SourceId, Span};
pub use partial::{contains_finalize_state, partial_state_columns};
pub use pivot_build::grouped_pivot;
pub use select_generators::{select_with_generators, with_column_generator};
/// The call lowering gives a generator for `UNNEST(arrays)` in `FROM`; the analyzer expands it
/// into `inline` over an array of structs (as it does `stack`). Not a function a query can name.
pub const UNNEST_FUNCTION: &str = "__krishiv_unnest";
/// As [`UNNEST_FUNCTION`], for `UNNEST(arrays) WITH ORDINALITY`.
pub const UNNEST_ORDINALITY_FUNCTION: &str = "__krishiv_unnest_ordinality";
/// The name prefix of the temporary table behind a local Arrow DataFrame (Python's
/// `createDataFrame`). Its columns take no qualifier, so no message names the table.
pub const ARROW_TABLE_PREFIX: &str = "__krishiv_arrow_";
/// The qualifier prefix of the columns a select-list generator adds: an
/// unqualified `*` skips them (the generator's own star reads them).
pub const GENERATE_QUALIFIER_PREFIX: &str = "__krishiv_generate_";
/// Ends the qualifier of a generator written with one alias (`explode(..) AS a`): Spark counts
/// that alias among the select list's lateral column aliases, a name list or none it does not.
pub const GENERATE_ALIAS_SUFFIX: &str = "_alias";

/// Ends the qualifier of a generator written with a name list (`posexplode(..) AS (p, v)`): its
/// columns are named by the query, so an input column of the same name is read first.
pub const GENERATE_NAMES_SUFFIX: &str = "_names";

/// The qualifier of the columns the select-list generator at `index` adds; `aliased` when it was
/// written with one alias.
#[must_use]
pub fn generate_qualifier(index: usize, aliased: bool) -> String {
    let suffix = if aliased { GENERATE_ALIAS_SUFFIX } else { "" };
    format!("{GENERATE_QUALIFIER_PREFIX}{index}{suffix}")
}

/// As [`generate_qualifier`], for a generator written with a name list when `listed`.
#[must_use]
pub fn generate_qualifier_listed(index: usize, aliased: bool, listed: bool) -> String {
    let base = generate_qualifier(index, aliased);
    if listed {
        format!("{base}{GENERATE_NAMES_SUFFIX}")
    } else {
        base
    }
}

pub use order::{Repeatability, order_insensitive};
pub use plan::{
    ALIAS_PART_SEP, AsOfDirection, AsOfMatch, Canonical, ColumnNamesOp, Cte, CteRef, GeneratorKind,
    GroupStateTimeout, Grouping, IR_VERSION, InitialState, JoinCondition, JoinKind, JoinStrategy,
    LogicalPlan, MetricColumn, Pin, PivotValue, Plan, PlanNode, ReadSource, SampleBounds, Scan,
    SetOperation, SqlArgs, StatefulKind, StatefulMap, StreamScan, TABLE_FUNCTION_NAME_SEP,
    TableArg, TableRead, TableVersion, TableVersionSpec, TimeMode, TimeTravel, TimeTravelOption,
    UnpivotColumnSet, VersionClause, WriteBranchRequest, generator_arg, without_generated_marker,
};
pub use python::{
    check_python_aggregates, check_python_relation_determinism, is_python_udaf,
    plan_is_deterministic, python_relation_is_deterministic, runs_client_function, user_function,
};
pub use raises::{
    conjuncts, decimal_never_raises, exact_decimal, has_subquery, is_deterministic, leakproof,
    may_raise, runs_on_any_row,
};
pub use walk::{MAX_DEPTH, check_depth};
