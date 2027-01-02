// SPDX-License-Identifier: Apache-2.0
//! The analyzer: an unresolved [`Plan`] in, a resolved, deterministic,
//! cache-ready [`AnalyzedPlan`] out (ADR 0003 #6, ADR 0036 R2, ADR 0037 §4).
//!
//! Two stages, no fixed point:
//!
//! 1. **Bind** (async): one walk over the plan expands `PlanNode::Sql`
//!    through the [`SqlFrontend`], checks that every function exists
//!    (Spark checks functions before anything else), loads each distinct
//!    table once from its [`Catalog`] and pins its version for the whole
//!    query, and asks the [`AccessPolicy`] once per securable. Denials and
//!    policy errors fail the query (`KRISHIV_INSUFFICIENT_PERMISSIONS`)
//!    before the resolver sees any metadata; row filters and column masks
//!    are rejected until their barrier semantics land (P5-T045). Reads
//!    by path (`spark.read.parquet(path)`, `` parquet.`path` `` when no
//!    catalog has the name) are listed once through the
//!    [`FileSchemaResolver`], after their paths are authorized; Spark's
//!    `ResolveSQLOnFile` rules decide which SQL names read files.
//! 2. **Resolve** (sync, pure): one bottom-up pass over the relations,
//!    with explicit stacks; each operator is resolved once after its
//!    children and yields its output scope. Names resolve in Spark 4.2's
//!    order: the operator's input (qualifier = the longest matching suffix
//!    of `catalog.namespace.table` or the alias), then aliases defined
//!    earlier in the same select list (lateral column aliases), then
//!    select-list aliases where Spark allows them (`GROUP BY`), then
//!    enclosing queries; a DataFrame `df["a"]` resolves among the
//!    relations carrying its `plan_id`. Rewrites run inside the pass in a
//!    fixed order: `WithColumns` to `Project`, `USING` expansion,
//!    `GROUP BY` / `ORDER BY` ordinals to the items they number, aggregates
//!    and grouping columns that `HAVING` / `ORDER BY` use but the
//!    aggregate lacks, a `SELECT` with aggregates to an aggregate, lateral
//!    aliases to projections below the items reading them (above the
//!    aggregate, for an aggregate's select list), and columns a filter or
//!    sort names that a projection below dropped added back to it (Spark's
//!    missing references) and dropped again above.
//!
//! Expressions are typed as Spark types them under ANSI as they are bound
//! (`AnsiTypeCoercion`, `DecimalPrecision`): the canonical operators by
//! Spark's operator rules, registry functions by their declared
//! [`Inputs`]. Implicit casts are plain [`crate::ExprNode::Cast`] nodes in
//! the pinned mode; names and error texts show expressions as written.
//! `+` / `-` on dates and timestamps, and operators' string coercions with
//! ANSI off, fail with `KRISHIV_UNSUPPORTED_FEATURE`.
//!
//! A call of a SQL-bodied function (`FunctionLookup::Sql`, the session's
//! `CREATE TEMPORARY FUNCTION`) is replaced while expressions are bound by
//! the function's body, resolved in its own scope with the arguments
//! standing for its parameters (`sqlfn`); Bind also binds what the bodies
//! read. The resolved plan holds no call of such a function.
//!
//! Resolution reads only the [`AnalysisContext`], whose configuration is a
//! [`ResolutionConf`]: an input it does not hold cannot change the result,
//! so `(input key, context fingerprint, pins)` is a sound cache key.
//! Resolution does not depend on how the input shares subtrees: relations
//! equal field by field (`plan_id`s included) are resolved as one, so equal
//! input keys give equal resolved plans. Results are memoised per
//! (relation, scope environment), and a relation without outer references
//! per (relation, CTE scope): a plan reached both as a child and inside a
//! subquery is resolved once. Where a relation meets itself (a self-join,
//! `df.where(df.exists())`) the second instance is a
//! [`crate::PlanNode::Shift`] of the first, never a copy.
//!
//! Bind asks the policy about a table under the name as located before
//! reading any metadata, so a denied principal gets
//! `KRISHIV_INSUFFICIENT_PERMISSIONS` whether the table exists or not (no
//! existence oracle), then again under the catalog's own identifier.
//! Catalog failures surface as `KRISHIV_CATALOG_FAILURE`, with Krishiv's own
//! reason (a catalog's own failure keeps it, any other names its class) and never the
//! provider's text. Catalog functions are not policy-checked yet (no
//! catalog functions exist before P3).

mod access;
mod aggregate_text;
mod analytics;
mod bind;
mod builtins;
mod catalog;
mod catalog_soft_delete;
mod catalog_views;
mod catalog_write;
mod char_varchar;
mod coerce;
#[cfg(any(test, feature = "testing"))]
pub mod contract;
mod dedup;
mod event_time;
mod exprs;
mod field_transform;
mod table_change;
mod table_change_json;
mod time_window;

/// Spark's `toPrettySQL` name of a resolved expression (timestamp literals
/// in UTC): for errors raised outside the analyzer.
pub(crate) fn pretty_sql(e: &crate::Expr) -> String {
    exprs::pretty(e, None)
}

/// Whether `t` is, or nests at any depth, a map (Spark does not order one; its entry order is
/// part of the value unless a rule sorts it).
pub(crate) fn holds_map(t: &krishiv_types::DataType) -> bool {
    use krishiv_types::DataType;
    match t {
        DataType::Map(_) => true,
        DataType::Array(a) => holds_map(a.element_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| holds_map(f.data_type())),
        _ => false,
    }
}

/// Whether `name` is an AES function, in any letter case: the key is the
/// second argument and must not reach a name, a plan or an error (ADR 0042).
pub(crate) fn is_aes_function(name: &str) -> bool {
    // A qualified call (`builtin.aes_encrypt`) is judged by its last segment.
    let name = name.rsplit('.').next().unwrap_or(name);
    ["aes_encrypt", "aes_decrypt", "try_aes_decrypt"]
        .iter()
        .any(|f| name.eq_ignore_ascii_case(f))
}
mod fold;
mod fold_ops;
mod fold_size;
mod free_ids;
mod generate;
mod having_subquery;
mod hints;
mod hof;
mod input_file;
mod instance;
mod intervals;
pub(crate) mod legacy;
pub mod lineage;
mod metric_view;
mod observe;
mod ops;
mod pivot;
pub(crate) mod prefix;
mod python_relations;
mod python_udtf;
mod reads;
mod recursive;
mod repartition;
mod resolve;
mod row_policy;
mod setops;
mod sqlfn;
mod stream_join;
mod streaming;
mod subquery;
mod subquery_cte;
mod subquery_legacy;
mod subquery_lift;
mod subquery_shapes;
mod suggest;
pub use suggest::proposal as suggest_columns;
mod selected;
pub mod table_functions;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod time_travel;
mod unexecutable;
mod unpivot;
mod up_cast;
mod variables;
mod variant;
mod view_catalog;
mod view_ctes;
pub mod views;
mod windows;
mod written;
mod zip;

use krishiv_kernels::datetime::{TimeZoneRules, ZoneRef, resolve_zone};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{FailedToParseTooComplex, KrishivError};
use krishiv_common::redact::RedactedSql;
use krishiv_common::stack::on_big_stack;
use twox_hash::XxHash3_128;

pub use access::{
    allowed, authorize, authorize_quietly, authorize_read, authorize_reported,
    authorize_secret_refs, insufficient_permissions, namespace_parts, secret_scopes, table_ident,
};
pub(crate) use bind::names_builtin;
pub use builtins::BuiltinFunctions;
pub use catalog::{
    AccessDecision, AccessPolicy, AllowAll, ArgType, Arity, BoxFuture, BuiltinTableFunctions,
    CallTypes, Catalog, CatalogResolver, ConnectorResolver, Constant, DenyAll, FileMetadata,
    FileSchemaResolver, FunctionEntry, FunctionLookup, FunctionRegistry, InputBuilder, InputType,
    Inputs, MemoryCatalog, NameForm, Operator, PinKey, PolicyVersion, Principal, PrincipalKind,
    ResultType, RowColumnPolicy, Securable, SourceKind, SqlFrontend, TableColumn,
    TableFunctionKind, TableFunctionLookup, TableFunctionRegistry, TableIdent, TableKind,
    TableMeta, pin_without_time_travel,
};
pub use catalog_soft_delete::{CatalogSoftDelete, DroppedKind, DroppedObject};
pub use catalog_views::{
    CatalogViews, CreateMetricViewOutcome, CreateMetricViewRequest, ExistingKind, LoadedMetricView,
    MetricField, MetricFieldKind, MetricViewContent, ResolvedIn,
};
pub use catalog_write::{CatalogWrite, CreateMode, NamespaceInfo, TableInfo};
pub use char_varchar::DeclaredType;
pub use coerce::{cast_always_refused, cast_may_yield_null};
pub use field_transform::{FieldTransform, TransformArg, WriteOrderField};
pub use input_file::bind_input_files;
pub use krishiv_common::access_control::{self, Privilege};
pub use metric_view::{is_unplannable, refuse_unplannable};
pub use sqlfn::{SqlFunction, SqlParam};
pub use streaming::{
    OutputMode, StreamingRules, check_batch, check_streaming, refuse_kept_for_stream,
    static_rows_vary,
};
pub use table_change::{
    AlterInput, AlterRules, AlteredTable, CatalogCapabilities, ColumnPosition, NamespaceChange,
    TableChange, TypeWidening, apply_changes,
};
pub use table_change_json::{table_changes_from_json, table_changes_to_json};
pub use time_travel::timestamp_micros;
pub use up_cast::can_up_cast;
pub use variables::{LocalFrame, SessionVariable, VariableSnapshot, VariableValue, variable_name};
pub use view_catalog::{StoredView, ViewCatalog, ViewDraft, ViewText};
pub use view_ctes::{inline_view_ctes, unscoped_read};

use crate::{BoundColumn, LogicalPlan, Origin, Plan, PlanNode, StructuralHash};

pub use krishiv_functions::signature::SparkProfile;

/// The session time zone, resolved once per analysis: a fixed offset, or a
/// region of the bundled time-zone database. `Copy` so the conf stays
/// `Copy`; regions are interned by lower-cased id (the database matches ids
/// case-insensitively), and only ids it resolves are kept, so the interner
/// holds at most one entry per zone id the database knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SessionZone {
    /// A fixed offset in seconds east of UTC.
    Fixed(i32),
    /// A region id, interned.
    Region(&'static RegionZone),
}

/// An interned region zone; equal when the ids are.
#[derive(Debug)]
pub struct RegionZone {
    id: String,
    zone: ZoneRef,
}

impl RegionZone {
    /// The zone's id, lower-cased.
    pub(crate) fn id(&self) -> &str {
        &self.id
    }
}

impl PartialEq for RegionZone {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for RegionZone {}

impl std::hash::Hash for RegionZone {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl SessionZone {
    /// The zone `text` names; `None` when it is not a zone id.
    #[must_use]
    pub fn resolve(text: &str) -> Option<Self> {
        use std::collections::HashMap;
        use std::sync::{Mutex, OnceLock};
        static REGIONS: OnceLock<Mutex<HashMap<String, &'static RegionZone>>> = OnceLock::new();
        match resolve_zone(text).ok()? {
            ZoneRef::Fixed(fixed) => Some(Self::Fixed(fixed.0)),
            zone @ ZoneRef::Named(_) => {
                let mut regions = REGIONS
                    .get_or_init(Mutex::default)
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let interned = regions.entry(text.to_ascii_lowercase()).or_insert_with(|| {
                    Box::leak(Box::new(RegionZone {
                        id: text.to_ascii_lowercase(),
                        zone,
                    }))
                });
                Some(Self::Region(interned))
            }
        }
    }
}

impl SessionZone {
    /// The offset in seconds when the zone is a fixed one (the constant
    /// folder has no tz database, so it reads no region zone).
    #[must_use]
    pub fn fixed(self) -> Option<i32> {
        match self {
            Self::Fixed(off) => Some(off),
            Self::Region(_) => None,
        }
    }

    /// `us` (microseconds since the epoch) shifted to wall-clock time in
    /// `zone`; UTC when there is none.
    #[must_use]
    pub fn local_micros(zone: Option<Self>, us: i64) -> i64 {
        let off = zone.map_or(0, |z| z.offset_at_utc(us.div_euclid(1_000_000)));
        us.saturating_add(i64::from(off).saturating_mul(1_000_000))
    }
}

impl TimeZoneRules for SessionZone {
    fn offset_at_utc(&self, utc_seconds: i64) -> i32 {
        match self {
            Self::Fixed(off) => *off,
            Self::Region(r) => r.zone.offset_at_utc(utc_seconds),
        }
    }

    fn offset_for_local(&self, local_seconds: i64) -> i32 {
        match self {
            Self::Fixed(off) => *off,
            Self::Region(r) => r.zone.offset_for_local(local_seconds),
        }
    }

    fn legacy_offset_at_utc(&self, utc_seconds: i64) -> i32 {
        match self {
            Self::Fixed(off) => *off,
            Self::Region(r) => r.zone.legacy_offset_at_utc(utc_seconds),
        }
    }

    fn region_id(&self) -> Option<&str> {
        match self {
            Self::Fixed(_) => None,
            Self::Region(r) => r.zone.region_id(),
        }
    }
}

/// How nested `WITH` definitions with the same name resolve
/// (`spark.sql.legacy.ctePrecedencePolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CtePrecedencePolicy {
    /// Inner definitions shadow outer ones (Spark 4.2's default).
    Corrected,
    /// Outer definitions take precedence (Spark's legacy inlining).
    Legacy,
    /// A nested shadowing definition is `AMBIGUOUS_ALIAS_IN_NESTED_CTE`.
    Exception,
}

impl Default for CtePrecedencePolicy {
    /// Spark 4.2's default.
    fn default() -> Self {
        Self::Corrected
    }
}

impl CtePrecedencePolicy {
    /// The policy `value` names (case-insensitive, trimmed). The valid
    /// values are the config registry's
    /// `spark.sql.legacy.ctePrecedencePolicy` enum (`EXCEPTION`, `LEGACY`,
    /// `CORRECTED`): that entry is the single validation source, so an
    /// unknown value is `None` rather than a silent default. Callers holding
    /// an already-validated config map `None` to the default.
    #[must_use]
    pub fn from_value(value: &str) -> Option<Self> {
        if value.trim().eq_ignore_ascii_case("LEGACY") {
            Some(Self::Legacy)
        } else if value.trim().eq_ignore_ascii_case("EXCEPTION") {
            Some(Self::Exception)
        } else if value.trim().eq_ignore_ascii_case("CORRECTED") {
            Some(Self::Corrected)
        } else {
            None
        }
    }
}

/// The configuration resolution may read, and nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per Spark config, read once"
)]
pub struct ResolutionConf {
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
    /// `spark.sql.ansi.enabled`: pins `CastMode::Default`.
    pub ansi: bool,
    /// `spark.sql.groupByAliases`.
    pub group_by_aliases: bool,
    /// `spark.sql.groupByOrdinal`.
    pub group_by_ordinal: bool,
    /// `spark.sql.orderByOrdinal`.
    pub order_by_ordinal: bool,
    /// `spark.sql.lateralColumnAlias.enableImplicitResolution`.
    pub lateral_column_alias: bool,
    /// `spark.sql.decimalOperations.allowPrecisionLoss`: decimal
    /// arithmetic result types.
    pub decimal_precision_loss: bool,
    /// `spark.sql.mapKeyDedupPolicy = LAST_WIN`: duplicate map keys keep
    /// the value inserted last (folded map calls depend on it).
    pub map_key_dedup_last_win: bool,
    /// `spark.sql.legacy.javaCharsets`: `encode` and `decode` take Java's
    /// names.
    pub legacy_java_charsets: bool,
    /// `spark.sql.legacy.codingErrorAction`: `encode` and `decode` replace
    /// what they cannot map.
    pub legacy_coding_error_action: bool,
    /// `spark.sql.runSQLOnFiles`: `` format.`path` `` reads files.
    pub run_sql_on_files: bool,
    /// `spark.sql.legacy.percentileDiscCalculation`: `percentile_disc`
    /// returns the continuous lower bound instead of the discrete value.
    pub legacy_percentile_disc: bool,
    /// `spark.sql.timestampType = TIMESTAMP_NTZ`: plain `TIMESTAMP '...'`
    /// without a zone is a `TIMESTAMP_NTZ`.
    pub timestamp_ntz: bool,
    /// `spark.sql.session.timeZone` resolved against the bundled time-zone
    /// database (a fixed offset or a region id); `None` for a malformed or
    /// unknown zone. Unset is `UTC`, the default the cast path uses, so the
    /// default session resolves timestamp literals.
    pub session_zone: Option<SessionZone>,
    /// `spark.sql.legacy.negativeIndexInArrayInsert`: a negative
    /// `array_insert` position counts one place further from the end.
    pub legacy_negative_index_in_array_insert: bool,
    /// `spark.sql.legacy.ctePrecedencePolicy`.
    pub cte_precedence: CtePrecedencePolicy,
    /// `spark.sql.legacy.allowParameterlessCount`: `count()` counts no
    /// rows (0) instead of failing with `WRONG_NUM_ARGS`.
    pub allow_parameterless_count: bool,
    /// `spark.sql.legacy.allowStarWithSingleTableIdentifierInCount`:
    /// `count(tbl.*)` expands to the table's columns instead of failing
    /// with `INVALID_USAGE_OF_STAR_WITH_TABLE_IDENTIFIER_IN_COUNT`.
    pub allow_star_with_single_table_identifier_in_count: bool,
    /// `spark.sql.legacy.allowUdfParameterToShadowParameterlessFunction`:
    /// a SQL function's parameter named like a parameterless function
    /// (`current_user`) is the parameter, not the function.
    pub udf_parameter_shadows_function: bool,
    /// `spark.sql.legacy.timeParserPolicy = LEGACY`: Spark's
    /// `SimpleDateFormat` parser. Resolution does not read it; it stays in
    /// the fingerprint because the pattern functions bind differently.
    pub legacy_time_parser: bool,
    /// `spark.sql.timeType.enabled`: the `TIME` type may appear in a plan.
    /// Spark 4.2 defaults it to false; Krishiv refuses a `TIME` anywhere
    /// while it is off (stricter than Spark, design P2-T181 section 2).
    pub time_type: bool,
    /// `spark.sql.legacy.interval.enabled`: Spark's literals become calendar
    /// intervals; refused here (`KRISHIV_UNSUPPORTED_FEATURE`).
    pub legacy_interval: bool,
    /// `spark.sql.legacy.nullInEmptyListBehavior`: `NULL IN (empty
    /// subquery)` is NULL instead of false.
    pub legacy_null_in_empty_list: bool,
    /// `spark.sql.function.concatBinaryAsString`: `concat` of binaries
    /// returns a string.
    pub concat_binary_as_string: bool,
    /// `spark.sql.function.eltOutputAsString`: `elt` of binaries returns a string.
    pub elt_output_as_string: bool,
    /// `spark.sql.jsonGenerator.ignoreNullFields`: `to_json` leaves out a field that is null
    /// when its options do not say.
    pub json_ignore_null_fields: bool,
    /// `spark.sql.legacy.allowHashOnMapType`: `hash` and `xxhash64` accept
    /// an argument holding a map (otherwise
    /// `DATATYPE_MISMATCH.HASH_MAP_TYPE`).
    pub allow_hash_on_map: bool,
    /// `spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled`:
    /// `EXISTS` / `IN` over a correlated global aggregate decorrelate as
    /// Spark's legacy rule does, grouping by the correlated columns (no
    /// row where nothing matched).
    pub legacy_exists_in_count: bool,
    /// `spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled`:
    /// a correlated scalar subquery with `GROUP BY` reads its value over
    /// no rows (a count's 0) where nothing matched, not NULL.
    pub legacy_scalar_count: bool,
    /// `spark.sql.optimizer.scalarSubqueryUseSingleJoin` (Spark 4.0+,
    /// default on): a correlated scalar subquery that may return more than
    /// one row per outer row runs as a single join, which fails at run
    /// time on a second row; off, analysis refuses it.
    pub scalar_single_join: bool,
    /// `spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate`:
    /// with the single join off, a grouped scalar subquery on columns the
    /// correlation does not fix runs as an outer join (a row per group).
    pub legacy_group_by_non_equality: bool,
    /// `spark.sql.optimizer.decorrelateLimit.enabled` (Spark 4.0+, default
    /// on): a correlation below a `LIMIT` decorrelates; off, analysis
    /// refuses it (`ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED`). Spark 3.5
    /// has no such key: its `SQLConf` (v3.5.3) lacks it and its
    /// `CheckAnalysis.checkPlan` sends a `Limit` or `Offset` to the catch-all
    /// case that forbids outer references below it, so the 3.5 profile
    /// always refuses.
    pub decorrelate_limit: bool,
    /// `spark.sql.optimizer.decorrelateOffset.enabled` (Spark 4.0+, default
    /// on): the same for an `OFFSET`.
    pub decorrelate_offset: bool,
    /// `spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled`
    /// (default on): an `IN` subquery in a join condition becomes a join.
    /// Off, Spark evaluates it as an expression, where
    /// [`Self::legacy_null_in_empty_list`] applies.
    pub in_join_condition_as_join: bool,
    /// `spark.sql.legacy.scalarSubqueryCountBugBehavior` (default off): on,
    /// Spark keeps the count bug for nested aggregates; Krishiv then refuses
    /// the shape, as it did before it answered it.
    pub legacy_count_bug: bool,
    /// `spark.sql.optimizer.decorrelateInnerQuery.enabled` (default on): off,
    /// Spark refuses more correlated shapes than it does with the framework
    /// on. Only the nested count-bug shape is kept refused here for it
    /// ([`Self::nested_count_fix`]); every other shape is still answered.
    pub decorrelate_inner_query: bool,
    /// `spark.sql.legacy.charVarcharAsString`: `CHAR`/`VARCHAR` behave as `STRING` at analysis (no read-side
    /// padding, no padding rule on comparisons, no write-side length check). The declared type is still kept.
    pub char_varchar_as_string: bool,
    /// `spark.sql.timestampNanosTypes.enabled` (internal in Spark 4.3, off): Spark builds the
    /// nanosecond timestamp types when on (`TIMESTAMP_NTZ(7..=9)` / `TIMESTAMP_LTZ(7..=9)`, casts,
    /// `current_timestamp(7..=9)`); off, they are `FEATURE_NOT_ENABLED`.
    pub timestamp_nanos_types: bool,
    /// The `DEFAULT COLLATION` of the view whose text is analysed (not a session config: a view
    /// stores it, and the analysis of its text sets it). String literals and plain string casts
    /// take it at `Default` strength; `UTF8_BINARY` outside such a view.
    pub default_collation: krishiv_types::Collation,
    /// `spark.sql.prioritizeOrdinalResolutionInSort.enabled`: off, an `ORDER BY` ordinal counts the columns
    /// the sort's other keys added to the select list (Spark's legacy order of the two rules).
    pub prioritize_ordinal_in_sort: bool,
    /// `spark.sql.optimizer.optimizeOneRowRelationSubquery`: a lateral subquery that is a
    /// Python table function over arguments may be nondeterministic beside any outer side.
    pub optimize_one_row_subquery: bool,
    /// `spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled`
    /// (Spark 4.3, default on): a `DISTINCT` aggregate compares map
    /// arguments with their entries sorted. Off, or under a profile before
    /// 4.3, they keep their entry order.
    pub insert_map_sort_in_distinct: bool,
}

impl Default for ResolutionConf {
    /// Spark 4.2's defaults.
    fn default() -> Self {
        Self {
            case_sensitive: false,
            ansi: true,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            lateral_column_alias: true,
            decimal_precision_loss: true,
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            run_sql_on_files: true,
            legacy_percentile_disc: false,
            legacy_negative_index_in_array_insert: false,
            timestamp_ntz: false,
            session_zone: Some(SessionZone::Fixed(0)),
            cte_precedence: CtePrecedencePolicy::default(),
            allow_parameterless_count: false,
            allow_star_with_single_table_identifier_in_count: false,
            udf_parameter_shadows_function: false,
            legacy_time_parser: false,
            time_type: false,
            legacy_interval: false,
            legacy_null_in_empty_list: false,
            concat_binary_as_string: false,
            elt_output_as_string: false,
            json_ignore_null_fields: true,
            allow_hash_on_map: false,
            legacy_exists_in_count: false,
            legacy_scalar_count: false,
            scalar_single_join: true,
            legacy_group_by_non_equality: false,
            decorrelate_limit: true,
            decorrelate_offset: true,
            in_join_condition_as_join: true,
            legacy_count_bug: false,
            decorrelate_inner_query: true,
            char_varchar_as_string: false,
            timestamp_nanos_types: false,
            default_collation: krishiv_types::Collation::UTF8_BINARY,
            prioritize_ordinal_in_sort: true,
            optimize_one_row_subquery: true,
            insert_map_sort_in_distinct: true,
        }
    }
}

impl ResolutionConf {
    /// The session configs [`Self::from_conf`] reads: the only ones.
    pub const KEYS: [&'static str; 41] = [
        "spark.sql.caseSensitive",
        "spark.sql.ansi.enabled",
        "spark.sql.groupByAliases",
        "spark.sql.groupByOrdinal",
        "spark.sql.orderByOrdinal",
        "spark.sql.lateralColumnAlias.enableImplicitResolution",
        "spark.sql.decimalOperations.allowPrecisionLoss",
        "spark.sql.runSQLOnFiles",
        "spark.sql.legacy.percentileDiscCalculation",
        "spark.sql.mapKeyDedupPolicy",
        "spark.sql.timestampType",
        "spark.sql.session.timeZone",
        "spark.sql.legacy.ctePrecedencePolicy",
        "spark.sql.legacy.allowParameterlessCount",
        "spark.sql.legacy.allowStarWithSingleTableIdentifierInCount",
        "spark.sql.legacy.allowUdfParameterToShadowParameterlessFunction",
        "spark.sql.legacy.timeParserPolicy",
        "spark.sql.legacy.javaCharsets",
        "spark.sql.legacy.codingErrorAction",
        "spark.sql.legacy.negativeIndexInArrayInsert",
        krishiv_common::config::TIME_TYPE_ENABLED,
        "spark.sql.legacy.interval.enabled",
        "spark.sql.legacy.nullInEmptyListBehavior",
        "spark.sql.function.concatBinaryAsString",
        "spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled",
        "spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled",
        "spark.sql.optimizer.scalarSubqueryUseSingleJoin",
        "spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate",
        "spark.sql.optimizer.decorrelateLimit.enabled",
        "spark.sql.optimizer.decorrelateOffset.enabled",
        "spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled",
        "spark.sql.legacy.scalarSubqueryCountBugBehavior",
        "spark.sql.optimizer.decorrelateInnerQuery.enabled",
        "spark.sql.legacy.charVarcharAsString",
        "spark.sql.timestampNanosTypes.enabled",
        "spark.sql.prioritizeOrdinalResolutionInSort.enabled",
        "spark.sql.optimizer.optimizeOneRowRelationSubquery",
        "spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled",
        "spark.sql.legacy.allowHashOnMapType",
        "spark.sql.function.eltOutputAsString",
        "spark.sql.jsonGenerator.ignoreNullFields",
    ];

    /// The flags from session configs; `conf` returns a config's value if
    /// set. Unset configs take Spark 4.2's defaults.
    pub fn from_conf<'a>(conf: impl Fn(&str) -> Option<&'a str>) -> Self {
        let d = Self::default();
        let defaults = [
            d.case_sensitive,
            d.ansi,
            d.group_by_aliases,
            d.group_by_ordinal,
            d.order_by_ordinal,
            d.lateral_column_alias,
            d.decimal_precision_loss,
            d.run_sql_on_files,
            d.legacy_percentile_disc,
        ];
        let mut v = [false; 9];
        for ((slot, key), default) in v.iter_mut().zip(Self::KEYS[..9].iter()).zip(defaults) {
            *slot = conf(key).map_or(default, |s| s.trim().eq_ignore_ascii_case("true"));
        }
        let on = |key: &str| conf(key).is_some_and(|s| s.trim().eq_ignore_ascii_case("true"));
        Self {
            case_sensitive: v[0],
            ansi: v[1],
            group_by_aliases: v[2],
            group_by_ordinal: v[3],
            order_by_ordinal: v[4],
            lateral_column_alias: v[5],
            decimal_precision_loss: v[6],
            run_sql_on_files: v[7],
            legacy_percentile_disc: v[8],
            map_key_dedup_last_win: conf(Self::KEYS[9])
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("LAST_WIN")),
            timestamp_ntz: conf(Self::KEYS[10])
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("TIMESTAMP_NTZ")),
            session_zone: match conf(Self::KEYS[11]) {
                None => Some(SessionZone::Fixed(0)),
                Some(s) => SessionZone::resolve(s),
            },
            cte_precedence: conf(Self::KEYS[12])
                .and_then(CtePrecedencePolicy::from_value)
                .unwrap_or_default(),
            allow_parameterless_count: on(Self::KEYS[13]),
            allow_star_with_single_table_identifier_in_count: on(Self::KEYS[14]),
            udf_parameter_shadows_function: conf(Self::KEYS[15])
                .map_or(d.udf_parameter_shadows_function, |s| {
                    s.trim().eq_ignore_ascii_case("true")
                }),
            legacy_time_parser: conf(Self::KEYS[16])
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("LEGACY")),
            legacy_java_charsets: on(Self::KEYS[17]),
            legacy_coding_error_action: on(Self::KEYS[18]),
            legacy_negative_index_in_array_insert: on(Self::KEYS[19]),
            time_type: on(Self::KEYS[20]),
            legacy_interval: on(Self::KEYS[21]),
            legacy_null_in_empty_list: on(Self::KEYS[22]),
            concat_binary_as_string: on(Self::KEYS[23]),
            legacy_exists_in_count: on(Self::KEYS[24]),
            legacy_scalar_count: on(Self::KEYS[25]),
            scalar_single_join: conf(Self::KEYS[26])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            legacy_group_by_non_equality: on(Self::KEYS[27]),
            decorrelate_limit: conf(Self::KEYS[28])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            decorrelate_offset: conf(Self::KEYS[29])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            in_join_condition_as_join: conf(Self::KEYS[30])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            legacy_count_bug: on(Self::KEYS[31]),
            decorrelate_inner_query: conf(Self::KEYS[32])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            char_varchar_as_string: on(Self::KEYS[33]),
            timestamp_nanos_types: on(Self::KEYS[34]),
            default_collation: d.default_collation,
            prioritize_ordinal_in_sort: conf(Self::KEYS[35])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            optimize_one_row_subquery: conf(Self::KEYS[36])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            insert_map_sort_in_distinct: conf(Self::KEYS[37])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
            allow_hash_on_map: on(Self::KEYS[38]),
            elt_output_as_string: on(Self::KEYS[39]),
            json_ignore_null_fields: conf(Self::KEYS[40])
                .is_none_or(|s| s.trim().eq_ignore_ascii_case("true")),
        }
    }

    /// Whether a global aggregate below another in a correlated scalar
    /// subquery keeps its row for an unmatched outer row (Spark's corrected
    /// count handling): none of the legacy flags is set.
    #[must_use]
    pub fn nested_count_fix(&self) -> bool {
        !self.legacy_scalar_count && !self.legacy_count_bug && self.decorrelate_inner_query
    }
}

/// What an analysis is for, which decides the privilege its reads ask (ADR 0046 §3b).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum AnalysisMode {
    /// The plan may run: every table, view and path read asks `Select`.
    #[default]
    Execute,
    /// The plan is never run (Connect `AnalyzePlan` schema, tree string, semantic hash): every
    /// catalog table and view read asks `Browse` (their schema is stored). A read by path still asks
    /// `Select`: inferring its schema reads file contents (CSV header names, JSON keys). Such an
    /// analysis must never be kept where a later run could reuse it; its context fingerprint
    /// differs from an `Execute` one, so no cache keyed by the fingerprint (the prefix cache)
    /// serves one mode's resolution to the other.
    Metadata,
}

impl AnalysisMode {
    /// The privilege a catalog table or view read asks in this mode (a path always asks `Select`).
    /// Other privileges (`Usage` on a secret scope, `Manage` for a server-scoped store option) do
    /// not change with the mode.
    #[must_use]
    pub fn read_privilege(self) -> Privilege {
        match self {
            Self::Execute => Privilege::Select,
            Self::Metadata => Privilege::Browse,
        }
    }
}

/// Everything resolution may read.
#[derive(Clone)]
pub struct AnalysisContext {
    /// The Spark version semantics follow.
    pub profile: SparkProfile,
    /// The resolution flags.
    pub conf: ResolutionConf,
    /// Who runs the query.
    pub principal: Arc<Principal>,
    /// The access policy.
    pub policy: Arc<dyn AccessPolicy>,
    /// The catalogs.
    pub catalogs: Arc<dyn CatalogResolver>,
    /// The function registry.
    pub functions: Arc<dyn FunctionRegistry>,
    /// The table-function registry.
    pub table_functions: Arc<dyn TableFunctionRegistry>,
    /// The SQL front end, for SQL text inside plans.
    pub sql: Option<Arc<dyn SqlFrontend>>,
    /// Files read by path, for this query only (see
    /// [`FileSchemaResolver`]); without it such reads are
    /// `KRISHIV_UNSUPPORTED_FEATURE`.
    pub files: Option<Arc<dyn FileSchemaResolver>>,
    /// Connectors registered with the session (see [`ConnectorResolver`]); without it a
    /// connector read is `KRISHIV_UNSUPPORTED_FEATURE`.
    pub connectors: Option<Arc<dyn ConnectorResolver>>,
    /// The session variables the query resolves, taken once per query
    /// (see [`VariableSnapshot`]).
    pub variables: Arc<VariableSnapshot>,
    /// `spark.wap.branch`: the branch a read that selects no version uses in the tables that publish
    /// audited writes and have it ([`crate::TableRead::SessionBranch`]).
    pub wap_branch: Option<Arc<str>>,
    /// What the analysis is for: the privilege its reads ask.
    pub mode: AnalysisMode,
    /// The inlined queries of the `SQL SECURITY DEFINER` views of the plan whose reads were
    /// authorized for the view's owner (P3-T062 §2.4), trusted by node identity: under one of
    /// these subtrees, Bind asks the policy nothing about catalog tables and views for
    /// [`Self::principal`], the column pass skips those reads, and they are not among
    /// [`AnalyzedPlan::securables`]. Paths, secret scopes and server-scoped store options under
    /// them are still asked of the principal. Only the session that inlined the views holds these
    /// nodes, so no plan a caller writes (whatever its origins or SQL source numbers) is ever
    /// trusted (review B1). Empty for every other analysis.
    pub definer_texts: views::DefinerTexts,
    /// The inlined queries of every permanent view of the plan, `INVOKER` and `DEFINER` (review
    /// r5 Z1, Z2), by node identity as [`Self::definer_texts`]: a stored view's text resolves
    /// nothing of the reading session. Under one of these subtrees no session variable or script
    /// local resolves (a name no column has stays unresolved), and a call left bare that no
    /// built-in answers, a session-qualified call (`session.f`, `system.session.f`) and such a
    /// table function are unresolved routines: the session qualified every call a stored function
    /// answers when it inlined the view. Spark v4.2.0: while a permanent view resolves, no
    /// temporary function or variable answers (`SessionCatalog.scala` lines 2427-2441,
    /// `Analyzer.scala` lines 252-254). Empty for an analysis that inlined none.
    pub stored_view_texts: views::DefinerTexts,
    /// The inlined queries of the temporary views of the plan (SQL, DataFrame and global ones),
    /// by node identity as [`Self::definer_texts`]: Spark's `View` node, which ends the chain the
    /// metric-view rule follows from an aggregate to its read, as a permanent view's text does.
    /// Empty for an analysis that inlined none.
    pub temp_view_texts: views::DefinerTexts,
    /// The `DEFAULT COLLATION` of the permanent views of the plan, one set of inlined queries
    /// (by node identity, as [`Self::stored_view_texts`]) per collation: the string literals
    /// and plain string casts under one of these subtrees take that collation at `Default`
    /// strength, the innermost view's winning; the rest of the plan takes
    /// [`ResolutionConf::default_collation`]. Empty when no view has a default of its own.
    pub view_collations: Vec<(krishiv_types::Collation, views::DefinerTexts)>,
}

/// The context inputs of a resolution: with the input key and the pins,
/// the key of a resolved-plan cache. Every input resolution reads through
/// the [`AnalysisContext`] is here (a test varies each one).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContextFingerprint {
    /// The Spark profile.
    pub profile: SparkProfile,
    /// The resolution flags.
    pub conf: ResolutionConf,
    /// The current catalog and namespace.
    pub current: Vec<String>,
    /// [`CatalogResolver::epoch`].
    pub catalogs: u64,
    /// The epoch of every catalog consulted.
    pub catalog_epochs: BTreeMap<String, u64>,
    /// [`FunctionRegistry::version`].
    pub functions: u64,
    /// [`TableFunctionRegistry::version`].
    pub table_functions: u64,
    /// [`SqlFrontend::fingerprint`], when there is a front end.
    pub sql: Option<u64>,
    /// [`Principal::id`].
    pub principal: String,
    /// The access-policy version.
    pub policy: PolicyVersion,
    /// Whether files can be read by path (a [`FileSchemaResolver`]).
    pub files: bool,
    /// [`VariableSnapshot::version`]: a resolved plan is never reused
    /// after a variable changed.
    pub variables: u64,
    /// [`AnalysisContext::wap_branch`]: it changes which version a table resolves to.
    pub wap_branch: Option<Arc<str>>,
    /// [`AnalysisContext::mode`]: a resolution authorized for metadata never serves a run.
    pub mode: AnalysisMode,
}

impl ContextFingerprint {
    /// A 128-bit digest of the fingerprint: XXH3-128 over an explicit,
    /// length-prefixed layout of every field.
    #[must_use]
    pub fn digest(&self) -> u128 {
        let mut b = Vec::new();
        let num = |b: &mut Vec<u8>, v: u64| b.extend_from_slice(&v.to_le_bytes());
        let text = |b: &mut Vec<u8>, s: &str| {
            b.extend_from_slice(&(s.len() as u64).to_le_bytes());
            b.extend_from_slice(s.as_bytes());
        };
        num(&mut b, self.profile.code().into());
        let c = self.conf;
        let flags = [
            c.case_sensitive,
            c.ansi,
            c.group_by_aliases,
            c.group_by_ordinal,
            c.order_by_ordinal,
            c.lateral_column_alias,
            c.decimal_precision_loss,
            c.map_key_dedup_last_win,
            c.legacy_java_charsets,
            c.legacy_coding_error_action,
            c.run_sql_on_files,
            c.timestamp_ntz,
            c.legacy_time_parser,
            self.files,
            c.allow_parameterless_count,
            c.allow_star_with_single_table_identifier_in_count,
            c.udf_parameter_shadows_function,
            c.legacy_negative_index_in_array_insert,
            c.time_type,
            c.legacy_interval,
            c.legacy_null_in_empty_list,
            c.concat_binary_as_string,
            c.elt_output_as_string,
            c.json_ignore_null_fields,
            c.legacy_percentile_disc,
            c.legacy_exists_in_count,
            c.legacy_scalar_count,
            c.scalar_single_join,
            c.legacy_group_by_non_equality,
            c.decorrelate_limit,
            c.decorrelate_offset,
            c.in_join_condition_as_join,
            c.legacy_count_bug,
            c.decorrelate_inner_query,
            c.char_varchar_as_string,
            c.timestamp_nanos_types,
            c.prioritize_ordinal_in_sort,
            c.optimize_one_row_subquery,
            c.insert_map_sort_in_distinct,
            c.allow_hash_on_map,
        ];
        num(
            &mut b,
            flags.iter().fold(0, |acc, f| acc << 1 | u64::from(*f)),
        );
        // The CTE precedence policy.
        num(
            &mut b,
            match c.cte_precedence {
                CtePrecedencePolicy::Corrected => 0,
                CtePrecedencePolicy::Legacy => 1,
                CtePrecedencePolicy::Exception => 2,
            },
        );
        // The default collation of the view being analysed.
        num(&mut b, u64::from(c.default_collation.id()));
        // The session zone: its id (or offset) is one input.
        match c.session_zone {
            Some(SessionZone::Fixed(v)) => {
                num(&mut b, 1);
                num(&mut b, u64::from(u32::from_ne_bytes(v.to_ne_bytes())));
            }
            Some(SessionZone::Region(r)) => {
                num(&mut b, 2);
                text(&mut b, &r.id);
            }
            None => num(&mut b, 0),
        }
        num(&mut b, self.current.len() as u64);
        self.current.iter().for_each(|p| text(&mut b, p));
        num(&mut b, self.catalogs);
        num(&mut b, self.catalog_epochs.len() as u64);
        for (name, epoch) in &self.catalog_epochs {
            text(&mut b, name);
            num(&mut b, *epoch);
        }
        num(&mut b, self.functions);
        num(&mut b, self.table_functions);
        match self.sql {
            None => num(&mut b, 0),
            Some(v) => {
                num(&mut b, 1);
                num(&mut b, v);
            }
        }
        text(&mut b, &self.principal);
        num(&mut b, self.policy.0);
        num(&mut b, self.variables);
        match &self.wap_branch {
            None => num(&mut b, 0),
            Some(branch) => {
                num(&mut b, 1);
                text(&mut b, branch);
            }
        }
        num(
            &mut b,
            match self.mode {
                AnalysisMode::Execute => 0,
                AnalysisMode::Metadata => 1,
            },
        );
        XxHash3_128::oneshot(&b)
    }
}

/// A securable a query reads, and the columns it references.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurableUse {
    /// The securable.
    pub securable: Securable,
    /// The privilege checked.
    pub privilege: Privilege,
    /// The columns referenced (catalog spelling).
    pub columns: BTreeSet<String>,
    /// Whether the securable itself is read besides `columns`: some read takes whole rows, or it is no table.
    pub whole: bool,
}

impl SecurableUse {
    /// What a policy is asked for this use. One that [decides columns](AccessPolicy::column_level) is asked `Select` on
    /// each column of a table, and on the table only for whole rows; any other on the securable.
    #[must_use]
    pub fn asked(&self, column_level: bool) -> Vec<Securable> {
        let columns = match &self.securable {
            Securable::Table(table) | Securable::View(table)
                if column_level && self.privilege == Privilege::Select =>
            {
                (self.columns.iter())
                    .map(|column| Securable::Column {
                        table: table.clone(),
                        column: column.clone(),
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        let itself = (self.whole || columns.is_empty()).then(|| self.securable.clone());
        itself.into_iter().chain(columns).collect()
    }
}

/// Where analysis time went (ADR 0037 §8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AnalysisTimings {
    /// Bind: metadata loads and policy checks.
    pub metadata: Duration,
    /// Resolve.
    pub resolve: Duration,
}

/// A resolved plan and what a cache, the policy layer and EXPLAIN need.
/// Equality ignores [`Self::timings`], [`Self::output_declared`], [`Self::output_comments`] and
/// [`Self::output_metadata`] (which follow from the plan, the catalog and `spark.sql.legacy.charVarcharAsString`, all in the fingerprint).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AnalyzedPlan {
    /// The resolved plan.
    pub plan: Plan,
    /// Its output columns.
    pub output: Vec<BoundColumn>,
    /// Per output column, the `CHAR(n)` / `VARCHAR(n)` string it was declared with (see `char_varchar`).
    pub output_declared: Vec<Option<String>>,
    /// Per output column, its comment (Spark's `comment` field metadata: it follows a column through bare-column
    /// aliases, `*`, joins, subqueries, set operations, grouping keys (also of `ROLLUP`/`CUBE`/`GROUPING SETS`)
    /// and CTE references; any other expression, a written cast included, has none). Known limit: a read of a
    /// permanent view gives its columns the comments of the columns under them, not the view's stored ones.
    pub output_comments: Vec<Option<String>>,
    /// Per output column, its field metadata: what `Column.alias(name, metadata=...)` or `DataFrame.withMetadata`
    /// gave it, else its comment. It follows a column as the comment does.
    pub output_metadata: Vec<krishiv_types::Metadata>,
    /// What was pinned per table and version read.
    pub pins: BTreeMap<PinKey, crate::Pin>,
    /// The securables read, in first-use order.
    pub securables: Vec<SecurableUse>,
    /// The tables and views of [`Self::securables`] the catalogs have. The others are names that were
    /// checked and led nowhere: a miss on the SQL path, another spelling, or a file path.
    pub found: BTreeSet<TableIdent>,
    /// The structural hash of the unresolved input.
    pub input_key: StructuralHash,
    /// The context inputs.
    pub context: ContextFingerprint,
    /// The query text, redacted, when the plan was SQL text.
    pub query_text: Option<RedactedSql>,
    /// Whether the plan reads files by path: it then depends on the
    /// files as listed, which [`Self::context`] does not capture.
    pub reads_files: bool,
    /// Stage timings.
    pub timings: AnalysisTimings,
    /// What Spark logs as warnings during analysis: hints it ignores.
    pub warnings: Vec<String>,
    /// Whether a partitioning hint asks for the output in one partition
    /// (`coalesce(1)`, `repartition(1)`): a write of this plan writes one file.
    pub single_partition: bool,
    /// The view side table: the views inlined before binding, located in [`Self::plan`] (filled by the
    /// session that inlines them; see [`views::ViewExpansion`]).
    pub views: Vec<views::ViewExpansion>,
    /// The base tables read through views, one entry per table and path of views (filled by the session, as
    /// [`Self::views`] is; see [`views::ViewRead`]). It names tables the caller may not be allowed to see:
    /// nothing prints it. A table read directly is in [`Self::securables`] only.
    pub view_reads: Vec<views::ViewRead>,
}

impl AnalyzedPlan {
    /// This analysis with `plan` in its plan's place (a cached subplan substituted, input files bound): what
    /// the query read, [`Self::view_reads`] included, stays what the analysis found.
    #[must_use]
    pub fn with_plan(self, plan: Plan) -> Self {
        Self { plan, ..self }
    }
}

impl PartialEq for AnalyzedPlan {
    fn eq(&self, other: &Self) -> bool {
        self.plan == other.plan
            && self.output == other.output
            && self.pins == other.pins
            && self.securables == other.securables
            && self.found == other.found
            && self.input_key == other.input_key
            && self.context == other.context
            && self.query_text == other.query_text
            && self.reads_files == other.reads_files
            && self.warnings == other.warnings
            && self.single_partition == other.single_partition
            && self.views == other.views
            && self.view_reads == other.view_reads
    }
}

impl Eq for AnalyzedPlan {}

/// An analysis error: a Spark error class and where in the plan it arose.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{error}")]
pub struct AnalysisError {
    /// The error.
    pub error: KrishivError,
    /// The node it refers to (a SQL span, a DataFrame `plan_id`).
    pub origin: Origin,
}

/// Spark's query context of an error.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum QueryContext {
    /// A span of SQL text.
    Sql {
        /// First byte.
        start: usize,
        /// Last byte (inclusive, as Spark reports it).
        stop: usize,
        /// The redacted text of the span.
        fragment: String,
    },
    /// A DataFrame operation, by the `plan_id` of the relation it built
    /// (the front end maps it to its call site).
    DataFrame {
        /// The relation's `plan_id`.
        plan_id: crate::PlanId,
    },
}

impl AnalysisError {
    pub(crate) fn new(error: impl Into<KrishivError>, origin: Origin) -> Self {
        Self {
            error: error.into(),
            origin,
        }
    }

    /// The query context: a span of `text` (the redacted query the
    /// error's spans index), else the DataFrame that raised it; `None` when
    /// the error has neither.
    #[must_use]
    pub fn query_context(&self, text: &RedactedSql) -> Option<QueryContext> {
        if let Some((_, span)) = self.origin.sql {
            let (start, end) = (span.start as usize, span.end as usize);
            return Some(QueryContext::Sql {
                start,
                stop: end.saturating_sub(1),
                fragment: text.fragment(start..end).to_owned(),
            });
        }
        self.origin
            .plan_id
            .map(|plan_id| QueryContext::DataFrame { plan_id })
    }
}

impl From<AnalysisError> for KrishivError {
    fn from(e: AnalysisError) -> Self {
        e.error
    }
}

impl fmt::Debug for AnalysisContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnalysisContext")
            .field("profile", &self.profile)
            .field("conf", &self.conf)
            .field("principal", &self.principal)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

/// `current_path()`: the SQL path as the comma-separated entries.
pub(crate) fn current_path(catalogs: &dyn CatalogResolver) -> String {
    catalogs
        .sql_path()
        .iter()
        .map(|e| krishiv_common::sql_path::render(e))
        .collect::<Vec<_>>()
        .join(",")
}

/// The fingerprint of `ctx`, with the epochs of the catalogs consulted.
pub(crate) fn fingerprint(
    ctx: &AnalysisContext,
    catalog_epochs: BTreeMap<String, u64>,
) -> ContextFingerprint {
    let mut current = vec![ctx.catalogs.current_catalog().to_owned()];
    current.extend(ctx.catalogs.current_namespace().iter().cloned());
    current.push(current_path(&*ctx.catalogs));
    ContextFingerprint {
        profile: ctx.profile,
        conf: ctx.conf,
        current,
        catalogs: ctx.catalogs.epoch(),
        catalog_epochs,
        functions: ctx.functions.version(),
        table_functions: ctx.table_functions.version(),
        sql: ctx.sql.as_ref().map(|f| f.fingerprint()),
        principal: ctx.principal.id(),
        policy: ctx.policy.version(),
        files: ctx.files.is_some(),
        variables: ctx.variables.version,
        wap_branch: ctx.wap_branch.clone(),
        mode: ctx.mode,
    }
}

/// Resolves plans.
pub trait Analyzer: Send + Sync {
    /// Resolves `plan` in `ctx`.
    fn analyze<'a>(
        &'a self,
        plan: &'a Plan,
        ctx: &'a AnalysisContext,
    ) -> BoxFuture<'a, Result<AnalyzedPlan, AnalysisError>>;
}

/// The analyzer of this module.
#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultAnalyzer;

impl Analyzer for DefaultAnalyzer {
    fn analyze<'a>(
        &'a self,
        plan: &'a Plan,
        ctx: &'a AnalysisContext,
    ) -> BoxFuture<'a, Result<AnalyzedPlan, AnalysisError>> {
        Box::pin(analyze_in_release(plan, ctx, None))
    }
}

/// An analyzer that keeps the resolution of the last plan it analysed and starts the next analysis from
/// it when that plan is the old one plus steps above it (design P3-T013a): a client that grows a plan
/// step by step and asks for its schema after each resends the whole tree every time. One per session;
/// results equal [`DefaultAnalyzer`]'s exactly, and Bind (metadata, versions, authorization) runs on every
/// call.
#[derive(Default)]
pub struct CachingAnalyzer {
    last: std::sync::Mutex<Option<Arc<prefix::PrefixEntry>>>,
    warm_starts: std::sync::atomic::AtomicU64,
}

impl fmt::Debug for CachingAnalyzer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachingAnalyzer").finish_non_exhaustive()
    }
}

impl CachingAnalyzer {
    /// An analyzer with nothing cached.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// How many analyses so far started from the kept prefix (for metrics and tests).
    #[must_use]
    pub fn warm_starts(&self) -> u64 {
        self.warm_starts.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Analyzer for CachingAnalyzer {
    fn analyze<'a>(
        &'a self,
        plan: &'a Plan,
        ctx: &'a AnalysisContext,
    ) -> BoxFuture<'a, Result<AnalyzedPlan, AnalysisError>> {
        Box::pin(analyze_in_release(
            plan,
            ctx,
            Some((&self.last, &self.warm_starts)),
        ))
    }
}

type PrefixSlot = std::sync::Mutex<Option<Arc<prefix::PrefixEntry>>>;

/// Whether a [`PlanNode::Sql`] sits directly under a [`PlanNode::WithCte`] anywhere in `root`.
fn holds_referenced_sql(root: &Arc<LogicalPlan>) -> bool {
    use crate::walk::{Node, visit_distinct};
    visit_distinct(Node::Plan(root), |n| match n {
        Node::Plan(p)
            if matches!(&p.node, PlanNode::WithCte { input, .. }
                if matches!(input.node, PlanNode::Sql { .. })) =>
        {
            std::ops::ControlFlow::Break(())
        }
        _ => std::ops::ControlFlow::Continue(()),
    })
    .is_break()
}

/// The statement's own SQL text in a plan: the input of the `WITH` at its root, or under the
/// one-input operators a client puts over it.
fn statement_text(root: &Arc<LogicalPlan>) -> Option<&Arc<LogicalPlan>> {
    let mut p = root;
    loop {
        p = match &p.node {
            PlanNode::WithCte { input, .. } if matches!(input.node, PlanNode::Sql { .. }) => {
                return Some(input);
            }
            PlanNode::Project { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Aggregate { input, .. }
            | PlanNode::SubqueryAlias { input, .. } => input,
            _ => return None,
        };
    }
}

/// `root` with the text of every [`PlanNode::Sql`] directly under a [`PlanNode::WithCte`] lowered
/// in place: `spark.sql("..{t}", t=df)`, Connect's `WithRelations`, whose definitions are the
/// DataFrames the text names. (SQL text elsewhere is lowered by Bind and resolved in the root's
/// scope, which sees no definition around it.)
fn referenced_sql(
    ctx: &AnalysisContext,
    root: &Arc<LogicalPlan>,
) -> Result<Arc<LogicalPlan>, AnalysisError> {
    // The text under the plan's own `WITH` is the statement's, source 0, whose spans error
    // contexts show. Any other takes a source of its own, counted down below the one that marks
    // DataFrame text (`u32::MAX`): Bind counts the plan's other SQL texts up.
    let statement = statement_text(root).map(Arc::as_ptr);
    let mut source = u32::MAX - 1;
    Arc::clone(root).transform_up(&mut |p: Arc<LogicalPlan>| {
        let PlanNode::WithCte { input, ctes } = &p.node else {
            return Ok(p);
        };
        let PlanNode::Sql { query, args } = &input.node else {
            return Ok(p);
        };
        let id = if statement == Some(Arc::as_ptr(input)) {
            0
        } else {
            source = source.saturating_sub(1);
            source
        };
        let lowered = bind::lower_sql(ctx, query, args, input.origin, crate::SourceId(id))?;
        // The SQL relation's `plan_id` names its query's columns (`df["id"]` on the result).
        let mut origin = lowered.origin;
        origin.plan_id = origin.plan_id.or(input.origin.plan_id);
        let input = Arc::new(LogicalPlan::new(lowered.node.clone()).with_origin(origin));
        let node = PlanNode::WithCte {
            input,
            ctes: ctes.clone(),
        };
        Ok(Arc::new(LogicalPlan::new(node).with_origin(p.origin)))
    })
}

/// `plan` with its `window(..)` and `session_window(..)` calls rewritten (`None`: it has none), and bound. A
/// key named by an alias or `ALL` over an input whose columns are not listed is taken for the select item;
/// the loaded tables then say whether the input has a column of that name, and the plan is rewritten and
/// bound again without the guess if it does. (SQL text is rewritten as Bind lowers it.)
async fn bind_windowed(
    plan: &Plan,
    ctx: &AnalysisContext,
    first_source: u32,
) -> Result<(Option<Plan>, bind::Bindings), AnalysisError> {
    let names = time_window::Names::of(&ctx.conf);
    let (root, guards) = time_window::rewrite_guarded(Arc::clone(plan.root()), names.optimistic())?;
    let windowed = if Arc::ptr_eq(&root, plan.root()) {
        None
    } else {
        Some(Plan::try_new(root).map_err(|e| AnalysisError::new(e, plan.root().origin))?)
    };
    let bindings = bind::bind(windowed.as_ref().unwrap_or(plan), ctx, first_source).await?;
    if !time_window::shadowed(&guards, &bindings, ctx.conf.case_sensitive) {
        return Ok((windowed, bindings));
    }
    drop(bindings);
    let root = time_window::rewrite(Arc::clone(plan.root()), names)?;
    let careful = if Arc::ptr_eq(&root, plan.root()) {
        None
    } else {
        Some(Plan::try_new(root).map_err(|e| AnalysisError::new(e, plan.root().origin))?)
    };
    let bindings = bind::bind(careful.as_ref().unwrap_or(plan), ctx, first_source).await?;
    Ok((careful, bindings))
}

/// [`analyze_with`], its errors worded as the profile's Spark release words them (the registry's
/// default view is 4.3's).
async fn analyze_in_release(
    plan: &Plan,
    ctx: &AnalysisContext,
    slot: Option<(&PrefixSlot, &std::sync::atomic::AtomicU64)>,
) -> Result<AnalyzedPlan, AnalysisError> {
    // Boxed: this future sits on the caller's stack, which tests make small.
    Box::pin(analyze_with(plan, ctx, slot))
        .await
        .map_err(|mut e| {
            if ctx.profile < SparkProfile::V4_0 {
                e.error = e.error.with_numeric_param_index();
            }
            if ctx.profile < SparkProfile::V4_3 {
                e.error = e
                    .error
                    .in_release(krishiv_common::error::SparkRelease::V4_2);
            }
            if ctx.profile < SparkProfile::V4_2 {
                e.error = e.error.without_search_path();
            }
            e
        })
}

async fn analyze_with(
    plan: &Plan,
    ctx: &AnalysisContext,
    slot: Option<(&PrefixSlot, &std::sync::atomic::AtomicU64)>,
) -> Result<AnalyzedPlan, AnalysisError> {
    let started = std::time::Instant::now();
    let policy = legacy::CtePolicy {
        precedence: ctx.conf.cte_precedence,
        case_sensitive: ctx.conf.case_sensitive,
    };
    let input = plan;
    // SQL text below a `WITH` that no text wrote: lowered here, so it reads those relations.
    let referencing;
    let plan = {
        let root = if holds_referenced_sql(plan.root()) {
            // The rewrite recurses over the plan, which may be as deep as plans get.
            on_big_stack(|| referenced_sql(ctx, plan.root())).unwrap_or_else(|| {
                Err(AnalysisError::new(
                    FailedToParseTooComplex {},
                    plan.root().origin,
                ))
            })?
        } else {
            Arc::clone(plan.root())
        };
        if Arc::ptr_eq(&root, plan.root()) {
            plan
        } else {
            referencing =
                Plan::try_new(root).map_err(|e| AnalysisError::new(e, plan.root().origin))?;
            &referencing
        }
    };
    if policy.precedence == CtePrecedencePolicy::Exception
        && let Some(conflict) = legacy::nested_conflict(plan.root(), policy)?
    {
        return Err(conflict);
    }
    let owned;
    let plan = if policy.precedence == CtePrecedencePolicy::Legacy {
        let inlined = legacy::eliminate(plan.root(), policy)
            .map_err(|e| AnalysisError::new(e, plan.root().origin))?;
        owned = Plan::try_new(inlined).map_err(|e| AnalysisError::new(e, plan.root().origin))?;
        &owned
    } else {
        plan
    };
    // The statement's text under a `WITH`, lowered above, has source 0.
    let first_source = u32::from(statement_text(input.root()).is_some());
    // Boxed with everything it holds: this future sits on the caller's stack, which tests make small.
    let (windowed, bindings) = Box::pin(bind_windowed(plan, ctx, first_source)).await?;
    let plan = windowed.as_ref().unwrap_or(plan);
    let metadata = started.elapsed();
    let resolving = std::time::Instant::now();
    let context = fingerprint(ctx, bindings.epochs.clone());
    let warm = slot
        .and_then(|(s, _)| s.lock().ok().and_then(|g| g.clone()))
        .filter(|e| e.fingerprint.as_ref() == Some(&context));
    let (
        root,
        output,
        mut securables,
        warnings,
        output_declared,
        output_comments,
        output_metadata,
        entry,
        warm_started,
        hinted,
        single_partition,
    ) = resolve::resolve(plan, ctx, &bindings, warm.as_deref(), slot.is_some())?;
    // What each table read reads, from the final plan (P3-T062 review B1).
    let reads = reads::column_reads(&root, &bindings, &hinted);
    for (used, read) in securables.iter_mut().zip(&reads) {
        used.columns.clone_from(&read.columns);
        used.whole = read.whole;
    }
    access::authorize_columns(
        ctx,
        &securables,
        &reads,
        &bindings.definer_only,
        |securable, column| written::wrote_column(&root, plan.root(), &bindings, securable, column),
        plan.root().origin,
    )
    .await?;
    let found = bindings.found();
    // What only a definer view's text reads is its owner's, not the principal's (P3-T062 §2.4).
    if !bindings.definer_only.is_empty() {
        securables = securables
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !bindings.definer_only.contains(i))
            .map(|(_, u)| u)
            .collect();
    }
    // What the analysis of the prefix this one started from already checked is not checked again.
    let mut verified = prefix::Verified::start(
        warm.as_deref()
            .filter(|_| warm_started)
            .and_then(|e| e.verified.as_ref()),
        ctx.conf.time_type,
    );
    let max_time_precision = if ctx.profile >= SparkProfile::V4_3 {
        krishiv_types::TypeGrammar::V4_3
    } else {
        krishiv_types::TypeGrammar::V4_2
    }
    .max_time_precision();
    unexecutable::check_known(
        &root,
        ctx.conf.time_type,
        max_time_precision,
        &mut verified.unexecutable,
    )?;
    input_file::check(plan.root(), &bindings, ctx)?;
    let resolved = Plan::try_new_known(Arc::clone(&root), &mut verified.heights)
        .map_err(|e| AnalysisError::new(e, plan.root().origin))?;
    verified.keep(root);
    if let Some((slot, starts)) = slot {
        if warm_started {
            starts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // Only a finished analysis is kept; any other leaves the slot as it was.
        if let Ok(mut g) = slot.lock() {
            *g = entry.map(|mut e| {
                e.fingerprint = Some(context.clone());
                e.verified = Some(verified);
                Arc::new(e)
            });
        }
    }
    let bind::Bindings {
        pins,
        epochs: _,
        query_text,
        reads_files,
        ..
    } = bindings;
    Ok(AnalyzedPlan {
        plan: resolved,
        output,
        output_declared,
        output_comments,
        output_metadata,
        pins,
        securables,
        found,
        input_key: input.structural_hash(),
        context,
        query_text,
        reads_files,
        timings: AnalysisTimings {
            metadata,
            resolve: resolving.elapsed(),
        },
        warnings,
        single_partition,
        views: Vec::new(),
        view_reads: Vec::new(),
    })
}
