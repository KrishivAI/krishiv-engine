// SPDX-License-Identifier: Apache-2.0
//! The expression evaluator: resolved IR expressions compiled once per plan
//! into trees of [`PhysExpr`] over the kernels, evaluated once per batch.
//!
//! # Semantics
//! - **Types** come from the analyzer: every operator's operands already
//!   have the types Spark coerces them to, and a function's result type is
//!   the one it resolved. A mismatch here is an engine bug
//!   (`INTERNAL_ERROR`), never a silent cast.
//! - **Overflow policy** (ADR 0023, P2-T021a): under ANSI, overflow and
//!   division by zero raise; in legacy mode integral `+ - * %` wrap as Java
//!   does (`JavaWrap`), decimal arithmetic and every `/` and `%` by zero
//!   return NULL (`NullOnOverflow` / `JavaWrap`). `Unchecked` is never used:
//!   it raises on a zero divisor where legacy Spark returns NULL.
//! - **Three-valued logic**: `AND`/`OR` follow Kleene's tables, comparisons
//!   with NULL are NULL, `<=>` is never NULL.
//! - **Laziness**: `CASE WHEN` evaluates a branch's condition only on the
//!   rows no earlier branch took, and its value only on the rows it takes,
//!   so a value that would fail (a division by zero under ANSI) fails only
//!   where Spark evaluates it.
//! - **Strings** are Spark's `STRING` carried as Arrow `Utf8View`; the
//!   string kernels take `Utf8`, so their inputs and outputs are converted
//!   at the boundary.

mod arith;
mod between;
mod cast;
#[cfg(test)]
mod compile_tests;
mod cond;
mod conjunction;
#[cfg(test)]
mod conjunction_tests;
mod cost;
mod field;
mod func;
pub(crate) use func::relabeled;
mod hof;
mod in_prefix;
mod interval;
pub(crate) mod logic;
mod narrow;
mod nested_cast;
#[cfg(test)]
mod short_circuit_tests;
mod strings;
mod variant_cast;
mod withheld;
mod withheld_source;

pub(crate) use cast::canonical_carrier;
pub(crate) use withheld::{compile_root, withhold};
pub(crate) use withheld_source::WithheldSource;

use krishiv_functions::scalar::BindOptions;
use krishiv_kernels::map::DedupPolicy;
use krishiv_kernels::string::CharsetOptions;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::{DataType as ArrowType, SchemaRef};
use krishiv_common::config::{
    ANSI_ENABLED, BINARY_OUTPUT_STYLE, Config, IO_TEXT_SECOND_OFFSETS, LEGACY_CODING_ERROR_ACTION,
    LEGACY_JAVA_CHARSETS, LEGACY_STATISTICAL_AGGREGATE, LEGACY_TIME_PARSER_POLICY,
    MAP_KEY_DEDUP_POLICY, SESSION_TIME_ZONE,
};
use krishiv_common::error::{KrishivError, KrishivUdfNotAvailable};
use krishiv_kernels::KernelCtx;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, ResolvedExpr,
    ResolvedFunction,
};
use krishiv_udf_sdk::UdfLibrary;

use super::build::{internal, unsupported};
use crate::error::Result;
use crate::operators::{Predicate, ScalarExpr};
use crate::physical::ExprEnv;

/// A value of an expression over one batch: a column, or one value for
/// every row (a literal, or an expression of literals only).
#[derive(Clone, Debug)]
pub(crate) enum Value {
    /// One value per row.
    Array(ArrayRef),
    /// One value for every row, as a one-row array.
    Scalar(ArrayRef),
}

impl Value {
    /// One value per row of a `rows`-row batch.
    pub(crate) fn into_array(self, rows: usize) -> Result<ArrayRef> {
        match self {
            Self::Array(a) => Ok(a),
            Self::Scalar(s) => broadcast(&s, rows),
        }
    }

    pub(crate) fn array(&self) -> &ArrayRef {
        match self {
            Self::Array(a) | Self::Scalar(a) => a,
        }
    }

    pub(crate) fn is_scalar(&self) -> bool {
        matches!(self, Self::Scalar(_))
    }
}

/// Repeats the one value of `s` `rows` times.
pub(crate) fn broadcast(s: &ArrayRef, rows: usize) -> Result<ArrayRef> {
    if s.is_null(0) {
        return Ok(new_null_array(s.data_type(), rows));
    }
    let zero = u32::try_from(rows)
        .map(|_| UInt32Array::from(vec![0_u32; rows]))
        .map_err(|_| internal("batch too large to broadcast a literal"))?;
    arrow_select::take::take(s.as_ref(), &zero, None).map_err(|e| internal(&e.to_string()))
}

/// `e` over the rows of `batch` selected by `mask`, as a column of every
/// row (NULL where not selected): `e` sees only the selected rows, so it
/// raises only for them. `partition` is the executing partition's index
/// (see [`PhysExpr::eval`]).
pub(crate) fn eval_where(
    e: &dyn PhysExpr,
    batch: &RecordBatch,
    mask: &arrow_buffer::BooleanBuffer,
    partition: u32,
) -> Result<ArrayRef> {
    let rows = batch.num_rows();
    let selected = mask.count_set_bits();
    if selected == 0 {
        return Ok(new_null_array(e.data_type(), rows));
    }
    let chosen = narrow::selected_rows(batch, mask, e.columns_read())?;
    eval_chosen(e, &chosen, mask, partition)
}

/// The rows of `batch` set in `mask`.
pub(crate) fn select_rows(
    batch: &RecordBatch,
    mask: &arrow_buffer::BooleanBuffer,
) -> Result<RecordBatch> {
    arrow_select::filter::filter_record_batch(batch, &BooleanArray::new(mask.clone(), None))
        .map_err(|err| internal(&err.to_string()))
}

/// `e` over `chosen`, the rows of a batch selected by `mask`, spread back
/// over the mask's rows (NULL where it is unset).
pub(crate) fn eval_chosen(
    e: &dyn PhysExpr,
    chosen: &RecordBatch,
    mask: &arrow_buffer::BooleanBuffer,
    partition: u32,
) -> Result<ArrayRef> {
    if chosen.num_rows() == 0 {
        return Ok(new_null_array(e.data_type(), mask.len()));
    }
    let values = e.eval(chosen, partition)?.into_array(chosen.num_rows())?;
    scatter(values.as_ref(), mask)
}

/// Spreads `values` (one per set bit of `mask`, in order) over `mask.len()`
/// rows, NULL where the mask is unset. One `take` with NULL indices: a
/// per-row `interleave` of the values and a NULL went through Arrow's generic
/// row-at-a-time `MutableArrayData` path for booleans, dominating filters with
/// a few `AND`ed predicates.
fn scatter(values: &dyn Array, mask: &arrow_buffer::BooleanBuffer) -> Result<ArrayRef> {
    if u32::try_from(mask.len()).is_err() {
        return Err(internal("batch too large to scatter a masked evaluation"));
    }
    // Unset rows point at row 0 (any in-bounds row; their index is NULL).
    // `next` counts set bits of a mask shorter than `u32::MAX`: no overflow.
    let mut next = 0_u32;
    let indices: Vec<u32> = mask
        .iter()
        .map(|on| {
            let at = if on { next } else { 0 };
            next += u32::from(on);
            at
        })
        .collect();
    if usize::try_from(next).ok() != Some(values.len()) {
        return Err(internal("a masked evaluation returned the wrong row count"));
    }
    let indices = UInt32Array::new(
        indices.into(),
        Some(arrow_buffer::NullBuffer::new(mask.clone())),
    );
    arrow_select::take::take(values, &indices, None).map_err(|err| internal(&err.to_string()))
}

/// A compiled expression.
pub(crate) trait PhysExpr: Send + Sync + fmt::Debug {
    /// The Arrow type of its values.
    fn data_type(&self) -> &ArrowType;
    /// Whether a value may be NULL.
    fn nullable(&self) -> bool;
    /// Its values over `batch` in the executing partition `partition`
    /// (Spark's partition index): a stateful function (`rand`, `uuid`,
    /// `monotonically_increasing_id`, ...) owns one value stream per
    /// partition, and this evaluates the next values of that stream. The
    /// same query runs each partition's stream from its start, so one
    /// partition's values never depend on another's rows.
    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value>;
    /// Whether its value is the same for every row and partition (a
    /// literal, or a cast of one): it reads no column and no state.
    fn is_constant(&self) -> bool {
        false
    }
    /// This expression with a row's own arithmetic overflow as NULL instead of
    /// an error, if it can do that without running again by row (`TryEval`).
    fn null_on_overflow(&self) -> Option<Arc<dyn PhysExpr>> {
        None
    }
    /// The input columns it reads, by index, when it is known to read no
    /// others: [`eval_where`] then copies only those (see [`narrow`]).
    fn columns_read(&self) -> Option<&[bool]> {
        None
    }
}

/// What every expression of one query is evaluated with.
#[derive(Debug, Clone)]
pub(crate) struct EvalEnv {
    /// `spark.sql.ansi.enabled`.
    pub(crate) ansi: bool,
    /// `spark.sql.legacy.statisticalAggregate`.
    pub(crate) legacy_statistical_aggregate: bool,
    /// The session time zone as a fixed offset in seconds, when it is one
    /// (`UTC`, `+hh:mm`); region zones need the tz database (P2-T021b).
    pub(crate) zone: Option<i32>,
    /// `spark.sql.session.timeZone` as configured, when it differs from what
    /// `zone` renders; see [`ExprEnv::zone_name`].
    pub(crate) zone_name: Option<Arc<str>>,
    /// The kernels' dispatch target.
    pub(crate) kernels: KernelCtx,
    /// The query's clock (microseconds since the epoch, UTC), read once at
    /// planning: `current_date` and `now()` see one instant per query.
    pub(crate) query_start_micros: i64,
    /// The session user (`current_user()`).
    pub(crate) user: Arc<str>,
    /// The session's UDFs, resolved by (name, version) at instantiation.
    /// Never plan data: the planner sets it from its context, and
    /// instantiation overwrites it from the worker.
    pub(crate) udfs: Option<Arc<UdfLibrary>>,
    /// `spark.sql.mapKeyDedupPolicy = LAST_WIN`: duplicate map keys keep
    /// the value inserted last. It travels in the plan (`ExprEnv`), so a
    /// worker instantiating a plan without the feature refuses it.
    pub(crate) map_key_dedup_last_win: bool,
    /// `spark.sql.legacy.javaCharsets`; plan data, like the dedup policy.
    pub(crate) legacy_java_charsets: bool,
    /// `spark.sql.legacy.codingErrorAction`; plan data, like the dedup policy.
    pub(crate) legacy_coding_error_action: bool,
    /// `spark.sql.legacy.timeParserPolicy = LEGACY`; plan data too.
    pub(crate) legacy_time_parser: bool,
    /// `spark.sql.legacy.timeParserPolicy = EXCEPTION`; plan data too.
    pub(crate) exception_time_parser: bool,
    /// `spark.sql.files.supportSecondOffsetFormat`; plan data too (the `second_offsets` codec
    /// feature, only when on and the plan calls `to_json`, `to_csv` or `to_xml`).
    pub(crate) second_offsets: bool,
    /// `spark.sql.binaryOutputStyle`; plan data too (the `binary_output_style` codec feature).
    pub(crate) binary_style: krishiv_kernels::binary_style::BinaryStyle,
    /// Counts the unseeded random binds of one plan instantiation (see
    /// [`BindOptions::seed_salt`](krishiv_functions::scalar::BindOptions::seed_salt)).
    pub(crate) seed_salt: Arc<AtomicU64>,
    /// Added to the partition index the random functions draw their stream
    /// for. Spark runs round `k` of a recursive CTE as a fresh plan whose
    /// seeded random streams start at partition `k - 1` (`rand(7)` gives
    /// the seed's first value in round 1, `rand(8)`'s in round 2, ...).
    pub(crate) partition_shift: u32,
    /// Whether the expression is inside a conditional, whose branches may not run: a constant
    /// that fails to evaluate there fails only if a row reaches it. Set while compiling, never
    /// plan data.
    pub(crate) lazy: bool,
}

impl EvalEnv {
    /// The session zone's rules: the fixed offset, else the region the
    /// plan's `zone_name` names in the bundled database.
    ///
    /// # Errors
    /// `INVALID_TIMEZONE` when the name is no zone id (the config validator
    /// checks only the syntax of `spark.sql.session.timeZone`).
    pub(crate) fn zone_rules(&self) -> Result<krishiv_kernels::datetime::ZoneRef> {
        use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
        match (self.zone, &self.zone_name) {
            (Some(off), _) => Ok(ZoneRef::Fixed(krishiv_kernels::cast::FixedOffset(off))),
            (None, Some(name)) => Ok(resolve_zone(name)?),
            (None, None) => Ok(ZoneRef::Fixed(krishiv_kernels::cast::FixedOffset(0))),
        }
    }

    pub(crate) fn new(config: &Config, user: Arc<str>) -> Self {
        let ansi = config
            .get(&ANSI_ENABLED)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let legacy_statistical_aggregate = config
            .get(&LEGACY_STATISTICAL_AGGREGATE)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(false);
        let configured_zone = config.get(&SESSION_TIME_ZONE).and_then(|v| v.as_str());
        let zone =
            configured_zone.and_then(|z| krishiv_kernels::cast::FixedOffset::parse(z).map(|o| o.0));
        let zone_name = configured_zone
            .filter(|z| *z != rendered_zone(zone))
            .map(Arc::from);
        let map_key_dedup_last_win = config
            .get(&MAP_KEY_DEDUP_POLICY)
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("LAST_WIN"));
        let flag = |entry| {
            config
                .get(entry)
                .and_then(krishiv_common::config::ConfigValue::as_bool)
                .unwrap_or(false)
        };
        let legacy_java_charsets = flag(&LEGACY_JAVA_CHARSETS);
        let legacy_coding_error_action = flag(&LEGACY_CODING_ERROR_ACTION);
        let time_parser = config
            .get(&LEGACY_TIME_PARSER_POLICY)
            .and_then(|v| v.as_str());
        let legacy_time_parser = time_parser.is_some_and(|s| s.eq_ignore_ascii_case("LEGACY"));
        let exception_time_parser =
            time_parser.is_some_and(|s| s.eq_ignore_ascii_case("EXCEPTION"));
        let second_offsets = config
            .get(&IO_TEXT_SECOND_OFFSETS)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let binary_style = config
            .get(&BINARY_OUTPUT_STYLE)
            .and_then(|v| v.as_str())
            .and_then(krishiv_kernels::binary_style::BinaryStyle::from_name)
            .unwrap_or_default();
        let query_start_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_micros()).ok())
            .unwrap_or_default();
        Self {
            ansi,
            legacy_statistical_aggregate,
            zone,
            zone_name,
            kernels: KernelCtx::new(),
            query_start_micros,
            user,
            udfs: None,
            map_key_dedup_last_win,
            legacy_java_charsets,
            legacy_coding_error_action,
            legacy_time_parser,
            exception_time_parser,
            second_offsets,
            binary_style,
            seed_salt: Arc::new(AtomicU64::new(0)),
            partition_shift: 0,
            lazy: false,
        }
    }

    /// The options a scalar function is bound with, but for the time zone and
    /// the random seed counter.
    pub(crate) fn plain_bind_options(&self) -> BindOptions {
        BindOptions::new()
            .with_ansi(self.ansi)
            .with_kernel(self.kernels)
            .with_query_start(self.query_start_micros)
            .with_map_key_dedup_policy(if self.map_key_dedup_last_win {
                DedupPolicy::LastWin
            } else {
                DedupPolicy::Exception
            })
            .with_charset_options(CharsetOptions {
                java_charsets: self.legacy_java_charsets,
                replace_malformed: self.legacy_coding_error_action,
            })
            .with_legacy_time_parser(self.legacy_time_parser)
            .with_exception_time_parser(self.exception_time_parser)
            .with_second_offsets(self.second_offsets)
            .with_binary_style(self.binary_style)
            .with_user(Arc::clone(&self.user))
    }

    /// Fixes the query start instant (see `PlanningContext::query_start_micros`).
    pub(crate) fn set_query_start_micros(&mut self, micros: i64) {
        self.query_start_micros = micros;
    }

    /// The environment a plan fixed, with this worker's kernels. UDFs are
    /// not plan data: instantiation sets them from the worker. Lambda
    /// variables match by stable identity, so no name-resolution flag is
    /// plan data. The map-key dedup policy is plan data.
    pub(crate) fn from_plan(env: &ExprEnv) -> Self {
        Self {
            ansi: env.ansi,
            legacy_statistical_aggregate: env.legacy_statistical_aggregate,
            zone: env.zone,
            zone_name: env.zone_name.clone(),
            kernels: KernelCtx::new().with_spark_version(
                env.spark_version
                    .as_deref()
                    .and_then(krishiv_kernels::SparkVersion::from_line)
                    // Absent: Spark 4.2, what plans written before the field ran.
                    .unwrap_or(krishiv_kernels::SparkVersion::V4_2),
            ),
            query_start_micros: env.query_start_micros,
            user: Arc::clone(&env.user),
            udfs: None,
            map_key_dedup_last_win: env.map_key_dedup_last_win,
            legacy_java_charsets: env.legacy_java_charsets,
            legacy_coding_error_action: env.legacy_coding_error_action,
            legacy_time_parser: env.legacy_time_parser,
            exception_time_parser: env.exception_time_parser,
            second_offsets: !env.no_second_offsets,
            binary_style: env
                .binary_output_style
                .as_deref()
                .and_then(krishiv_kernels::binary_style::BinaryStyle::from_name)
                .unwrap_or_default(),
            seed_salt: Arc::new(AtomicU64::new(0)),
            partition_shift: 0,
            lazy: false,
        }
    }

    /// The environment as plan data.
    pub(crate) fn to_plan(&self) -> ExprEnv {
        ExprEnv {
            ansi: self.ansi,
            legacy_statistical_aggregate: self.legacy_statistical_aggregate,
            zone: self.zone,
            zone_name: self.zone_name.clone(),
            query_start_micros: self.query_start_micros,
            user: Arc::clone(&self.user),
            map_key_dedup_last_win: self.map_key_dedup_last_win,
            legacy_java_charsets: self.legacy_java_charsets,
            legacy_coding_error_action: self.legacy_coding_error_action,
            legacy_time_parser: self.legacy_time_parser,
            exception_time_parser: self.exception_time_parser,
            no_second_offsets: !self.second_offsets,
            // An unset style and an explicit `HEX_DISCRETE` print alike: only a different style
            // is plan data, so older plans encode as before.
            binary_output_style: (self.binary_style
                != krishiv_kernels::binary_style::BinaryStyle::default())
            .then(|| Arc::from(self.binary_style.name())),
            // Likewise only a version other than 4.2 (what an absent field means) is plan data.
            spark_version: (self.kernels.spark_version() != krishiv_kernels::SparkVersion::V4_2)
                .then(|| Arc::from(self.kernels.spark_version().line())),
        }
    }
}

/// The name a session zone has when the plan carries none: `UTC`, or the
/// offset as `+05:30`. A region zone is the UTC fallback here.
pub(crate) fn rendered_zone(zone: Option<i32>) -> String {
    match zone {
        None | Some(0) => "UTC".to_owned(),
        Some(offset) => {
            let (sign, abs) = if offset < 0 {
                ("-", offset.unsigned_abs())
            } else {
                ("+", offset.unsigned_abs())
            };
            format!("{sign}{:02}:{:02}", abs / 3600, abs / 60 % 60)
        }
    }
}

/// The input an expression is compiled against.
#[derive(Clone, Copy)]
pub(crate) struct Input<'a> {
    /// The attribute id of each input column.
    pub(crate) layout: &'a [AttrId],
    /// The input batches' schema.
    pub(crate) schema: &'a SchemaRef,
    pub(crate) env: &'a EvalEnv,
    /// The values of the uncorrelated subqueries, by the attribute
    /// expressions read them as (`SubqueryId::attr`).
    pub(crate) subqueries: &'a [(AttrId, Arc<dyn PhysExpr>)],
}

/// A column of `input`'s batch: the layout position's field. A lambda
/// variable reads such a column of the flattened batch the higher-order
/// call compiled around the body (see `hof`).
fn column(input: Input<'_>, c: &BoundColumn) -> Result<Arc<dyn PhysExpr>> {
    let index = input
        .layout
        .iter()
        .position(|a| *a == c.id)
        .ok_or_else(|| internal(&format!("attribute #{} is not an input column", c.id.0)))?;
    let field = input.schema.field(index);
    // The expression-input guard (design P3-T075 §5): a vector carrier is read as the plain list every kernel and
    // function was written against. Plain column items of a projection never come through here, so they keep it.
    let data_type =
        match field.data_type() {
            // The engine's plain list: field `element`, with the carrier's own element nullability (a vector of
            // non-null elements is `array<float>` with `containsNull = false`, as a plain list of it is).
            ArrowType::FixedSizeList(item, _) => ArrowType::List(Arc::new(
                arrow_schema::Field::new("element", item.data_type().clone(), item.is_nullable()),
            )),
            other => other.clone(),
        };
    Ok(Arc::new(Column {
        index,
        data_type,
        nullable: field.is_nullable(),
    }))
}

/// Compiles `e` over `input`. An expression that can raise at run time and
/// came from SQL text carries its span (see [`Sited`]).
pub(crate) fn compile(e: &Expr, input: Input<'_>) -> Result<Arc<dyn PhysExpr>> {
    let compiled = compile_node(e, input)?;
    // A cast the analyzer inserted (implicit coercion) has its operand's span:
    // Spark reports the expression it serves, so the enclosing site applies.
    let implicit_cast =
        matches!(&e.node, ExprNode::Cast { expr, .. } if expr.origin.sql == e.origin.sql);
    // Spark gives no context to `try_*` functions' errors or to `split_part`'s
    // (`try_element_at.sql.out`, `string-functions.sql.out`).
    let context_free = matches!(
        &e.node,
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if matches!(&f.id, FunctionId::Registry { name, .. }
                if name.starts_with("try_") || name == "split_part")
    ) || (!input.env.ansi && no_context_without_ansi(e));
    let can_raise = !implicit_cast
        && matches!(
            &e.node,
            ExprNode::Cast { .. } | ExprNode::Resolved(ResolvedExpr::Function(_))
        );
    if context_free && can_raise {
        // The error keeps no context even when an enclosing call would give one
        // (`abs(try_element_at(array(1, 2, 3), 0))`): the innermost site wins, and
        // a site of no statement's text renders as none.
        return Ok(Arc::new(Sited {
            inner: compiled,
            site: krishiv_common::error::ErrorSite {
                source: NO_CONTEXT_SOURCE,
                start: 0,
                end: 0,
            },
        }));
    }
    Ok(match e.origin.sql {
        Some((source, span)) if can_raise => Arc::new(Sited {
            inner: compiled,
            site: krishiv_common::error::ErrorSite {
                source: source.0,
                start: span.start,
                end: span.end,
            },
        }),
        _ => compiled,
    })
}

/// Whether Spark 4.2.0 gives the errors of `e` no `queryContext` when `spark.sql.ansi.enabled` is
/// off, though it does with it on: a cast's range errors and `element_at`'s zero index
/// (`results/nonansi/cast.sql.out`, `array.sql.out`).
fn no_context_without_ansi(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Cast { .. } => true,
        ExprNode::Resolved(ResolvedExpr::Function(f)) => {
            matches!(&f.id, FunctionId::Registry { name, .. } if name == "element_at")
        }
        _ => false,
    }
}

/// The source of the site a context-free expression marks its errors with: no
/// statement's text has it, so the session renders no context for it.
const NO_CONTEXT_SOURCE: u32 = u32::MAX;

/// An expression that can raise, with the span of SQL text it came from: its
/// error is marked with that site (the innermost expression's wins), and the
/// session renders the span as Spark's `== SQL ==` context. The Ok path is the
/// inner expression's; no text enters the plan.
struct Sited {
    inner: Arc<dyn PhysExpr>,
    site: krishiv_common::error::ErrorSite,
}

impl fmt::Debug for Sited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl PhysExpr for Sited {
    fn data_type(&self) -> &ArrowType {
        self.inner.data_type()
    }
    fn nullable(&self) -> bool {
        self.inner.nullable()
    }
    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        self.inner.eval(batch, partition).map_err(|e| {
            if has_spark_context(e.error_class().name()) {
                e.with_pending_site(self.site)
            } else {
                e
            }
        })
    }
    fn is_constant(&self) -> bool {
        self.inner.is_constant()
    }
    fn null_on_overflow(&self) -> Option<Arc<dyn PhysExpr>> {
        self.inner.null_on_overflow()
    }
}

/// Whether Spark 4.2.0 gives an error of this class a `queryContext`. Only the classes its
/// expressions raise through `SupportQueryContext` do; others (`CAST_OVERFLOW`,
/// `CANNOT_PARSE_TIMESTAMP`, `USER_RAISED_EXCEPTION`, `INVALID_PARAMETER_VALUE.*`, ...)
/// carry none, and adding one would diverge from Spark (ADR 0008).
fn has_spark_context(class: &str) -> bool {
    matches!(
        class,
        "CAST_INVALID_INPUT"
            | "ARITHMETIC_OVERFLOW"
            | "NUMERIC_VALUE_OUT_OF_RANGE"
            | "DIVIDE_BY_ZERO"
            | "REMAINDER_BY_ZERO"
            | "INVALID_INDEX_OF_ZERO"
            | "MAP_KEY_DOES_NOT_EXIST"
    ) || class.starts_with("INVALID_ARRAY_INDEX")
        || class == "INTERVAL_DIVIDED_BY_ZERO"
        || class.starts_with("NUMERIC_VALUE_OUT_OF_RANGE")
}

fn compile_node(e: &Expr, input: Input<'_>) -> Result<Arc<dyn PhysExpr>> {
    match &e.node {
        ExprNode::Literal(l) => Ok(Arc::new(Lit::new(l)?)),
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            if let Some((_, v)) = input.subqueries.iter().find(|(a, _)| *a == c.id) {
                return Ok(Arc::clone(v));
            }
            column(input, c)
        }
        // A lambda variable: a column of the flattened batch the
        // higher-order call compiled around the body (see `hof`).
        ExprNode::Resolved(ResolvedExpr::LambdaVar(c)) => column(input, c),
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => compile(expr, input),
        // A SQL function body created under the other ANSI mode (T184): everything below
        // reads the mode through the environment it is compiled with.
        ExprNode::Resolved(ResolvedExpr::EvalMode { ansi, expr, .. }) => {
            let env = EvalEnv {
                ansi: *ansi,
                ..input.env.clone()
            };
            compile(expr, Input { env: &env, ..input })
        }
        ExprNode::Resolved(ResolvedExpr::Field {
            base,
            ordinal,
            data_type,
            nullable,
            ..
        }) => field::compile(
            compile(base, input)?,
            *ordinal,
            &data_type.to_arrow(),
            *nullable,
        ),
        ExprNode::Cast { expr, to, mode } => match expr.interval_type() {
            Some(from) if *to == krishiv_types::DataType::String => {
                Ok(cast::interval_to_string(compile(expr, input)?, from))
            }
            from if cast::is_interval_cast(from.as_ref(), to) => {
                cast::interval_cast(compile(expr, input)?, from, to, *mode)
            }
            _ => {
                let mut child = compile(expr, input)?;
                if let Some(part) = expr
                    .nested_interval_type()
                    .and_then(|from| nested_cast::rendered_part(&from, to))
                {
                    child = nested_cast::interval_leaves(child, part);
                }
                if variant_cast::is_variant_cast(child.data_type(), to) {
                    return variant_cast::compile(child, to, *mode, input.env);
                }
                let forced = expr
                    .resolved_type()
                    .map(|from| krishiv_plan::analyzer::cast_may_yield_null(&from, to, *mode));
                Ok(nested_cast::narrowed(
                    cast::compile(child, to, *mode, forced, input)?,
                    to,
                ))
            }
        },
        ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Scalar => {
            if let FunctionId::Registry { name, .. } = &f.id
                && hof::is_supported(name)
            {
                return hof::compile(name, f, input, e);
            }
            if f.id == FunctionId::Builtin(Builtin::And) && f.args.len() == 2 {
                return conjunction_of(f, input);
            }
            // Spark's constant folding lets no operand of a conditional fail the query, the first
            // included (`ConstantFolding`, v4.2.0).
            let conditional = match &f.id {
                FunctionId::Builtin(b) => *b == Builtin::When,
                FunctionId::Registry { name, .. } => matches!(name.as_str(), "coalesce" | "nanvl"),
                _ => false,
            };
            let branch_env = (conditional && !input.env.lazy).then(|| EvalEnv {
                lazy: true,
                ..input.env.clone()
            });
            let operand = Input {
                env: branch_env.as_ref().unwrap_or(input.env),
                ..input
            };
            let mut args = f
                .args
                .iter()
                .map(|a| compile(a, operand))
                .collect::<Result<Vec<_>>>()?;
            // These write an interval as its string, which takes its fields.
            if let FunctionId::Registry { name, .. } = &f.id
                && matches!(name.as_str(), "to_json" | "to_csv")
                && let (Some(first), Some(from)) = (
                    args.first_mut(),
                    f.args.first().and_then(|a| a.nested_interval_type()),
                )
            {
                let from = if name == "to_json" {
                    nested_cast::without_key_intervals(&from)
                } else {
                    from
                };
                *first = nested_cast::interval_leaves(Arc::clone(first), from);
            }
            // Spark's `StringLocate.eval` reads `start` first and returns 0 at a NULL one without
            // evaluating `substr` or `str` (an ANSI error there never shows). The constant is
            // evaluated once here (a start that fails to evaluate keeps the per-row path).
            if let FunctionId::Registry { name, .. } = &f.id
                && name == "locate"
                && let Some(start) = args.get(2)
                && start.is_constant()
                && start
                    .eval(
                        &RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
                        0,
                    )
                    .ok()
                    .is_some_and(|v| matches!(v, Value::Scalar(s) if s.len() == 1 && s.logical_null_count() == 1))
            {
                return Ok(Arc::new(Lit {
                    value: Arc::new(arrow_array::Int32Array::from(vec![0])),
                }));
            }
            // Evaluated once, the operator then sees its arguments as the
            // columns of a batch of their values.
            let order = argument_order(f, &args, input.env.ansi);
            // `IN` keeps its list: only its value is evaluated outside it, once, and the operator
            // reads it as a column appended to the input (`logic::where_value_set`).
            let held = match order {
                Some(Order::ValueFirst) => args.first_mut().map(|value| {
                    let held = Arc::clone(value);
                    *value = Arc::new(Column {
                        index: input.schema.fields().len(),
                        data_type: held.data_type().clone(),
                        nullable: held.nullable(),
                    });
                    vec![held]
                }),
                order => order.map(|order| placeholders(&mut args, order)),
            };
            // An argument held back runs over a copy of the rows left to it: only the columns it reads.
            let held = held.map(|held| {
                held.into_iter()
                    .zip(&f.args)
                    .map(|(arg, ir)| narrow::operand(ir, input, arg))
                    .collect::<Vec<_>>()
            });
            let built = match &f.id {
                FunctionId::Builtin(b) => builtin(*b, f, args, input, e),
                FunctionId::Registry { name, .. } => {
                    if name == "coalesce" {
                        cond::coalesce(f, args, input.env)
                    } else if name == "nullif" || name == "nullifzero" {
                        cond::null_if(f, args, input)
                    } else if name == "nanvl" {
                        cond::nan_vl(f, args, input)
                    } else {
                        func::compile(name, f, args, input, e)
                    }
                }
                FunctionId::Udf { name, version } => {
                    let udf = input
                        .env
                        .udfs
                        .as_ref()
                        .and_then(|lib| lib.get_versioned(name, *version))
                        .ok_or_else(|| {
                            KrishivError::from(KrishivUdfNotAvailable {
                                name: name.clone(),
                                version: version.to_string(),
                            })
                        })?;
                    func::compile_udf(&udf, f, args, input, e)
                }
                _ => Err(unsupported_expr(e)),
            };
            let Some((order, held)) = order.zip(held) else {
                return built;
            };
            built.and_then(|op| match order {
                Order::DivisorFirst { ansi } => {
                    let [l, r] = <[_; 2]>::try_from(held).map_err(|_| arity())?;
                    Ok(logic::right_then_left(l, r, op, ansi))
                }
                Order::LeftToRight => Ok(logic::in_order(held, op)),
                Order::ValueFirst => {
                    let [value] = <[_; 1]>::try_from(held).map_err(|_| arity())?;
                    Ok(logic::where_value_set(value, op, input.schema))
                }
            })
        }
        // Evaluated only as a whole physical `Project` item, with that
        // operator's reservation (`project_node_op`): anywhere else a rule
        // missed a placement guard (design F-C2b).
        ExprNode::Resolved(ResolvedExpr::FinalizeState { .. }) => {
            Err(internal("a FinalizeState outside a Project item"))
        }
        // Includes subqueries: the planner replaces those it runs by
        // columns ([`Input::subqueries`]).
        _ => Err(unsupported_expr(e)),
    }
}

/// The order in which an operator's arguments are evaluated, where it shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    /// Each argument only where the earlier ones are not NULL
    /// ([`logic::in_order`]).
    LeftToRight,
    /// `IN`: the list only where the value is not NULL.
    ValueFirst,
    /// The divisor, then the left value where Spark reaches it
    /// ([`logic::right_then_left`]); `ansi` unset also skips it for a zero divisor.
    DivisorFirst { ansi: bool },
}

/// `None` where the order cannot show: no argument that may raise follows one
/// that may be NULL (for a divisor, the left value cannot raise), or all are
/// constants (a divisor still goes first then).
fn argument_order(f: &ResolvedFunction, args: &[Arc<dyn PhysExpr>], ansi: bool) -> Option<Order> {
    if args.len() < 2 || args.len() != f.args.len() {
        return None;
    }
    if let Some(order) = divisor_first(f, args, ansi) {
        let left_ir = f.args.first()?;
        return (krishiv_plan::is_deterministic(left_ir) && krishiv_plan::may_raise(left_ir, ansi))
            .then_some(order);
    }
    // Constants stay constants (`is_constant`): `aes_encrypt` folds constant arguments to one IV.
    if args.iter().all(|a| a.is_constant()) {
        return None;
    }
    let order = ordered(f, args)?;
    // The first argument that may stop the later ones, and one after it that may raise.
    let stop = args.iter().position(|a| a.nullable())?;
    if order == Order::ValueFirst && stop != 0 {
        return None;
    }
    let raises = f
        .args
        .iter()
        .skip(stop + 1)
        .any(|a| krishiv_plan::may_raise(a, ansi));
    // Splitting evaluates the later arguments up to the stopping one over their own rows, so those
    // must be deterministic; the first is evaluated over the whole batch, as it would be unsplit
    // (a nondeterministic first argument keeps its stream, CodeRabbit on #1128).
    let deterministic = f
        .args
        .iter()
        .take(stop + 1)
        .skip(1)
        .all(|a| krishiv_plan::is_deterministic(a));
    (raises && deterministic).then_some(order)
}

/// Spark's null-intolerant expressions that return NULL at the first NULL
/// argument without evaluating the later ones (each run on Spark 4.3.0).
fn ordered(f: &ResolvedFunction, args: &[Arc<dyn PhysExpr>]) -> Option<Order> {
    let ordered = match &f.id {
        // `interval / number` is Spark's `DivideYMInterval`/`DivideDTInterval`, a plain `BinaryExpression`
        // (left first), not a `DivModLike`.
        FunctionId::Builtin(Builtin::Divide) => has_interval_left(args),
        FunctionId::Builtin(Builtin::In) => return Some(Order::ValueFirst),
        FunctionId::Builtin(b) => matches!(
            b,
            Builtin::Eq
                | Builtin::Lt
                | Builtin::LtEq
                | Builtin::Gt
                | Builtin::GtEq
                | Builtin::Add
                | Builtin::Subtract
                | Builtin::Multiply
                | Builtin::Like
                | Builtin::ILike
                | Builtin::RLike
                | Builtin::Concat
                | Builtin::DateAddInterval
                | Builtin::TimestampAddInterval
                | Builtin::TimestampAddYmInterval
                | Builtin::DateAddYmInterval
                | Builtin::CalendarAdd
                | Builtin::CalendarSubtract
        ),
        FunctionId::Registry { name, .. } => {
            // Not `concat_ws`, `greatest` and `least` (they skip NULLs).
            // `locate(substr, str, start)` evaluates its start first: in order only when that is a constant.
            (name == "locate" && args.get(2).is_none_or(|start| start.is_constant()))
                || matches!(
                    name.as_str(),
                    "nullif"
                        | "date_add"
                        | "date_sub"
                        | "power"
                        | "pow"
                        | "atan2"
                        | "hypot"
                        | "log"
                        | "&"
                        | "|"
                        | "^"
                        | "<<"
                        | ">>"
                        | ">>>"
                        | "shiftleft"
                        | "shiftright"
                        | "shiftrightunsigned"
                        | "instr"
                        | "contains"
                        | "startswith"
                        | "endswith"
                        | "add_months"
                        | "datediff"
                        | "date_diff"
                        | "try_add"
                        | "try_subtract"
                        | "try_multiply"
                        | "substring"
                        | "substr"
                        | "substring_index"
                        | "left"
                        | "right"
                        | "lpad"
                        | "rpad"
                        | "repeat"
                        | "split"
                        | "split_part"
                        | "replace"
                        | "translate"
                        | "overlay"
                        | "regexp_replace"
                        | "like"
                        | "ilike"
                        | "rlike"
                        | "regexp"
                        | "regexp_like"
                        | "find_in_set"
                        | "levenshtein"
                        | "format_number"
                        | "conv"
                        | "width_bucket"
                        | "sequence"
                        | "slice"
                        | "element_at"
                        | "array_contains"
                        | "array_position"
                        | "array_remove"
                        | "array_append"
                        | "make_date"
                        | "make_interval"
                        | "make_timestamp"
                        | "months_between"
                        | "next_day"
                        | "trunc"
                        | "date_trunc"
                        | "date_format"
                        | "from_unixtime"
                        | "to_date"
                )
        }
        _ => false,
    };
    ordered.then_some(Order::LeftToRight)
}

/// Replaces each argument that is not a constant by the column of its value,
/// and gives back the arguments themselves.
fn placeholders(args: &mut [Arc<dyn PhysExpr>], order: Order) -> Vec<Arc<dyn PhysExpr>> {
    let divisor_first = matches!(order, Order::DivisorFirst { .. });
    args.iter_mut()
        .enumerate()
        .map(|(index, arg)| {
            let held = Arc::clone(arg);
            // A divisor that goes first replaces both operands.
            if divisor_first || !held.is_constant() {
                *arg = Arc::new(Column {
                    index,
                    data_type: held.data_type().clone(),
                    // The first argument keeps its own nullability unless a divisor that goes first
                    // leaves NULLs in it where it is skipped.
                    nullable: index > 0 || divisor_first || held.nullable(),
                });
            }
            held
        })
        .collect()
}

/// Whether the left operand of a binary operator is an interval (a year-month or day-time carrier).
fn has_interval_left(args: &[Arc<dyn PhysExpr>]) -> bool {
    matches!(
        args.first().map(|a| a.data_type()),
        Some(ArrowType::Interval(_) | ArrowType::Duration(_))
    )
}

/// Spark's `DivModLike.eval` (`/`, `%`, `mod`, `div`, `pmod`, `try_divide`, `try_mod`) evaluates the divisor first
/// and the left operand only where the divisor is set (and, outside ANSI mode or in a `try_` form, not zero): an
/// error in the left operand on the other rows never surfaces (see [`logic::right_then_left`]).
///
/// Known divergence: this is the interpreted `eval`, which Spark runs only when it folds constants. Its generated
/// code (the default) checks a zero divisor *before* the left operand when both operands are non-nullable and ANSI
/// is on (`DivModLike.doGenCode`), so `(coalesce(a, 0L) + 1L) div coalesce(z, 0L)` raises the division by zero
/// where this raises the left's error first. Not matched (it needs Spark's nullability in the IR); recorded in
/// `ops/queue-sonnet.md`.
fn divisor_first(f: &ResolvedFunction, args: &[Arc<dyn PhysExpr>], ansi: bool) -> Option<Order> {
    if args.len() != 2 {
        return None;
    }
    let ansi = match &f.id {
        FunctionId::Builtin(Builtin::Divide) => (!has_interval_left(args)).then_some(ansi),
        FunctionId::Builtin(Builtin::Remainder | Builtin::IntegralDivide) => Some(ansi),
        FunctionId::Registry { name, .. } => match name.as_str() {
            "pmod" | "mod" => Some(ansi),
            "try_divide" | "try_mod" if !has_interval_left(args) => Some(false),
            _ => None,
        },
        _ => None,
    }?;
    Some(Order::DivisorFirst { ansi })
}

/// The `ansiEnabled` a calendar operator takes as its last argument.
fn exact_flag(f: &ResolvedFunction) -> Result<bool> {
    match f.args.last().map(|a| &a.node) {
        Some(ExprNode::Literal(Literal::Boolean(v))) => Ok(*v),
        _ => Err(unsupported("a calendar operator without its mode")),
    }
}

fn builtin(
    b: Builtin,
    f: &ResolvedFunction,
    mut args: Vec<Arc<dyn PhysExpr>>,
    input: Input<'_>,
    e: &Expr,
) -> Result<Arc<dyn PhysExpr>> {
    let out = f.data_type.to_arrow();
    let env = input.env;
    Ok(match (b, args.len()) {
        (Builtin::And | Builtin::Or, 2) => {
            let mut r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            if let Some(right_ir) = f.args.get(1) {
                r = narrow::operand(right_ir, input, r);
            }
            let r_never_raises = runs_anywhere(f, 1, env.ansi);
            let r_costly = f.args.get(1).is_some_and(|a| cost::costly(a));
            logic::and_or(b == Builtin::And, l, r, r_never_raises, r_costly)
        }
        (Builtin::Not, 1) => logic::not(args.pop().ok_or_else(arity)?),
        (Builtin::IsNull | Builtin::IsNotNull, 1) => {
            logic::is_null(b == Builtin::IsNull, args.pop().ok_or_else(arity)?)
        }
        (
            Builtin::Eq
            | Builtin::EqNullSafe
            | Builtin::Lt
            | Builtin::LtEq
            | Builtin::Gt
            | Builtin::GtEq,
            2,
        ) => {
            let r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            logic::compare(b, l, r, env)?
        }
        (
            Builtin::Add
            | Builtin::Subtract
            | Builtin::Multiply
            | Builtin::Divide
            | Builtin::Remainder,
            2,
        ) => {
            let r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            if interval::is_ansi(l.data_type()) {
                interval::binary(b, l, r, out, f.nullable, env)?
            } else {
                arith::binary(b, l, r, out, f.nullable, env)?
            }
        }
        (
            Builtin::DateAddYmInterval
            | Builtin::TimestampAddYmInterval
            | Builtin::TimestampAddInterval
            | Builtin::SubtractDates
            | Builtin::SubtractTimestamps,
            2,
        ) => {
            let r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            interval::binary(b, l, r, out, f.nullable, env)?
        }
        (
            Builtin::DateAddInterval
            | Builtin::MultiplyInterval
            | Builtin::DivideInterval
            | Builtin::CalendarAdd
            | Builtin::CalendarSubtract,
            3,
        ) => {
            let exact = exact_flag(f)?;
            args.pop();
            let r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            interval::calendar_binary(b, l, r, out, f.nullable, exact, env)?
        }
        (Builtin::CalendarNegate, 2) => {
            let exact = exact_flag(f)?;
            args.pop();
            interval::calendar_negate(args.pop().ok_or_else(arity)?, exact)
        }
        (Builtin::ExtractAnsiIntervalDays, 1) => interval::unary(b, args.pop().ok_or_else(arity)?),
        (Builtin::TryEval, 1) => interval::try_eval(args.pop().ok_or_else(arity)?, f.deterministic),
        (Builtin::IntegralDivide, 2) => {
            let r = args.pop().ok_or_else(arity)?;
            let l = args.pop().ok_or_else(arity)?;
            arith::integral_divide(l, r, env)?
        }
        (Builtin::Negative, 1) => {
            let e = args.pop().ok_or_else(arity)?;
            if interval::is_ansi(e.data_type()) {
                interval::unary(b, e)
            } else {
                arith::negative(e, env)?
            }
        }
        (Builtin::In, n) if n >= 2 => match in_prefix::in_prefix(f, &args, input)? {
            Some(prefix) => prefix,
            None => cond::in_list(args, env)?,
        },
        (Builtin::Between, 3) => {
            let hi = args.pop().ok_or_else(arity)?;
            let lo = args.pop().ok_or_else(arity)?;
            let v = args.pop().ok_or_else(arity)?;
            let never_raises = [runs_anywhere(f, 1, env.ansi), runs_anywhere(f, 2, env.ansi)];
            between::between(v, lo, hi, never_raises, env)?
        }
        (Builtin::Like, 2 | 3) => strings::like(args)?,
        // `rlike(a, b)` is Spark's `RLike(a, b)`: the `regexp_like` kernel
        // over the same arguments, reporting Spark's `rlike` name.
        (Builtin::RLike, 2) => func::compile("rlike", f, args, input, e)?,
        (Builtin::When, n) if n >= 2 => {
            let whole = f
                .args
                .iter()
                .all(|a| krishiv_plan::runs_on_any_row(a, env.ansi));
            cond::when(args, out, env, whole)?
        }
        (Builtin::Concat, _) => strings::concat(args, f.nullable)?,
        _ => {
            return Err(unsupported(&format!(
                "the operator {} with {} arguments in physical plans",
                b.name(),
                args.len()
            )));
        }
    })
}

/// A chain of `AND`s as one [`conjunction::conjunction`] of its conjuncts, in written order.
fn conjunction_of(f: &ResolvedFunction, input: Input<'_>) -> Result<Arc<dyn PhysExpr>> {
    fn flatten<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Function(f))
                if f.kind == FunctionKind::Scalar
                    && f.id == FunctionId::Builtin(Builtin::And)
                    && f.args.len() == 2 =>
            {
                f.args.iter().for_each(|a| flatten(a, out));
            }
            _ => out.push(e),
        }
    }
    let mut conjuncts = Vec::new();
    f.args.iter().for_each(|a| flatten(a, &mut conjuncts));
    let parts = conjuncts
        .into_iter()
        .map(|c| {
            Ok(conjunction::Part {
                expr: narrow::operand(c, input, compile(c, input)?),
                movable: !krishiv_plan::may_raise(c, input.env.ansi)
                    && krishiv_plan::is_deterministic(c),
                cost: cost::class(c),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(conjunction::conjunction(parts))
}

/// Whether argument `i` of `f` may run on rows Spark would not evaluate it
/// on: it raises on no row ([`krishiv_plan::may_raise`]) and is
/// deterministic, so evaluating it there cannot be observed.
fn runs_anywhere(f: &ResolvedFunction, i: usize, ansi: bool) -> bool {
    f.args
        .get(i)
        .is_some_and(|a| !krishiv_plan::may_raise(a, ansi) && krishiv_plan::is_deterministic(a))
}

/// `e IS NOT NULL`, built after optimization (the optimizer folds it over a non-nullable `e`,
/// which would drop `e`'s evaluation and so what it raises).
pub(crate) fn is_not_null(e: Arc<dyn PhysExpr>) -> Arc<dyn PhysExpr> {
    logic::is_null(false, e)
}

/// Kleene `l AND r`.
pub(crate) fn and(l: Arc<dyn PhysExpr>, r: Arc<dyn PhysExpr>) -> Arc<dyn PhysExpr> {
    logic::and_or(true, l, r, false, false)
}

fn arity() -> krishiv_common::error::KrishivError {
    internal("operator arity")
}

pub(crate) fn unsupported_expr(e: &Expr) -> krishiv_common::error::KrishivError {
    unsupported(&format!("the expression {e} in physical plans"))
}

/// An input column.
#[derive(Debug)]
struct Column {
    index: usize,
    data_type: ArrowType,
    nullable: bool,
}

impl PhysExpr for Column {
    fn data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn eval(&self, batch: &RecordBatch, _partition: u32) -> Result<Value> {
        let column = batch
            .columns()
            .get(self.index)
            .ok_or_else(|| internal("input column out of range"))?;
        // A vector carrier reads as a plain list (see `column`).
        match (column.as_fixed_size_list_opt(), &self.data_type) {
            (Some(vector), ArrowType::List(item)) => Ok(Value::Array(Arc::new(
                crate::carrier::fixed_to_list(vector, item)?,
            ))),
            _ => Ok(Value::Array(Arc::clone(column))),
        }
    }
}

/// A literal.
#[derive(Debug)]
pub(crate) struct Lit {
    value: ArrayRef,
}

impl Lit {
    pub(crate) fn new(l: &Literal) -> Result<Self> {
        Ok(Self {
            value: literal_array(l)?,
        })
    }
}

impl PhysExpr for Lit {
    fn data_type(&self) -> &ArrowType {
        self.value.data_type()
    }

    fn nullable(&self) -> bool {
        // An untyped NULL is a `NullArray`, whose nulls are logical only.
        self.value.logical_null_count() > 0
    }

    fn eval(&self, _batch: &RecordBatch, _partition: u32) -> Result<Value> {
        Ok(Value::Scalar(Arc::clone(&self.value)))
    }

    fn is_constant(&self) -> bool {
        true
    }
}

/// A literal as a one-row array of its type's Arrow form.
pub(crate) fn literal_array(l: &Literal) -> Result<ArrayRef> {
    use arrow_array::{
        BinaryViewArray, BooleanArray as B, Date32Array, Decimal64Array, Decimal128Array,
        Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, MapArray,
        NullArray, StringArray, StringViewArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;
    use krishiv_types::DataType;
    Ok(match l {
        Literal::Null(None) => Arc::new(NullArray::new(1)),
        Literal::Null(Some(t)) => new_null_array(&t.to_arrow(), 1),
        Literal::Boolean(v) => Arc::new(B::from(vec![*v])),
        Literal::Byte(v) => Arc::new(Int8Array::from(vec![*v])),
        Literal::Short(v) => Arc::new(Int16Array::from(vec![*v])),
        Literal::Integer(v) => Arc::new(Int32Array::from(vec![*v])),
        Literal::Long(v) => Arc::new(Int64Array::from(vec![*v])),
        Literal::Float(v) => Arc::new(Float32Array::from(vec![*v])),
        Literal::Double(v) => Arc::new(Float64Array::from(vec![*v])),
        Literal::Decimal {
            unscaled,
            data_type,
        } => match DataType::Decimal(*data_type).to_arrow() {
            ArrowType::Decimal64(p, s) => {
                let v = i64::try_from(*unscaled)
                    .map_err(|_| internal("decimal literal above its precision"))?;
                Arc::new(
                    Decimal64Array::from(vec![v])
                        .with_precision_and_scale(p, s)
                        .map_err(|e| internal(&e.to_string()))?,
                ) as ArrayRef
            }
            ArrowType::Decimal128(p, s) => Arc::new(
                Decimal128Array::from(vec![*unscaled])
                    .with_precision_and_scale(p, s)
                    .map_err(|e| internal(&e.to_string()))?,
            ),
            _ => return Err(internal("decimal literal type")),
        },
        Literal::String(v) => Arc::new(StringViewArray::from(vec![v.as_str()])),
        Literal::Binary(v) => Arc::new(BinaryViewArray::from(vec![v.as_slice()])),
        Literal::Date(v) => Arc::new(Date32Array::from(vec![*v])),
        Literal::Timestamp(v) => Arc::new(
            TimestampMicrosecondArray::from(vec![*v])
                .with_data_type(DataType::Timestamp.to_arrow()),
        ),
        Literal::TimestampNtz(v) => Arc::new(TimestampMicrosecondArray::from(vec![*v])),
        Literal::YearMonthInterval { months, .. } => {
            Arc::new(arrow_array::IntervalYearMonthArray::from(vec![*months]))
        }
        Literal::DayTimeInterval { micros, .. } => {
            Arc::new(arrow_array::DurationMicrosecondArray::from(vec![*micros]))
        }
        Literal::CalendarInterval {
            months,
            days,
            micros,
        } => krishiv_types::calendar::calendar_array([Some(
            krishiv_types::calendar::CalendarValue::new(*months, *days, *micros),
        )]),
        // A one-row string map, as the JSON options bind.
        Literal::Map(pairs) => {
            let keys: ArrayRef = Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|(k, _)| Some(k.as_str()))
                    .collect::<Vec<_>>(),
            ));
            let values: ArrayRef = Arc::new(StringArray::from(
                pairs
                    .iter()
                    .map(|(_, v)| Some(v.as_str()))
                    .collect::<Vec<_>>(),
            ));
            let entries = StructArray::new(
                vec![
                    Field::new("key", ArrowType::Utf8, false),
                    Field::new("value", ArrowType::Utf8, true),
                ]
                .into(),
                vec![keys, values],
                None,
            );
            let len = i32::try_from(pairs.len())
                .map_err(|_| internal("a map literal past the 32-bit offset limit"))?;
            Arc::new(
                MapArray::try_new(
                    Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, len])),
                    entries,
                    None,
                    false,
                )
                .map_err(|e| internal(&e.to_string()))?,
            )
        }
        Literal::Array {
            data_type,
            elements,
        } => {
            let ArrowType::List(field) = DataType::Array(Arc::clone(data_type)).to_arrow() else {
                return Err(internal("an array literal's Arrow type"));
            };
            let values = concat_literals(elements.iter(), field.data_type())?;
            let len = i32::try_from(values.len())
                .map_err(|_| internal("an array literal past the 32-bit offset limit"))?;
            Arc::new(
                arrow_array::ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, len])),
                    values,
                    None,
                )
                .map_err(|e| internal(&e.to_string()))?,
            )
        }
        Literal::KeyValueMap { data_type, entries } => {
            let ArrowType::Map(entries_field, sorted) =
                DataType::Map(Arc::clone(data_type)).to_arrow()
            else {
                return Err(internal("a map literal's Arrow type"));
            };
            let ArrowType::Struct(kv) = entries_field.data_type() else {
                return Err(internal("a map literal's entries type"));
            };
            let [key_field, value_field] = &kv[..] else {
                return Err(internal("a map literal's entries type"));
            };
            let keys = concat_literals(entries.iter().map(|(k, _)| k), key_field.data_type())?;
            let values = concat_literals(entries.iter().map(|(_, v)| v), value_field.data_type())?;
            let len = i32::try_from(keys.len())
                .map_err(|_| internal("a map literal past the 32-bit offset limit"))?;
            let pairs = StructArray::try_new(kv.clone(), vec![keys, values], None)
                .map_err(|e| internal(&e.to_string()))?;
            Arc::new(
                MapArray::try_new(
                    entries_field,
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, len])),
                    pairs,
                    None,
                    sorted,
                )
                .map_err(|e| internal(&e.to_string()))?,
            )
        }
        Literal::Struct { data_type, fields } => {
            let ArrowType::Struct(arrow_fields) =
                DataType::Struct((**data_type).clone()).to_arrow()
            else {
                return Err(internal("a struct literal's Arrow type"));
            };
            let columns = fields
                .iter()
                .map(literal_array)
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new_with_length(arrow_fields, columns, None, 1)
                    .map_err(|e| internal(&e.to_string()))?,
            )
        }
        _ => return Err(unsupported("interval literals in physical plans")),
    })
}

/// The one-row arrays of `values` joined into one array of `data_type`
/// (an empty one when there are none).
fn concat_literals<'a>(
    values: impl Iterator<Item = &'a Literal>,
    data_type: &ArrowType,
) -> Result<ArrayRef> {
    let arrays = values.map(literal_array).collect::<Result<Vec<_>>>()?;
    if arrays.is_empty() {
        return Ok(arrow_array::new_empty_array(data_type));
    }
    let refs: Vec<&dyn arrow_array::Array> = arrays.iter().map(AsRef::as_ref).collect();
    arrow_select::concat::concat(&refs).map_err(|e| internal(&e.to_string()))
}

/// A compiled expression as the operators' [`Predicate`] and
/// [`ScalarExpr`].
#[derive(Debug, Clone)]
pub(crate) struct Compiled(pub(crate) Arc<dyn PhysExpr>);

impl Compiled {
    /// The values over `batch` in `partition`. When evaluation fails, the error is the
    /// first failing row's, as Spark's row-at-a-time evaluation raises it:
    /// a batch evaluates sub-expressions one after another (and each lazy
    /// `CASE` branch over its own rows), so the first error found need not
    /// be the first row's. Only the failing path pays for the search.
    fn values(&self, batch: &RecordBatch, partition: u32) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        match self
            .0
            .eval(batch, partition)
            .and_then(|v| v.into_array(rows))
        {
            Ok(v) => Ok(v),
            Err(e) if rows > 1 => {
                for i in 0..rows {
                    self.0.eval(&batch.slice(i, 1), partition)?;
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }
}

impl Predicate for Compiled {
    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        <Self as Predicate>::evaluate_in(self, batch, 0)
    }

    fn evaluate_in(&self, batch: &RecordBatch, partition: u32) -> Result<BooleanArray> {
        let v = self.values(batch, partition)?;
        v.as_boolean_opt()
            .cloned()
            .ok_or_else(|| internal("a predicate is not boolean"))
    }
}

impl ScalarExpr for Compiled {
    fn data_type(&self) -> ArrowType {
        self.0.data_type().clone()
    }

    fn nullable(&self) -> bool {
        self.0.nullable()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        <Self as ScalarExpr>::evaluate_in(self, batch, 0)
    }

    fn evaluate_in(&self, batch: &RecordBatch, partition: u32) -> Result<ArrayRef> {
        self.values(batch, partition)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::Schema;
    use krishiv_common::error::ErrorClass;
    use krishiv_plan::{FunctionId, FunctionKind, Literal};
    use krishiv_types::DataType;
    use krishiv_udf_sdk::{
        ArgField, InvokeContext, ReturnField, ScalarUdf, Signature, UdfArg, UdfError, UdfInputType,
        UdfLibrary,
    };

    use super::{EvalEnv, Input, Lit, PhysExpr as _, compile};

    #[test]
    fn a_null_literal_is_nullable_typed_or_not() {
        assert!(Lit::new(&Literal::Null(None)).unwrap().nullable());
        assert!(
            Lit::new(&Literal::Null(Some(DataType::Integer)))
                .unwrap()
                .nullable()
        );
        assert!(!Lit::new(&Literal::Integer(1)).unwrap().nullable());
    }

    #[test]
    fn a_map_literal_is_a_one_row_string_map() {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;

        let array = super::literal_array(&Literal::Map(vec![
            ("mode".to_owned(), "FAILFAST".to_owned()),
            ("timestampFormat".to_owned(), "dd/MM/yyyy".to_owned()),
        ]))
        .unwrap();
        assert_eq!(array.len(), 1);
        let map = array.as_map();
        assert_eq!((map.value_length(0), map.is_null(0)), (2, false));
        let entries = map.entries();
        let keys: Vec<Option<&str>> = entries.column(0).as_string::<i32>().iter().collect();
        let values: Vec<Option<&str>> = entries.column(1).as_string::<i32>().iter().collect();
        assert_eq!(keys, [Some("mode"), Some("timestampFormat")]);
        assert_eq!(values, [Some("FAILFAST"), Some("dd/MM/yyyy")]);
    }

    /// Nested literals build one-row list, map and struct arrays of exactly
    /// their type's Arrow form: empty, with a null element, and nested.
    #[test]
    fn nested_literals_build_one_row_arrays_of_their_arrow_type() {
        use arrow_array::cast::AsArray;
        use arrow_array::{Array, ListArray};
        use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};

        let ints = |values: Vec<Literal>| {
            Literal::array(ArrayType::new(DataType::Integer, true), values).unwrap()
        };
        let array_type: DataType = ArrayType::new(DataType::Integer, true).into();

        // Empty.
        let empty = super::literal_array(&ints(vec![])).unwrap();
        assert_eq!(empty.data_type(), &array_type.to_arrow());
        assert_eq!((empty.len(), empty.as_list::<i32>().value(0).len()), (1, 0));

        // A null element.
        let a = super::literal_array(&ints(vec![
            Literal::Integer(1),
            Literal::Null(Some(DataType::Integer)),
            Literal::Integer(3),
        ]))
        .unwrap();
        assert_eq!(a.data_type(), &array_type.to_arrow());
        let list: &ListArray = a.as_list();
        let row = list.value(0);
        let values: Vec<Option<i32>> = row
            .as_primitive::<arrow_array::types::Int32Type>()
            .iter()
            .collect();
        assert_eq!(values, [Some(1), None, Some(3)]);

        // Array of arrays, strings inside.
        let outer_type = ArrayType::new(array_type.clone(), true);
        let outer = Literal::array(
            outer_type.clone(),
            vec![
                ints(vec![Literal::Integer(7)]),
                Literal::Null(Some(array_type)),
                ints(vec![]),
            ],
        )
        .unwrap();
        let a = super::literal_array(&outer).unwrap();
        assert_eq!(a.data_type(), &DataType::from(outer_type).to_arrow());
        let inner = a.as_list::<i32>().value(0);
        assert_eq!(inner.len(), 3);
        assert!(inner.is_null(1));
        let first = inner.as_list::<i32>().value(0);
        let first = first.as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!((first.len(), first.value(0)), (1, 7));
        assert_eq!(inner.as_list::<i32>().value(2).len(), 0);

        // A map with a struct value.
        let struct_type = StructType::new([
            StructField::new("a", DataType::Integer, false),
            StructField::new("s", DataType::String, true),
        ]);
        let map_type = MapType::new(DataType::String, struct_type.clone().into(), true);
        let entry = |k: &str, v: i32| {
            (
                Literal::String(k.to_owned()),
                Literal::struct_value(
                    struct_type.clone(),
                    vec![Literal::Integer(v), Literal::Null(Some(DataType::String))],
                )
                .unwrap(),
            )
        };
        let map =
            Literal::key_value_map(map_type.clone(), vec![entry("x", 1), entry("y", 2)]).unwrap();
        let a = super::literal_array(&map).unwrap();
        assert_eq!(a.data_type(), &DataType::from(map_type).to_arrow());
        let m = a.as_map();
        assert_eq!((m.len(), m.value_length(0)), (1, 2));
        // Strings are `Utf8` or `Utf8View` by the literal's Arrow type.
        let text = |a: &dyn arrow_array::Array, i: usize| -> String {
            a.as_string_opt::<i32>().map_or_else(
                || a.as_string_view().value(i).to_owned(),
                |v| v.value(i).to_owned(),
            )
        };
        assert_eq!(
            (text(m.keys(), 0), text(m.keys(), 1)),
            ("x".to_owned(), "y".to_owned())
        );
        let values = m.values().as_struct();
        let ints = values
            .column(0)
            .as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!((ints.value(0), ints.value(1)), (1, 2));
        assert!(values.column(1).is_null(0) && values.column(1).is_null(1));

        // An empty map and a bare struct.
        let empty_map = Literal::key_value_map(
            MapType::new(DataType::Integer, DataType::Integer, true),
            vec![],
        )
        .unwrap();
        assert_eq!(super::literal_array(&empty_map).unwrap().len(), 1);
        let st = Literal::struct_value(
            struct_type.clone(),
            vec![Literal::Integer(5), Literal::String("z".to_owned())],
        )
        .unwrap();
        let a = super::literal_array(&st).unwrap();
        assert_eq!(a.data_type(), &DataType::from(struct_type).to_arrow());
        assert_eq!(a.as_struct().num_columns(), 2);
        let first = a
            .as_struct()
            .column(0)
            .as_primitive::<arrow_array::types::Int32Type>();
        assert_eq!((first.len(), first.value(0)), (1, 5));
        assert_eq!(text(a.as_struct().column(1).as_ref(), 0), "z");
    }

    /// `scatter` puts the i-th value at the i-th set row, NULL elsewhere,
    /// keeping the values' own NULLs, for booleans and strings alike.
    #[test]
    fn scatter_spreads_values_over_the_mask() {
        use arrow_array::cast::AsArray;
        use arrow_array::{Array, BooleanArray, StringArray};
        use arrow_buffer::BooleanBuffer;

        let mask = BooleanBuffer::from(vec![false, true, true, false, true, false]);
        let bools = BooleanArray::from(vec![Some(true), None, Some(false)]);
        let out = super::scatter(&bools, &mask).unwrap();
        let expected = [None, Some(true), None, None, Some(false), None];
        assert_eq!(out.as_boolean().iter().collect::<Vec<_>>(), expected);
        let strings = StringArray::from(vec!["a", "b", "c"]);
        let out = super::scatter(&strings, &mask).unwrap();
        let expected = [None, Some("a"), Some("b"), None, Some("c"), None];
        assert_eq!(out.as_string::<i32>().iter().collect::<Vec<_>>(), expected);
        // A value count that does not match the mask is an internal error.
        assert!(super::scatter(&strings.slice(0, 2), &mask).is_err());
        let none = BooleanBuffer::new_unset(4);
        let out = super::scatter(&BooleanArray::from(Vec::<bool>::new()), &none).unwrap();
        assert_eq!((out.len(), out.null_count()), (4, 4));
    }

    /// The identity over `INT`, for the UDF compilation tests.
    #[derive(Debug)]
    struct Identity(u32);

    impl ScalarUdf for Identity {
        fn name(&self) -> &str {
            "my_udf"
        }

        fn version(&self) -> u32 {
            self.0
        }

        fn signature(&self) -> &Signature {
            use std::sync::OnceLock;
            static SIG: OnceLock<Signature> = OnceLock::new();
            SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)]))
        }

        fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
            Ok(ReturnField {
                data_type: DataType::Integer,
                nullable: true,
            })
        }

        fn invoke(
            &self,
            args: &[UdfArg<'_>],
            _: usize,
            _: &InvokeContext,
        ) -> Result<arrow_array::ArrayRef, UdfError> {
            Ok(args[0].array())
        }
    }

    fn udf_call() -> krishiv_plan::Expr {
        use krishiv_plan::{Expr, ExprNode, ResolvedExpr, ResolvedFunction};
        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                within_group: Vec::new(),
                id: FunctionId::Udf {
                    name: "my_udf".to_owned(),
                    version: 2,
                },
                kind: FunctionKind::Scalar,
                args: vec![Arc::new(Expr::literal(Literal::Integer(1)))],
                distinct: false,
                filter: None,
                data_type: DataType::Integer,
                nullable: true,
                deterministic: true,
            },
        )))
    }

    fn env_with(udfs: Option<Arc<UdfLibrary>>) -> EvalEnv {
        EvalEnv {
            ansi: true,
            legacy_statistical_aggregate: false,
            zone: None,
            zone_name: None,
            kernels: krishiv_kernels::KernelCtx::new(),
            query_start_micros: 0,
            user: Arc::from("test"),
            udfs,
            map_key_dedup_last_win: false,
            legacy_java_charsets: false,
            legacy_coding_error_action: false,
            legacy_time_parser: false,
            exception_time_parser: false,
            second_offsets: true,
            binary_style: krishiv_kernels::binary_style::BinaryStyle::default(),
            seed_salt: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            partition_shift: 0,
            lazy: false,
        }
    }

    /// A plan names the session zone only where its offset would show
    /// another name, so the common zones need no codec feature.
    #[test]
    fn the_plan_carries_a_zone_name_only_when_the_offset_does_not_render_it() {
        let name = |zone: Option<&str>| {
            let mut config = krishiv_common::config::Config::new();
            if let Some(zone) = zone {
                config.set("spark.sql.session.timeZone", zone).unwrap();
            }
            EvalEnv::new(&config, Arc::from("test")).zone_name
        };
        for rendered in [None, Some("UTC"), Some("+05:30"), Some("-08:00")] {
            assert_eq!(name(rendered), None, "{rendered:?}");
        }
        for configured in ["GMT", "+00:00", "+5:30", "GMT+5", "America/Los_Angeles"] {
            assert_eq!(name(Some(configured)).as_deref(), Some(configured));
        }
    }

    /// Compiling a UDF call without the UDF on the executing side fails
    /// with `KRISHIV_UDF_NOT_AVAILABLE`, naming `name@version`.
    #[test]
    fn a_missing_udf_fails_compilation_naming_name_and_version() {
        let schema = Arc::new(Schema::empty());
        let e = udf_call();
        for udfs in [None, Some(Arc::new(UdfLibrary::new()))] {
            let env = env_with(udfs);
            let input = Input {
                layout: &[],
                schema: &schema,
                env: &env,
                subqueries: &[],
            };
            let err = compile(&e, input).unwrap_err();
            assert_eq!(err.error_class(), ErrorClass::KrishivUdfNotAvailable);
            assert!(err.to_string().contains("my_udf@2"), "{err}");
        }
        // A library holding another version is the same failure: the
        // plan names `my_udf@2`.
        let other = Arc::new(UdfLibrary::new());
        other.register(Arc::new(Identity(9))).unwrap();
        let env = env_with(Some(other));
        let input = Input {
            layout: &[],
            schema: &schema,
            env: &env,
            subqueries: &[],
        };
        let err = compile(&e, input).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivUdfNotAvailable);
        assert!(err.to_string().contains("my_udf@2"), "{err}");
    }

    /// Compiling a UDF call with its version present binds it.
    #[test]
    fn a_registered_udf_binds_where_the_analyzer_typed_it() {
        let lib = Arc::new(UdfLibrary::new());
        lib.register(Arc::new(Identity(2))).unwrap();
        let env = env_with(Some(lib));
        let schema = Arc::new(Schema::empty());
        let e = udf_call();
        let input = Input {
            layout: &[],
            schema: &schema,
            env: &env,
            subqueries: &[],
        };
        let compiled = compile(&e, input).unwrap();
        assert_eq!(compiled.data_type(), &arrow_schema::DataType::Int32);
    }

    /// The fixture exposes its declared contract directly.
    #[test]
    fn udf_fixture_exposes_its_contract() {
        let udf = Identity(2);
        assert_eq!(udf.name(), "my_udf");
        assert_eq!(udf.version(), 2);
        assert_eq!(
            udf.signature(),
            &Signature::Exact(vec![UdfInputType::Exact(DataType::Integer)])
        );
        let field = udf.return_field(&[]).unwrap();
        assert_eq!(field.data_type, DataType::Integer);
        assert!(field.nullable);
        let array: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::Int32Array::from(vec![1]));
        let out = udf
            .invoke(
                &[UdfArg::Column(&array)],
                1,
                &InvokeContext {
                    partition: 0,
                    ansi: true,
                    time_zone: None,
                },
            )
            .unwrap();
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn a_calendar_literal_holds_every_long_of_microseconds() {
        let literal = |micros| Literal::CalendarInterval {
            months: 0,
            days: 0,
            micros,
        };
        for micros in [i64::MAX / 1000 + 1, i64::MAX, i64::MIN] {
            let a = super::literal_array(&literal(micros)).ok();
            let got = a
                .as_deref()
                .and_then(krishiv_types::calendar::Calendars::of)
                .and_then(|c| c.get(0));
            assert_eq!(
                got,
                Some(krishiv_types::calendar::CalendarValue::new(0, 0, micros))
            );
        }
    }
}
