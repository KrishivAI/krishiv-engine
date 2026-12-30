// SPDX-License-Identifier: Apache-2.0
//! The value of a constant argument, for the functions whose typing reads
//! it (`round`'s scale, `extract`'s field, a `LIMIT`).
//!
//! Spark folds a foldable argument before it types the call, so
//! `round(x, CAST(1.5 AS FLOAT))` has scale 1 and so does
//! `round(x, 0.5 + 0.5)`. Foldable here means what Spark's `foldable` means
//! for the expressions this folder evaluates: literals (dates included);
//! casts of foldable values to a number, a string or a date; `+ - * / % div`
//! and unary `-`; comparisons, `AND`/`OR`/`NOT`, `IS [NOT] NULL`;
//! `CASE`/`if`/`coalesce`; `concat`; the deterministic string, math and
//! arithmetic functions (`abs`, `length`, `upper`, ...) of foldable
//! arguments; and the day and field datetime functions (`date_add`, `year`,
//! `extract`, ...) of foldable date arguments. Anything else (a column, a
//! nondeterministic call, a datetime function over a timestamp, which reads
//! the session time zone, or the clock and session functions, which read
//! the query start or the user) is not a constant.
//!
//! A folded date has no [`Constant`]: it is not a value the typing rules
//! read, so it stays unfolded to them (not an error), while the calls that
//! read a folded date (`year`, `date_add`, a `LIMIT` over one) still
//! evaluate. Datetime functions over timestamps stay unfolded too: the
//! folder has no session time zone, so a timestamp result could differ from
//! the executor's.
//!
//! Evaluation runs through the same kernels the executor uses (so overflow,
//! division by zero, malformed input and ANSI/legacy behaviour are the
//! kernels'). A call that fails folds to [`Constant::Error`]: the function
//! that reads the value raises it, any other ignores it, so an unselected
//! branch never raises. `CASE`, `if` and `coalesce` evaluate lazily, as
//! Spark's do.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64NanosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray, Time64NanosecondArray,
    new_null_array,
};
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_common::stack::{STEP, on_big_stack};
use krishiv_functions::scalar::{Arg, BindArg, BindOptions, bind_scalar, is_argument_pure};
use krishiv_functions::signature::FunctionKind;
use krishiv_kernels::cast::{CastMode as KernelMode, CastOptions, FixedOffset, cast};
use krishiv_kernels::{KernelCtx, SparkVersion};
use krishiv_types::DataType;
use krishiv_types::arrow::client_arrow_type;

use super::fold_ops;
use super::{Constant, FunctionRegistry, SparkProfile};
use crate::{
    Builtin, CastMode, Expr, ExprNode, FunctionId, Literal, ResolvedExpr, ResolvedFunction,
};

/// The session settings folding reads.
#[derive(Debug, Clone, Copy)]
pub(super) struct Conf {
    /// `spark.sql.ansi.enabled`.
    pub ansi: bool,
    /// `spark.sql.decimalOperations.allowPrecisionLoss`.
    pub decimal_loss: bool,
    /// The session time zone as a fixed offset in seconds, when it is one.
    /// UDFs folding over literals see it in their [`InvokeContext`](krishiv_udf_sdk::InvokeContext).
    pub zone: Option<i32>,
    /// `spark.sql.mapKeyDedupPolicy = LAST_WIN`.
    pub map_key_dedup_last_win: bool,
    /// `spark.sql.legacy.javaCharsets`.
    pub legacy_java_charsets: bool,
    /// `spark.sql.legacy.codingErrorAction`.
    pub legacy_coding_error_action: bool,
    /// The kernels' context: the session's Spark line, whose error classes
    /// and messages the kernels raise.
    pub kernel: KernelCtx,
    /// Whether `array(...)` and a cast to an array of numbers fold too ([`Conf::with_arrays`]).
    pub arrays: bool,
}

impl Conf {
    /// The settings of a session on `profile`.
    pub(super) fn new(
        ansi: bool,
        decimal_loss: bool,
        map_key_dedup_last_win: bool,
        legacy_charsets: (bool, bool),
        profile: SparkProfile,
        zone: Option<i32>,
    ) -> Self {
        let version = profile.kernel_version();
        Self {
            ansi,
            decimal_loss,
            zone,
            map_key_dedup_last_win,
            legacy_java_charsets: legacy_charsets.0,
            legacy_coding_error_action: legacy_charsets.1,
            kernel: KernelCtx::new().with_spark_version(version),
            arrays: false,
        }
    }

    /// These settings, with constant arrays folded as well. Only a caller that reads the array itself
    /// asks for it: the others (a `PIVOT` value, a percentage list) go through the elements.
    pub(super) const fn with_arrays(mut self) -> Self {
        self.arrays = true;
        self
    }
}

/// One folded subexpression: `None` when it is not foldable, else its
/// one-row value or the error evaluating it raises.
type Folded = Option<Result<ArrayRef, KrishivError>>;

/// What a folded node's value depends on besides the node: its address
/// and the settings it was folded under.
type Key = (
    usize,
    bool,
    bool,
    bool,
    bool,
    bool,
    SparkVersion,
    Option<i32>,
    bool,
);

/// The values of the expressions folded so far in one resolver pass, by
/// node address. Folding a call folds its arguments, and `Resolver::expr`
/// shares subtrees, so without a memo `e = f(e', e')` folds `e'` twice at
/// every level (exponential in the depth), and each enclosing call folds
/// its arguments again. Each entry keeps its node alive, so an address is
/// never reused for another node while the memo lives.
#[derive(Debug, Default)]
pub(super) struct Memo {
    map: HashMap<Key, (Arc<Expr>, Folded)>,
    depth: usize,
}

/// Whether `e` is a plain literal (what `first(x, true)` requires of its
/// flag, where Spark matches `Literal` and does not fold).
pub(super) const fn is_literal(e: &Expr) -> bool {
    matches!(e.node, ExprNode::Literal(_))
}

/// The value of `e` as a constant, when it is foldable. A folded date (or
/// timestamp, which never folds here) has no [`Constant`]: it is not a
/// value the typing rules read, so it is not a constant rather than an
/// error, while the calls evaluated from it still fold.
///
/// Session UDFs fold through `functions`: a deterministic scalar UDF call
/// of literal arguments invokes its implementation here; a failure folds
/// to [`Constant::Error`], the analyzer's raising-literal form, so the
/// error surfaces when the plan runs the call (or when an outer function
/// reads the value, as with built-ins).
pub(super) fn constant(
    e: &Arc<Expr>,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Option<Constant> {
    match &e.node {
        ExprNode::Literal(Literal::Null(_)) => return Some(Constant::Null),
        ExprNode::Literal(Literal::Boolean(v)) => return Some(Constant::Boolean(*v)),
        ExprNode::Literal(Literal::String(v)) => return Some(Constant::String(v.clone())),
        _ => {}
    }
    let folded = fold(e, conf, memo, functions)?;
    let array = match folded {
        Err(e) => return Some(Constant::Error(e)),
        Ok(a) => a,
    };
    if array.null_count() > 0 || array.data_type() == &ArrowType::Null {
        return Some(Constant::Null);
    }
    if !matches!(
        array.data_type(),
        ArrowType::Null
            | ArrowType::Boolean
            | ArrowType::Int8
            | ArrowType::Int16
            | ArrowType::Int32
            | ArrowType::Int64
            | ArrowType::Utf8
            | ArrowType::Float32
            | ArrowType::Float64
            | ArrowType::Decimal128(..)
            | ArrowType::Duration(arrow_schema::TimeUnit::Microsecond)
            | ArrowType::Interval(arrow_schema::IntervalUnit::YearMonth)
            | ArrowType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)
            | ArrowType::Binary
            | ArrowType::BinaryView
            | ArrowType::LargeBinary
            | ArrowType::Map(..)
    ) {
        return None;
    }
    if matches!(array.data_type(), ArrowType::Map(..)) {
        // Only a map of strings (or the empty `map()`) is a constant.
        return string_map(&array).map(Constant::StringMap);
    }
    Some(match value(&array, conf.ansi) {
        Ok(c) => c,
        Err(e) => Constant::Error(e),
    })
}

/// `e` as a one-row array, exactly as folding evaluates it (no
/// truncation to a [`Constant`]): `None` when it is not foldable here,
/// `Some(Err)` when evaluating it raises.
pub(super) fn array(
    e: &Arc<Expr>,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    fold(e, conf, memo, functions)
}

/// The entries of a one-row map of strings, `None` for any other map. The
/// empty map (of whatever types) has no entries.
fn string_map(a: &ArrayRef) -> Option<Vec<(String, Option<String>)>> {
    let map = a.as_map_opt()?;
    let offsets = map.value_offsets();
    let (start, end) = (
        usize::try_from(*offsets.first()?).ok()?,
        usize::try_from(*offsets.get(1)?).ok()?,
    );
    if start == end {
        return Some(Vec::new());
    }
    let entries = map.entries();
    let text = |c: &ArrayRef, i: usize| -> Option<Option<String>> {
        match c.data_type() {
            ArrowType::Utf8 => {
                let s = c.as_string::<i32>();
                Some(s.is_valid(i).then(|| s.value(i).to_owned()))
            }
            ArrowType::Utf8View => {
                let s = c.as_string_view();
                Some(s.is_valid(i).then(|| s.value(i).to_owned()))
            }
            ArrowType::LargeUtf8 => {
                let s = c.as_string::<i64>();
                Some(s.is_valid(i).then(|| s.value(i).to_owned()))
            }
            _ => None,
        }
    };
    (start..end)
        .map(|i| Some((text(entries.column(0), i)??, text(entries.column(1), i)?)))
        .collect()
}

/// A folded array as a constant. A fractional value is what the implicit
/// cast to `INT` of an integral argument gives (the scale of `round`).
fn value(a: &ArrayRef, ansi: bool) -> Result<Constant, KrishivError> {
    if a.null_count() > 0 || a.data_type() == &ArrowType::Null {
        return Ok(Constant::Null);
    }
    Ok(match a.data_type() {
        ArrowType::Boolean => Constant::Boolean(a.as_boolean().value(0)),
        ArrowType::Int8 => Constant::Integral(i64::from(a.as_primitive::<Int8Type>().value(0))),
        ArrowType::Int16 => Constant::Integral(i64::from(a.as_primitive::<Int16Type>().value(0))),
        ArrowType::Int32 => Constant::Integral(i64::from(a.as_primitive::<Int32Type>().value(0))),
        ArrowType::Int64 => Constant::Integral(a.as_primitive::<Int64Type>().value(0)),
        ArrowType::Utf8 => Constant::String(a.as_string::<i32>().value(0).to_owned()),
        ArrowType::Binary => Constant::Binary(a.as_binary::<i32>().value(0).to_vec()),
        ArrowType::LargeBinary => Constant::Binary(a.as_binary::<i64>().value(0).to_vec()),
        ArrowType::BinaryView => Constant::Binary(a.as_binary_view().value(0).to_vec()),
        ArrowType::Duration(arrow_schema::TimeUnit::Microsecond) => Constant::Interval(
            a.as_primitive::<arrow_array::types::DurationMicrosecondType>()
                .value(0),
        ),
        ArrowType::Interval(arrow_schema::IntervalUnit::YearMonth) => {
            Constant::Interval(i64::from(
                a.as_primitive::<arrow_array::types::IntervalYearMonthType>()
                    .value(0),
            ))
        }
        ArrowType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => Constant::Timestamp(
            a.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(0),
        ),
        ArrowType::Float32 | ArrowType::Float64 | ArrowType::Decimal128(..) => {
            let int = cast(
                a.as_ref(),
                &ArrowType::Int32,
                &options(mode(ansi), &FixedOffset(0)),
            )
            .map_err(KrishivError::from)?;
            if int.null_count() > 0 {
                Constant::Null
            } else {
                Constant::Fractional(i64::from(int.as_primitive::<Int32Type>().value(0)))
            }
        }
        _ => return Err(unsupported()),
    })
}

fn mode(ansi: bool) -> KernelMode {
    if ansi {
        KernelMode::Ansi
    } else {
        KernelMode::Legacy
    }
}

fn options<'a>(mode: KernelMode, zone: &'a FixedOffset) -> CastOptions<'a> {
    CastOptions {
        mode,
        time_zone: zone,
    }
}

fn unsupported() -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature {
        feature: "folding this constant".to_owned(),
    }
    .into()
}

/// `e` folded to doubles, for a quantile percentage or an array of
/// them: `None` when `e` is not foldable here, else its values (`None`
/// for a NULL) or the error evaluating it raises. Strings are never
/// parsed (the caller folds the cast to `DOUBLE`, whose kernels raise
/// `CAST_INVALID_INPUT` for them); any other non-numeric type is an
/// internal error (the caller type-checks first).
pub(super) fn doubles(
    e: &Arc<Expr>,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Option<Result<Vec<Option<f64>>, KrishivError>> {
    let array = match fold(e, conf, memo, functions)? {
        Err(e) => return Some(Err(e)),
        Ok(a) => a,
    };
    Some(doubles_of(&array))
}

/// The values of the one-row array `a` as doubles (`None` for a NULL),
/// descending into a one-row list for an array of percentages.
fn doubles_of(a: &ArrayRef) -> Result<Vec<Option<f64>>, KrishivError> {
    match a.data_type() {
        ArrowType::List(_) => {
            let Some(list) = a.as_list_opt::<i32>() else {
                return scalar_double(a).map(|v| vec![v]);
            };
            if list.null_count() > 0 || list.len() != 1 {
                return scalar_double(a).map(|v| vec![v]);
            }
            let values = list.value(0);
            (0..values.len())
                .map(|i| scalar_double(&values.slice(i, 1)))
                .collect::<Result<Vec<_>, _>>()
                .map(|v| v.into_iter().collect())
        }
        _ => scalar_double(a).map(|v| vec![v]),
    }
}

/// The one-row array `a` as a double (`None` for a NULL).
fn scalar_double(a: &ArrayRef) -> Result<Option<f64>, KrishivError> {
    if a.is_empty() || a.null_count() > 0 || a.data_type() == &ArrowType::Null {
        return Ok(None);
    }
    Ok(Some(match a.data_type() {
        ArrowType::Int8 => f64::from(a.as_primitive::<Int8Type>().value(0)),
        ArrowType::Int16 => f64::from(a.as_primitive::<Int16Type>().value(0)),
        ArrowType::Int32 => f64::from(a.as_primitive::<Int32Type>().value(0)),
        ArrowType::Int64 => a.as_primitive::<Int64Type>().value(0) as f64,
        ArrowType::Float32 => f64::from(a.as_primitive::<Float32Type>().value(0)),
        ArrowType::Float64 => a.as_primitive::<Float64Type>().value(0),
        ArrowType::Decimal128(_, s) => {
            decimal_to_double(a.as_primitive::<Decimal128Type>().value(0), *s)?
        }
        ArrowType::Decimal64(_, s) => {
            decimal_to_double(i128::from(a.as_primitive::<Decimal64Type>().value(0)), *s)?
        }
        _ => {
            return Err(InternalError {
                message: format!("a quantile percentage of type {}", a.data_type()),
            }
            .into());
        }
    }))
}

/// The unscaled decimal `unscaled` at `scale` as the nearest `f64`, as
/// Java's `BigDecimal.doubleValue` gives it (correctly rounded, through
/// the decimal text).
fn decimal_to_double(unscaled: i128, scale: i8) -> Result<f64, KrishivError> {
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::try_from(scale).unwrap_or(0);
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = padded.split_at(padded.len() - scale);
    let text = format!("{}{int}.{frac}", if unscaled < 0 { "-" } else { "" });
    text.parse::<f64>().map_err(|_| {
        InternalError {
            message: format!("a quantile percentage of {text}"),
        }
        .into()
    })
}

/// `e` as a one-row array: `None` when it is not foldable here. Every
/// `STEP` levels run on a fresh stack (see `Resolver::rel`).
fn fold(e: &Arc<Expr>, conf: Conf, memo: &mut Memo, functions: &dyn FunctionRegistry) -> Folded {
    memo.depth += 1;
    let r = if memo.depth.is_multiple_of(STEP) {
        on_big_stack(|| fold_on_stack(e, conf, memo, functions)).unwrap_or(None)
    } else {
        fold_on_stack(e, conf, memo, functions)
    };
    memo.depth -= 1;
    r
}

fn fold_on_stack(
    e: &Arc<Expr>,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    if let ExprNode::Literal(l) = &e.node {
        return literal(l).map(Ok);
    }
    let key = (
        Arc::as_ptr(e) as usize,
        conf.ansi,
        conf.decimal_loss,
        conf.map_key_dedup_last_win,
        conf.legacy_java_charsets,
        conf.legacy_coding_error_action,
        conf.kernel.spark_version(),
        conf.zone,
        conf.arrays,
    );
    if let Some((_, hit)) = memo.map.get(&key) {
        return hit.clone();
    }
    let folded = match &e.node {
        ExprNode::Cast { expr, to, mode: m } => fold_cast(expr, to, *m, conf, memo, functions),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => call(f, conf, memo, functions),
        _ => None,
    };
    memo.map.insert(key, (Arc::clone(e), folded.clone()));
    folded
}

/// Whether `t` is, or holds as an element, key, value or field, a `time(p)`
/// below `time(9)` (the carrier's precision).
fn has_narrow_time(t: &DataType) -> bool {
    match t {
        DataType::Time { precision } => *precision < DataType::TIME_MAX_PRECISION,
        DataType::Array(a) => has_narrow_time(a.element_type()),
        DataType::Map(m) => has_narrow_time(m.key_type()) || has_narrow_time(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| has_narrow_time(f.data_type())),
        _ => false,
    }
}

/// A cast to `time(p)` (p < 9) folds as the cast to `time(9)`, the carrier's precision, and then
/// cuts the value as the executor does: a `time(q)` source, and from Spark 4.3 on a string too, to
/// `p` digits; a string under Spark 4.2 (whose cast keeps six digits whatever `p`) to
/// microseconds. A failed cast stays unfolded: the executor raises it naming the written type. A
/// fold error of the input is raised at the argument.
fn fold_cast(
    expr: &Arc<Expr>,
    to: &DataType,
    m: CastMode,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    let DataType::Time { precision } = to else {
        return fold_cast_any(expr, to, m, conf, memo, functions);
    };
    if *precision >= DataType::TIME_MAX_PRECISION {
        return fold_cast_any(expr, to, m, conf, memo, functions);
    }
    let full = DataType::Time {
        precision: DataType::TIME_MAX_PRECISION,
    };
    let from_time = match fold(expr, conf, memo, functions)? {
        Ok(a) => matches!(a.data_type(), ArrowType::Time64(_)),
        Err(e) => return Some(Err(e)),
    };
    let cuts_to_p = from_time || conf.kernel.spark_version() >= SparkVersion::V4_3;
    let folded = fold_cast_any(expr, &full, m, conf, memo, functions)?.ok()?;
    let nanos = folded.as_primitive_opt::<Time64NanosecondType>()?;
    let unit = if cuts_to_p {
        10_i64.pow(u32::from(DataType::TIME_MAX_PRECISION - *precision))
    } else {
        1_000
    };
    let cut: Time64NanosecondArray = nanos.unary(|v| v - v.rem_euclid(unit));
    Some(Ok(Arc::new(cut)))
}

fn fold_cast_any(
    expr: &Arc<Expr>,
    to: &DataType,
    m: CastMode,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    let inner = match fold(expr, conf, memo, functions)? {
        // The executor reads strings through their `Utf8` carrier too.
        Ok(a) => normalized(a),
        Err(e) => return Some(Err(e)),
    };
    // A NULL of any type casts to a NULL of the target type.
    if inner.null_count() > 0 || inner.data_type() == &ArrowType::Null {
        return Some(Ok(new_null_array(&fold_type(to), 1)));
    }
    // A cast to `time(p)` (p < 9) drops the digits below `p`, but every `TIME` has
    // the same Arrow carrier, so the shortcut below would keep them: the
    // executor truncates, so a cast to a narrower time stays unfolded.
    if has_narrow_time(to) {
        return None;
    }
    // A cast to the value's own type is the value (the kernels below do
    // not cover every target, e.g. arrays of literals).
    if inner.data_type() == &fold_type(to) {
        return Some(Ok(inner));
    }
    // A cast to a timestamp reads the session time zone, so a valid string stays unfolded; a string
    // that is not a timestamp at all fails whatever the zone, and ANSI mode raises it here (an inline
    // table cell `CAST('1 year' AS TIMESTAMP)` is then a failed cell, not a failure of the query).
    if matches!(to, DataType::Timestamp | DataType::TimestampNtz) {
        let kernel_mode = match m {
            CastMode::Ansi => KernelMode::Ansi,
            CastMode::Default if conf.ansi => KernelMode::Ansi,
            _ => return None,
        };
        let malformed = {
            use arrow_array::cast::AsArray as _;
            inner.data_type() == &ArrowType::Utf8
                && inner.len() == 1
                && krishiv_kernels::cast::timestamp_text(inner.as_string::<i32>().value(0))
                    == krishiv_kernels::cast::TimestampText::Malformed
        };
        if !malformed {
            return None;
        }
        return match cast(
            inner.as_ref(),
            &fold_type(to),
            &options(kernel_mode, &FixedOffset(0)),
        ) {
            Err(err) => {
                let err = KrishivError::from(err);
                (err.error_class() != ErrorClass::KrishivUnsupportedFeature).then_some(Err(err))
            }
            Ok(_) => None,
        };
    }
    if let DataType::Array(array) = to
        && conf.arrays
    {
        return fold_array_cast(&inner, to, array.element_type(), m, conf);
    }
    kernel_cast(&inner, to, m, conf)
}

/// A cast of the constant array `inner` to `to`, an array of numbers or of strings that are strings
/// already, element by element. An array of anything else stays unfolded.
fn fold_array_cast(
    inner: &ArrayRef,
    to: &DataType,
    element: &DataType,
    m: CastMode,
    conf: Conf,
) -> Folded {
    let number = matches!(
        element,
        DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
    );
    let ArrowType::List(field) = fold_type(to) else {
        return None;
    };
    let list = inner.as_list_opt::<i32>()?;
    let items = normalized(Arc::clone(list.values()));
    let text = matches!(element, DataType::String)
        && matches!(items.data_type(), ArrowType::Utf8 | ArrowType::Null);
    if !number && !text {
        return None;
    }
    let values = if items.data_type() == &ArrowType::Null {
        let carrier = if text {
            &ArrowType::Utf8
        } else {
            field.data_type()
        };
        new_null_array(carrier, items.len())
    } else if text {
        items
    } else {
        match kernel_cast(&items, element, m, conf)? {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        }
    };
    // Strings keep the carrier folded strings have, which is not the view the type maps to.
    let field = if text {
        Arc::new(arrow_schema::Field::new(
            field.name(),
            ArrowType::Utf8,
            field.is_nullable(),
        ))
    } else {
        field
    };
    let cast = ListArray::try_new(field, list.offsets().clone(), values, list.nulls().cloned());
    Some(Ok(Arc::new(cast.ok()?)))
}

/// A cast of `inner` to `to` through the kernels, when `to` is one of their targets.
fn kernel_cast(inner: &ArrayRef, to: &DataType, m: CastMode, conf: Conf) -> Folded {
    // The kernels' targets: booleans, numbers, strings and dates (no
    // timestamp: it reads the session time zone, so a cast to one stays
    // unfolded).
    if !matches!(
        to,
        DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String
            | DataType::Date
            | DataType::Time { .. }
    ) {
        return None;
    }
    let kernel_mode = match m {
        CastMode::Try => KernelMode::Try,
        CastMode::Legacy => KernelMode::Legacy,
        CastMode::Ansi => KernelMode::Ansi,
        _ => mode(conf.ansi),
    };
    // The kernels' string carrier is `Utf8`: what the executor maps
    // `Utf8View` to around the same call. The result stays `Utf8`, which
    // the value reader and the function bindings both take as a string.
    let target = fold_type(to);
    let kernel_target = match &target {
        ArrowType::Utf8View => ArrowType::Utf8,
        _ => target,
    };
    match cast(
        inner.as_ref(),
        &kernel_target,
        &options(kernel_mode, &FixedOffset(0)),
    ) {
        Ok(a) => Some(Ok(a)),
        Err(err) => {
            let err = KrishivError::from(err);
            (err.error_class() != ErrorClass::KrishivUnsupportedFeature).then_some(Err(err))
        }
    }
}

/// Every child of a call, folded; `None` when any is not foldable (a call
/// is foldable only if all its arguments are, whichever it evaluates).
fn kids(
    f: &ResolvedFunction,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Option<Vec<Result<ArrayRef, KrishivError>>> {
    // Stops at the first argument that is not foldable (a column), so a
    // deep non-constant tree costs one descent, not an evaluation.
    f.args
        .iter()
        .map(|a| fold(a, conf, memo, functions))
        .collect()
}

/// `length(repeat(s, n))` over constants folds from the two lengths: the repeated string itself
/// is never built, so the direct-string size limit stays (see `fold_size`).
fn length_of_repeat(
    name: &str,
    f: &ResolvedFunction,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Option<ArrayRef> {
    if !matches!(
        name.to_ascii_lowercase().as_str(),
        "length" | "char_length" | "character_length"
    ) {
        return None;
    }
    let [arg] = f.args.as_slice() else {
        return None;
    };
    let ExprNode::Resolved(ResolvedExpr::Function(inner)) = &arg.node else {
        return None;
    };
    let FunctionId::Registry {
        name: inner_name, ..
    } = &inner.id
    else {
        return None;
    };
    if !inner_name.eq_ignore_ascii_case("repeat")
        || !inner.deterministic
        || inner.args.len() != 2
        || inner.distinct
        || inner.filter.is_some()
    {
        return None;
    }
    let args: Vec<ArrayRef> = inner
        .args
        .iter()
        .map(|a| fold(a, conf, memo, functions)?.ok())
        .collect::<Option<_>>()?;
    super::fold_size::repeated_length(&args)
}

fn call(
    f: &ResolvedFunction,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    if !f.deterministic || f.distinct || f.filter.is_some() || f.kind != FunctionKind::Scalar {
        return None;
    }
    match &f.id {
        FunctionId::Builtin(b) => {
            let kids = kids(f, conf, memo, functions)?;
            operator(*b, f, kids, conf)
        }
        FunctionId::Registry { name, .. } => {
            if let Some(folded) = length_of_repeat(name, f, conf, memo, functions) {
                return Some(Ok(folded));
            }
            let kids = kids(f, conf, memo, functions)?;
            registry(name, f, kids, conf)
        }
        FunctionId::Udf { name, version } => udf(name, *version, f, conf, memo, functions),
        // Python code never runs at analysis, as in Spark (design P2-T059 §2.2).
        FunctionId::PythonUdf { .. } => None,
    }
}

/// A deterministic scalar session-UDF call of foldable arguments, invoked
/// through the same binding execution uses. A nondeterministic UDF, a
/// non-foldable argument, an unknown version or a failure to bind never
/// folds; a bound call that fails folds to its error (the analyzer's
/// raising-literal form).
fn udf(
    name: &str,
    version: u32,
    f: &ResolvedFunction,
    conf: Conf,
    memo: &mut Memo,
    functions: &dyn FunctionRegistry,
) -> Folded {
    let udf = functions.resolve_udf(name, version)?;
    // Folded (not syntactic) arguments, as for built-ins: casts and nested
    // calls fold, and an argument error propagates.
    let kids = kids(f, conf, memo, functions)?;
    let literals = match values(kids) {
        Ok(a) => a,
        Err(e) => return Some(Err(e)),
    };
    let literals: Vec<ArrayRef> = literals.into_iter().map(normalized).collect();
    let arg_types: Vec<ArrowType> = literals.iter().map(|a| a.data_type().clone()).collect();
    let bound = krishiv_functions::scalar::bind_udf(
        &udf,
        &arg_types,
        &f.data_type,
        f.nullable,
        conf.ansi,
        conf.zone,
    )
    .ok()?;
    let literals: Vec<Arg> = literals.into_iter().map(Arg::Scalar).collect();
    match bound.invoke(&literals, 1) {
        Ok(a) => Some(Ok(normalized(a))),
        Err(e) if e.error_class() == ErrorClass::KrishivUnsupportedFeature => None,
        Err(e) => Some(Err(e)),
    }
}

/// Splits the children into values, or the first error (evaluation order).
fn values(kids: Vec<Result<ArrayRef, KrishivError>>) -> Result<Vec<ArrayRef>, KrishivError> {
    kids.into_iter().collect()
}

fn operator(
    op: Builtin,
    f: &ResolvedFunction,
    kids: Vec<Result<ArrayRef, KrishivError>>,
    conf: Conf,
) -> Folded {
    match op {
        Builtin::And | Builtin::Or => return logic(op == Builtin::And, kids),
        Builtin::When => return when(f, kids),
        _ => {}
    }
    let args = match values(kids) {
        Ok(a) => a,
        Err(e) => return Some(Err(e)),
    };
    let out = fold_type(&f.data_type);
    match (op, args.as_slice()) {
        (
            Builtin::Add
            | Builtin::Subtract
            | Builtin::Multiply
            | Builtin::Divide
            | Builtin::Remainder,
            [l, r],
        ) => fold_ops::arithmetic(op, l, r, &out, conf.ansi, &conf.kernel.baseline()),
        (Builtin::IntegralDivide, [l, r]) => {
            fold_ops::integral_divide(l, r, conf.ansi, &conf.kernel.baseline())
        }
        (Builtin::Negative, [a]) => fold_ops::negate(a, conf.ansi, &conf.kernel.baseline()),
        (Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq, [l, r]) => {
            if fold_ops::is_null(l) || fold_ops::is_null(r) {
                return Some(Ok(fold_ops::bool_array(None)));
            }
            fold_ops::comparison(op, l, r, &conf.kernel.baseline())
        }
        (Builtin::Not, [a]) => {
            let v = fold_ops::boolean(a)?;
            Some(Ok(fold_ops::bool_array(v.map(|b| !b))))
        }
        (Builtin::IsNull, [a]) => Some(Ok(fold_ops::bool_array(Some(fold_ops::is_null(a))))),
        (Builtin::IsNotNull, [a]) => Some(Ok(fold_ops::bool_array(Some(!fold_ops::is_null(a))))),
        (Builtin::Concat, parts) => {
            if parts.iter().any(|p| p.data_type() == &ArrowType::Null) {
                return Some(Ok(new_null_array(&ArrowType::Utf8, 1)));
            }
            fold_ops::concat(parts)
        }
        _ => None,
    }
}

/// Kleene `AND`/`OR`, left operand first: a decided left operand skips the
/// right one (its error is not raised).
fn logic(and: bool, kids: Vec<Result<ArrayRef, KrishivError>>) -> Folded {
    let [l, r] = <[_; 2]>::try_from(kids).ok()?;
    let l = match l {
        Ok(l) => fold_ops::boolean(&l)?,
        Err(e) => return Some(Err(e)),
    };
    // `false AND x` and `true OR x` are decided by the left operand.
    if l == Some(!and) {
        return Some(Ok(fold_ops::bool_array(l)));
    }
    let r = match r {
        Ok(r) => fold_ops::boolean(&r)?,
        Err(e) => return Some(Err(e)),
    };
    let v = match (l, r) {
        (_, d) if d == Some(!and) => d,
        (None, _) | (_, None) => None,
        _ => Some(and),
    };
    Some(Ok(fold_ops::bool_array(v)))
}

/// `CASE WHEN c1 THEN v1 ... [ELSE e]`: the first true condition's value.
fn when(f: &ResolvedFunction, kids: Vec<Result<ArrayRef, KrishivError>>) -> Folded {
    let mut it = kids.into_iter();
    loop {
        let Some(c) = it.next() else {
            return Some(Ok(new_null_array(&fold_type(&f.data_type), 1)));
        };
        let Some(v) = it.next() else {
            return Some(c);
        };
        let c = match c {
            Ok(c) => fold_ops::boolean(&c)?,
            Err(e) => return Some(Err(e)),
        };
        if c == Some(true) {
            return Some(v);
        }
    }
}

/// The datetime functions the folder evaluates: the day arithmetic, the
/// date field functions (a precision such as `current_timestamp(dayofweek(DATE '1970-01-02'))`
/// is folded, as Spark evaluates it) and `extract`/`date_part`. Their results over dates
/// never read the session time zone; over timestamps they do, so those
/// stay unfolded (checked at the call). The clock and session functions
/// (`current_date`, `current_timestamp`, `localtimestamp`, `current_user`,
/// ...) read the query start or the user and never fold here: the folder
/// has neither, so Spark's foldable call stays unfolded for the executor.
fn is_foldable_datetime(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "date_add"
            | "dateadd"
            | "date_sub"
            | "datediff"
            | "date_diff"
            | "year"
            | "month"
            | "day"
            | "dayofmonth"
            | "dayofweek"
            | "weekday"
            | "dayofyear"
            | "quarter"
            | "weekofyear"
            | "extract"
            | "date_part"
            | "datepart"
    )
}

fn registry(
    name: &str,
    f: &ResolvedFunction,
    kids: Vec<Result<ArrayRef, KrishivError>>,
    conf: Conf,
) -> Folded {
    match name {
        "coalesce" | "ifnull" | "nvl" => {
            for k in kids {
                match k {
                    Ok(a) if fold_ops::is_null(&a) => {}
                    other => return Some(other),
                }
            }
            return Some(Ok(new_null_array(&fold_type(&f.data_type), 1)));
        }
        "if" => {
            let [c, a, b] = <[_; 3]>::try_from(kids).ok()?;
            return match c.map(|c| fold_ops::boolean(&c)) {
                Ok(Some(Some(true))) => Some(a),
                Ok(Some(_)) => Some(b),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            };
        }
        _ => {}
    }
    let constructor = conf.arrays && name.eq_ignore_ascii_case("array");
    if !constructor && !is_argument_pure(name) && !is_foldable_datetime(name) {
        return None;
    }
    let mut args = match values(kids) {
        Ok(a) => a,
        Err(e) => return Some(Err(e)),
    };
    // `array` binds arguments of one carrier; a folded cast to STRING may still be a view.
    if constructor {
        args = args.into_iter().map(normalized).collect();
    }
    super::fold_size::within_limit(name, &args)?;
    // The folder has no session time zone, so a datetime function over a
    // timestamp does not fold here (dates never read the zone). It stays
    // unfolded, for the executor to evaluate once.
    if is_foldable_datetime(name)
        && args
            .iter()
            .any(|a| matches!(a.data_type(), ArrowType::Timestamp(..)))
    {
        return None;
    }
    use krishiv_kernels::map::DedupPolicy;
    use krishiv_kernels::string::CharsetOptions;
    let policy = if conf.map_key_dedup_last_win {
        DedupPolicy::LastWin
    } else {
        DedupPolicy::Exception
    };
    let opts = BindOptions::new()
        .with_kernel(conf.kernel)
        .with_ansi(conf.ansi)
        .with_decimal_precision_loss(conf.decimal_loss)
        .with_map_key_dedup_policy(policy)
        .with_charset_options(CharsetOptions {
            java_charsets: conf.legacy_java_charsets,
            replace_malformed: conf.legacy_coding_error_action,
        });
    let bind: Vec<BindArg> = args.iter().cloned().map(BindArg::Literal).collect();
    let run = bind_scalar(name, &bind, &opts).and_then(|func| {
        let call: Vec<Arg> = args.into_iter().map(Arg::Scalar).collect();
        func.invoke(&call, 1)
    });
    match run {
        Ok(a) => Some(Ok(normalized(a))),
        // A binding the kernels lack is not a constant here, not an error.
        Err(e) if e.error_class() == ErrorClass::KrishivUnsupportedFeature => None,
        Err(e) => Some(Err(e)),
    }
}

/// Strings as `Utf8`, the carrier folding works on.
fn normalized(a: ArrayRef) -> ArrayRef {
    match a.data_type() {
        ArrowType::Utf8View => {
            let v = a.as_string_view();
            Arc::new(StringArray::from_iter(v.iter()))
        }
        ArrowType::LargeUtf8 => {
            let v = a.as_string::<i64>();
            Arc::new(StringArray::from_iter(v.iter()))
        }
        _ => a,
    }
}

/// A literal as a one-row array of its Spark type's carrier.
fn literal(l: &Literal) -> Option<ArrayRef> {
    Some(match l {
        Literal::Null(Some(t)) => new_null_array(&fold_type(t), 1),
        Literal::Null(None) => new_null_array(&ArrowType::Null, 1),
        Literal::Boolean(v) => Arc::new(BooleanArray::from(vec![*v])),
        Literal::Byte(v) => Arc::new(Int8Array::from(vec![*v])),
        Literal::Short(v) => Arc::new(Int16Array::from(vec![*v])),
        Literal::Integer(v) => Arc::new(Int32Array::from(vec![*v])),
        Literal::Long(v) => Arc::new(Int64Array::from(vec![*v])),
        Literal::Float(v) => Arc::new(Float32Array::from(vec![*v])),
        Literal::Double(v) => Arc::new(Float64Array::from(vec![*v])),
        Literal::Decimal {
            unscaled,
            data_type,
        } => Arc::new(
            Decimal128Array::from(vec![*unscaled])
                .with_precision_and_scale(
                    data_type.precision(),
                    i8::try_from(data_type.scale()).ok()?,
                )
                .ok()?,
        ),
        Literal::String(v) => Arc::new(StringArray::from(vec![v.as_str()])),
        Literal::Date(v) => Arc::new(Date32Array::from(vec![*v])),
        Literal::YearMonthInterval { months, .. } => {
            Arc::new(arrow_array::IntervalYearMonthArray::from(vec![*months]))
        }
        Literal::DayTimeInterval { micros, .. } => {
            Arc::new(arrow_array::DurationMicrosecondArray::from(vec![*micros]))
        }
        // Not foldable here: nested values never take part in constant
        // folding (a call over one stays a call).
        Literal::Array { .. }
        | Literal::KeyValueMap { .. }
        | Literal::Struct { .. }
        | Literal::Map(_)
        | Literal::Binary(_)
        | Literal::Timestamp(_)
        | Literal::TimestampNtz(_)
        | Literal::CalendarInterval { .. } => return None,
    })
}

/// The Arrow type a constant of `t` folds in: decimals stay on `Decimal128` here,
/// whatever carrier the query later runs on.
fn fold_type(t: &DataType) -> ArrowType {
    client_arrow_type(&t.to_arrow())
}

#[cfg(test)]
mod tests;
