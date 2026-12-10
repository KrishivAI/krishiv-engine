// SPDX-License-Identifier: Apache-2.0
//! `CAST` / `TRY_CAST` through the kernels' cast.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType as ArrowType;
use krishiv_kernels::cast::{CastMode as KernelMode, CastOptions, FixedOffset, cast};
use krishiv_plan::CastMode;
use krishiv_types::{DataType, DayTimeField, YearMonthField};

use super::nested_cast;
use super::strings::{from_view, to_view};
use super::{EvalEnv, Input, PhysExpr, Value};
use crate::error::Result;
use crate::planner::build::internal;

/// The canonical Arrow carrier of `t` when several Arrow types store one
/// Spark `STRING` or `BINARY` (`Utf8`/`LargeUtf8`/`Utf8View`, or
/// `Binary`/`LargeBinary`/`BinaryView`): the type
/// [`DataType::to_arrow`](krishiv_types::DataType::to_arrow) maps the Spark
/// type to. `None` for every other type.
///
/// This is the one place that decides the physical type of an expression
/// whose operands are the same Spark type in different Arrow encodings:
/// comparisons, `IN`/`BETWEEN`, `CASE` branches and join keys all coerce to
/// this carrier, so the kernel always sees one encoding. Where one side
/// already is the carrier it is kept (no copy for the view side); the other
/// side goes through a cast.
pub(crate) fn canonical_carrier(t: &ArrowType) -> Option<ArrowType> {
    match t {
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => Some(ArrowType::Utf8View),
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => {
            Some(ArrowType::BinaryView)
        }
        _ => None,
    }
}

/// `e` with its values in `to`, for an encoding-only change of carrier
/// (both the same Spark `STRING` or `BINARY`): `e` itself when it already
/// is `to`, else a cast. The cast keeps every value (an encoding change
/// cannot fail on the values; a batch over 2 GiB in a 32-bit carrier is
/// `UNSUPPORTED`, as for the string kernels).
///
/// # Errors
/// `INTERNAL_ERROR` when `to` is not the canonical carrier of `e`'s type:
/// this wraps encoding changes only, never Spark-visible casts.
pub(crate) fn coerce_to(
    e: Arc<dyn PhysExpr>,
    to: &ArrowType,
    env: &EvalEnv,
) -> Result<Arc<dyn PhysExpr>> {
    if e.data_type() == to {
        return Ok(e);
    }
    if canonical_carrier(e.data_type()) != Some(to.clone()) {
        return Err(internal(&format!(
            "a cast of {} to {to} is not an encoding change",
            e.data_type()
        )));
    }
    let mode = if env.ansi {
        CastMode::Ansi
    } else {
        CastMode::Legacy
    };
    let parts = parts(e.data_type(), to.clone(), mode, env)?;
    let nullable = e.nullable() || parts.mode != KernelMode::Ansi;
    Ok(Arc::new(Cast {
        e,
        parts,
        nullable,
        geography: None,
    }))
}

/// `(l, r)` with operands of one Spark `STRING` or `BINARY` in different
/// Arrow encodings both in the canonical carrier: sides already there are
/// kept, the others go through [`coerce_to`]. Operands of different Spark
/// types (or one untyped `NULL`) are returned unchanged, for the caller to
/// accept or reject as before.
pub(crate) fn unify(
    l: Arc<dyn PhysExpr>,
    r: Arc<dyn PhysExpr>,
    env: &EvalEnv,
) -> Result<(Arc<dyn PhysExpr>, Arc<dyn PhysExpr>)> {
    let (lt, rt) = (l.data_type().clone(), r.data_type().clone());
    if lt == rt {
        return Ok((l, r));
    }
    match (canonical_carrier(&lt), canonical_carrier(&rt)) {
        (Some(a), Some(b)) if a == b => Ok((coerce_to(l, &a, env)?, coerce_to(r, &a, env)?)),
        _ => Ok((l, r)),
    }
}

#[derive(Debug)]
struct Cast {
    e: Arc<dyn PhysExpr>,
    parts: CastParts,
    nullable: bool,
    /// The target is a geography: every value's coordinates must be
    /// geographic (a geometry of the same SRID casts to it).
    geography: Option<DataType>,
}

/// Whether a cast between `from` and `to` reads the session time zone.
fn needs_zone(from: &ArrowType, to: &ArrowType) -> bool {
    let zoned = |t: &ArrowType| matches!(t, ArrowType::Timestamp(_, Some(_)));
    let wall_clock = |t: &ArrowType| matches!(t, ArrowType::Timestamp(_, None));
    let element = |t: &ArrowType| match t {
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            Some(f.data_type().clone())
        }
        _ => None,
    };
    // A nested cast casts each element, entry or field: any of them may
    // read the zone (`array<timestamp>` to `array<string>`).
    if let (Some(f), Some(t)) = (element(from), element(to)) {
        return needs_zone(&f, &t);
    }
    // A nested value cast to text renders every timestamp inside it in
    // the session zone.
    if matches!(
        to,
        ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View
    ) && matches!(
        from,
        ArrowType::List(_)
            | ArrowType::LargeList(_)
            | ArrowType::FixedSizeList(..)
            | ArrowType::Map(..)
            | ArrowType::Struct(_)
    ) {
        return holds_zoned(from);
    }
    match (from, to) {
        (ArrowType::Map(f, _), ArrowType::Map(t, _)) => {
            return match (f.data_type(), t.data_type()) {
                (ArrowType::Struct(f), ArrowType::Struct(t)) => f
                    .iter()
                    .zip(t.iter())
                    .any(|(f, t)| needs_zone(f.data_type(), t.data_type())),
                _ => false,
            };
        }
        (ArrowType::Struct(f), ArrowType::Struct(t)) => {
            return f
                .iter()
                .zip(t.iter())
                .any(|(f, t)| needs_zone(f.data_type(), t.data_type()));
        }
        _ => {}
    }
    (zoned(from) && !matches!(to, ArrowType::Int64 | ArrowType::Timestamp(_, Some(_))))
        || (zoned(to) && !matches!(from, ArrowType::Int64 | ArrowType::Timestamp(_, Some(_))))
        || (wall_clock(from) && zoned(to))
        // A time of day cast to `TIMESTAMP_NTZ` takes today's date in the session zone.
        || (matches!(from, ArrowType::Time64(_)) && wall_clock(to))
}

/// Whether `t` is, or holds at any depth, a timestamp with a zone.
fn holds_zoned(t: &ArrowType) -> bool {
    match t {
        ArrowType::Timestamp(_, Some(_)) => true,
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            holds_zoned(f.data_type())
        }
        ArrowType::Map(f, _) => holds_zoned(f.data_type()),
        ArrowType::Struct(fields) => fields.iter().any(|f| holds_zoned(f.data_type())),
        _ => false,
    }
}

/// A cast's plan data, without its child: what [`NullIf`](super::cond::NullIf)
/// needs to cast an already-evaluated array.
#[derive(Debug, Clone)]
pub(super) struct CastParts {
    /// The result type.
    pub(super) to: ArrowType,
    /// The kernels' target: `Utf8` where the result is a `Utf8View` string.
    pub(super) kernel_to: ArrowType,
    pub(super) mode: KernelMode,
    pub(super) zone: krishiv_kernels::datetime::ZoneRef,
    /// The query start instant (microseconds since the epoch), which a time of
    /// day cast to `TIMESTAMP` takes its date from.
    pub(super) query_start: i64,
    /// Where the `time(p)` targets are: a time cast to `time(p)` drops the
    /// digits below `p` (a string cast keeps six, as Spark 4.2 does:
    /// `time_to_micros(cast('09:08:01.987654' as time(1)))` is
    /// 32881987654). Arrow's
    /// `Time64` does not carry `p`, so a nested target's precisions travel
    /// here.
    pub(super) precision: Precision,
    /// Whether a cast to `time(p)` from a non-time source cuts to `p` digits (Spark 4.3 on); before
    /// 4.3 it keeps six whatever `p`. The non-time sources are a string and (Spark 4.3 only, the
    /// analyzer refuses it before) a timestamp, which `Cast.castToTime` cuts to `p` too.
    pub(super) non_time_cut_to_p: bool,
}

/// Nanoseconds per microsecond: the `TIME(6)` unit a Spark 4.2 string cast
/// keeps.
const MICROS_UNIT: i64 = 1_000;

/// The `time(p)` precisions of a cast target, in the shape of the type.
#[derive(Debug, Clone, Default)]
pub(super) enum Precision {
    /// Nothing to truncate.
    #[default]
    None,
    /// A `time(p)`: nanoseconds per unit (`10^(9-p)`).
    Time(i64),
    /// A nanosecond `timestamp_ltz(p)` / `timestamp_ntz(p)`, `7 <= p <= 9`: nanoseconds per unit
    /// (`10^(9-p)`). Spark keeps `p` digits of the value, the floor (its nanoseconds within the
    /// microsecond are never negative).
    Stamp(i64),
    /// The element of an array.
    List(Box<Precision>),
    /// The key and value of a map.
    Map(Box<Precision>, Box<Precision>),
    /// The fields of a struct.
    Struct(Vec<Precision>),
}

impl Precision {
    /// The precisions inside `t`; `None` where no `time` occurs.
    pub(super) fn of(t: &DataType) -> Self {
        let p = match t {
            DataType::Time { precision } => {
                Self::Time(10_i64.pow(9 - u32::from(*precision).min(9)))
            }
            DataType::TimestampNanos { precision } | DataType::TimestampNtzNanos { precision } => {
                Self::Stamp(10_i64.pow(9 - u32::from(*precision).min(9)))
            }
            DataType::Array(a) => Self::List(Box::new(Self::of(a.element_type()))),
            DataType::Map(m) => Self::Map(
                Box::new(Self::of(m.key_type())),
                Box::new(Self::of(m.value_type())),
            ),
            DataType::Struct(s) => {
                Self::Struct(s.fields().iter().map(|f| Self::of(f.data_type())).collect())
            }
            _ => return Self::None,
        };
        if p.is_empty() { Self::None } else { p }
    }

    /// Whether no `time(p)` target needs truncating (none, or only `time(9)`: since Spark 4.3 a time may
    /// hold nanoseconds, so `time(6)` truncates too).
    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::None => true,
            Self::Time(unit) | Self::Stamp(unit) => *unit <= 1,
            Self::List(e) => e.is_empty(),
            Self::Map(k, v) => k.is_empty() && v.is_empty(),
            Self::Struct(f) => f.iter().all(Self::is_empty),
        }
    }

    /// Nanoseconds per unit of a `time(p)` target; 1 where there is none.
    fn unit(&self) -> i64 {
        match self {
            Self::Time(unit) => *unit,
            _ => 1,
        }
    }

    /// Nanoseconds per unit of a nanosecond `timestamp(p)` target; 1 where there is none.
    fn stamp_unit(&self) -> i64 {
        match self {
            Self::Stamp(unit) => *unit,
            _ => 1,
        }
    }

    /// The element of an array.
    pub(super) fn element(&self) -> Self {
        match self {
            Self::List(e) => (**e).clone(),
            _ => Self::None,
        }
    }

    /// The entries (key, value) of a map, as the struct they are stored as.
    pub(super) fn entries(&self) -> Self {
        match self {
            Self::Map(k, v) => Self::Struct(vec![(**k).clone(), (**v).clone()]),
            _ => Self::None,
        }
    }

    /// Field `i` of a struct.
    pub(super) fn field(&self, i: usize) -> Self {
        match self {
            Self::Struct(f) => f.get(i).cloned().unwrap_or_default(),
            _ => Self::None,
        }
    }
}

/// The cast of `from` to `to` in `mode`, with the session zone of `env`.
pub(super) fn parts(
    from: &ArrowType,
    to: ArrowType,
    mode: CastMode,
    env: &super::EvalEnv,
) -> Result<CastParts> {
    let mode = match mode {
        CastMode::Ansi => KernelMode::Ansi,
        CastMode::Legacy => KernelMode::Legacy,
        CastMode::Try => KernelMode::Try,
        _ => return Err(internal("a cast mode the analyzer did not pin")),
    };
    let zone = if needs_zone(from, &to) {
        env.zone_rules()?
    } else {
        krishiv_kernels::datetime::ZoneRef::Fixed(FixedOffset(0))
    };
    let kernel_to = match &to {
        ArrowType::Utf8View => ArrowType::Utf8,
        ArrowType::BinaryView => ArrowType::Binary,
        other => other.clone(),
    };
    Ok(CastParts {
        to,
        kernel_to,
        mode,
        zone,
        query_start: env.query_start_micros,
        precision: Precision::None,
        non_time_cut_to_p: env.kernels.spark_version() >= krishiv_kernels::SparkVersion::V4_3,
    })
}

impl CastParts {
    /// The cast of an element, value or field to `to`, in the same mode
    /// and zone.
    pub(super) fn child(&self, to: &ArrowType, precision: Precision) -> Self {
        let kernel_to = match to {
            ArrowType::Utf8View => ArrowType::Utf8,
            ArrowType::BinaryView => ArrowType::Binary,
            other => other.clone(),
        };
        Self {
            to: to.clone(),
            kernel_to,
            mode: self.mode,
            zone: self.zone.clone(),
            query_start: self.query_start,
            precision,
            non_time_cut_to_p: self.non_time_cut_to_p,
        }
    }
}

/// The session zone of a cast, with the query start instant for a time of day
/// cast to `TIMESTAMP`.
#[derive(Debug)]
struct ClockedZone<'a> {
    inner: &'a krishiv_kernels::datetime::ZoneRef,
    query_start: i64,
}

impl krishiv_kernels::datetime::TimeZoneRules for ClockedZone<'_> {
    fn offset_at_utc(&self, utc_seconds: i64) -> i32 {
        self.inner.offset_at_utc(utc_seconds)
    }

    fn offset_for_local(&self, local_seconds: i64) -> i32 {
        self.inner.offset_for_local(local_seconds)
    }

    fn legacy_offset_at_utc(&self, utc_seconds: i64) -> i32 {
        self.inner.legacy_offset_at_utc(utc_seconds)
    }

    fn region_id(&self) -> Option<&str> {
        self.inner.region_id()
    }

    fn query_start_micros(&self) -> Option<i64> {
        Some(self.query_start)
    }
}

/// `a` through `p`.
pub(super) fn apply(p: &CastParts, a: &ArrayRef) -> Result<ArrayRef> {
    // Every value of a `void` array is NULL, of any type.
    if a.data_type() == &ArrowType::Null {
        return Ok(arrow_array::new_null_array(&p.to, a.len()));
    }
    if nested_cast::is_nested(a.data_type()) || nested_cast::is_nested(&p.to) {
        return nested_cast::cast(p, a);
    }
    let input = from_view(a)?;
    let zone = ClockedZone {
        inner: &p.zone,
        query_start: p.query_start,
    };
    let opts = CastOptions {
        mode: p.mode,
        time_zone: &zone,
    };
    let out = cast(input.as_ref(), &p.kernel_to, &opts)?;
    // A `time(q)` cast to `time(p)` keeps `p` digits, and so does a string
    // cast from Spark 4.3 on (explicit, implicit or nested alike). Spark 4.2's
    // string cast keeps six digits whatever `p`: `cast('12:00:00.123456789'
    // as time(1))` is `12:00:00.123456`. The kernel reads nine.
    let out = match (input.data_type(), out.data_type()) {
        (from, ArrowType::Time64(_)) if p.precision.unit() > 1 => {
            use arrow_array::types::Time64NanosecondType;
            let unit = if p.non_time_cut_to_p || matches!(from, ArrowType::Time64(_)) {
                p.precision.unit()
            } else {
                MICROS_UNIT
            };
            Arc::new(
                out.as_primitive::<Time64NanosecondType>()
                    .unary::<_, Time64NanosecondType>(|v| v - v % unit),
            ) as ArrayRef
        }
        (_, ArrowType::Timestamp(arrow_schema::TimeUnit::Nanosecond, zone))
            if p.precision.stamp_unit() > 1 =>
        {
            use arrow_array::types::TimestampNanosecondType;
            let unit = p.precision.stamp_unit();
            // Flooring `i64::MIN` (or near it) leaves the carrier: `DATETIME_OVERFLOW`, NULL under `try_cast`.
            let src = out.as_primitive::<TimestampNanosecondType>();
            let mut floored = Vec::with_capacity(src.len());
            for (i, v) in src.iter().enumerate() {
                match v.map(|v| v.checked_sub(v.rem_euclid(unit))) {
                    None => floored.push(None),
                    Some(Some(f)) => floored.push(Some(f)),
                    Some(None) if p.mode == KernelMode::Try => floored.push(None),
                    Some(None) => {
                        return Err(krishiv_common::error::DatetimeOverflow {
                            operation: format!("cast to a nanosecond timestamp (row {i})"),
                        }
                        .into());
                    }
                }
            }
            Arc::new(
                arrow_array::PrimitiveArray::<TimestampNanosecondType>::from(floored)
                    .with_timezone_opt(zone.clone()),
            ) as ArrayRef
        }
        _ => out,
    };
    let out: ArrayRef = match (out.data_type(), &p.to) {
        (a, b) if a == b => out,
        (ArrowType::Timestamp(..), ArrowType::Timestamp(..)) => {
            let data = out.to_data().into_builder().data_type(p.to.clone());
            arrow_array::make_array(data.build().map_err(|e| internal(&e.to_string()))?)
        }
        _ => to_view(&out)?,
    };
    if out.data_type() != &p.to {
        return Err(internal(&format!(
            "a cast to {} produced {}",
            p.to,
            out.data_type()
        )));
    }
    Ok(out)
}

/// The cast of `e` to `to`. `forced` is whether the cast may yield NULL from a non-NULL value
/// (`krishiv_plan::analyzer::cast_may_yield_null` of the Spark source type), the flag the plan
/// types the cast with; `None` when the source type is not known from the expression, which
/// counts every legacy and `TRY_CAST` cast as nullable.
pub(super) fn compile(
    e: Arc<dyn PhysExpr>,
    to: &DataType,
    mode: CastMode,
    forced: Option<bool>,
    input: Input<'_>,
) -> Result<Arc<dyn PhysExpr>> {
    let mut parts = parts(e.data_type(), to.to_arrow(), mode, input.env)?;
    parts.precision = Precision::of(to);
    // Spark's `Cast.nullable` (the plan's flag) where the source type is known: a union's
    // branches must agree with it (an unfolded `CAST(array() AS ARRAY<INT>)` beside a
    // non-null array). Otherwise every cast to a narrower or textual type can produce NULL
    // in legacy and `TRY_CAST` modes; ANSI keeps the input's nullability.
    let nullable = e.nullable() || forced.unwrap_or(parts.mode != KernelMode::Ansi);
    let geography = holds_geography(to).then(|| to.clone());
    Ok(Arc::new(Cast {
        e,
        parts,
        nullable,
        geography,
    }))
}

/// Whether `t` is, or holds, a geography.
fn holds_geography(t: &DataType) -> bool {
    match t {
        DataType::Geography { .. } => true,
        DataType::Array(a) => holds_geography(a.element_type()),
        DataType::Map(m) => holds_geography(m.key_type()) || holds_geography(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| holds_geography(f.data_type())),
        _ => false,
    }
}

/// The part of `values` the offsets of a (possibly sliced) list or map point
/// at.
fn visible<O>(values: &ArrayRef, offsets: &arrow_buffer::OffsetBuffer<O>) -> ArrayRef
where
    O: arrow_array::OffsetSizeTrait,
{
    let o = offsets.as_ref();
    let (Some(first), Some(last)) = (o.first(), o.last()) else {
        return Arc::clone(values);
    };
    let (start, end) = (first.as_usize(), last.as_usize());
    values.slice(start, end.saturating_sub(start))
}

/// `col` with the rows of a NULL parent marked NULL too.
fn under_parent_nulls(col: &ArrayRef, parent: Option<&arrow_buffer::NullBuffer>) -> ArrayRef {
    let Some(parent) = parent else {
        return Arc::clone(col);
    };
    let nulls = arrow_buffer::NullBuffer::union(col.nulls(), Some(parent));
    let built = col.to_data().into_builder().nulls(nulls).build();
    built.map_or_else(|_| Arc::clone(col), arrow_array::make_array)
}

/// `check_geography` on every geography inside `a`, of the Spark type `t`.
fn check_geography_in(a: &ArrayRef, t: &DataType) -> Result<()> {
    use arrow_array::cast::AsArray;
    if !holds_geography(t) {
        return Ok(());
    }
    match t {
        DataType::Geography { .. } => check_geography(a),
        DataType::Array(e) => {
            // Only the elements the visible rows point at: a sliced list keeps
            // the whole backing values array.
            let values = if let Some(l) = a.as_list_opt::<i32>() {
                let o = l.offsets();
                visible(l.values(), o)
            } else if let Some(l) = a.as_list_opt::<i64>() {
                let o = l.offsets();
                visible(l.values(), o)
            } else if let Some(l) = a.as_list_view_opt::<i32>() {
                Arc::clone(l.values())
            } else if let Some(l) = a.as_list_view_opt::<i64>() {
                Arc::clone(l.values())
            } else {
                return Err(internal("a cast to an array of geography of a non-list"));
            };
            check_geography_in(&values, e.element_type())
        }
        DataType::Map(m) => {
            let Some(map) = a.as_map_opt() else {
                return Err(internal("a cast to a map of geography of a non-map"));
            };
            check_geography_in(&visible(map.keys(), map.offsets()), m.key_type())?;
            check_geography_in(&visible(map.values(), map.offsets()), m.value_type())
        }
        DataType::Struct(s) => {
            let Some(st) = a.as_struct_opt() else {
                return Err(internal("a cast to a struct of geography of a non-struct"));
            };
            for (col, f) in st.columns().iter().zip(s.fields()) {
                // A field under a NULL struct is no logical value.
                let col = under_parent_nulls(col, st.nulls());
                check_geography_in(&col, f.data_type())?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// `TRY_CAST`: `a` with every row that holds an invalid geography (of the
/// Spark type `t`) replaced by NULL; valid rows are kept.
fn null_invalid_geography(a: &ArrayRef, t: &DataType) -> Result<ArrayRef> {
    // `take` of one row copies only that row's list elements; a `slice` of a
    // list keeps the whole backing values array, so one invalid element would
    // null every row.
    let keep: arrow_array::BooleanArray = (0..a.len())
        .map(|i| {
            let idx = arrow_array::UInt64Array::from(vec![i as u64]);
            let row = arrow_select::take::take(a.as_ref(), &idx, None)
                .map_err(|e| internal(&e.to_string()))?;
            Ok(Some(check_geography_in(&row, t).is_ok()))
        })
        .collect::<Result<_>>()?;
    let nulls = arrow_array::new_null_array(a.data_type(), a.len());
    arrow_select::zip::zip(&keep, a, &nulls).map_err(|e| internal(&e.to_string()))
}

/// Fails with `WKB_PARSE_ERROR` on a value of `spatial` (the struct of a
/// geometry or geography) with a coordinate outside longitude and latitude.
fn check_geography(spatial: &ArrayRef) -> Result<()> {
    use krishiv_types::geo::{ByteOrder, SpatialKind, rewrite};
    let wkb = spatial
        .as_struct_opt()
        .and_then(|s| s.column(1).as_binary_view_opt().map(|w| (s, w)));
    let Some((s, wkb)) = wkb else {
        return Err(internal(
            "a cast to geography of a value that is no spatial struct",
        ));
    };
    // The SRID column: a value taken from `GEOMETRY(ANY)` may carry any SRID.
    let Some(srids) = s
        .column(0)
        .as_primitive_opt::<arrow_array::types::Int32Type>()
    else {
        return Err(internal("a spatial value whose SRID child is not Int32"));
    };
    for row in (0..s.len()).filter(|r| s.is_valid(*r)) {
        if srids.is_valid(row) {
            krishiv_types::geo::check_geographic_srid(srids.value(row))?;
        }
        rewrite(wkb.value(row), SpatialKind::Geography, ByteOrder::Ndr)?;
    }
    Ok(())
}

/// `CAST(interval AS STRING)`. The Arrow carrier has no fields, so the
/// source's Spark type comes along.
#[derive(Debug)]
struct IntervalToString {
    e: Arc<dyn PhysExpr>,
    from: DataType,
}

pub(super) fn interval_to_string(e: Arc<dyn PhysExpr>, from: DataType) -> Arc<dyn PhysExpr> {
    Arc::new(IntervalToString { e, from })
}

/// `a`, of the interval type `from`, as `CAST(.. AS STRING)` writes it.
pub(super) fn render_interval(from: &DataType, a: &dyn Array) -> Result<ArrayRef> {
    use arrow_array::types::{ArrowPrimitiveType, DurationMicrosecondType, IntervalYearMonthType};
    use arrow_array::{PrimitiveArray, StringViewArray, builder::StringViewBuilder};
    use krishiv_types::interval::{calendar_string, write_day_time, write_year_month};

    /// The rendered rows, through one reused buffer.
    fn rendered<T: ArrowPrimitiveType>(
        a: &PrimitiveArray<T>,
        write: impl Fn(&mut String, T::Native),
    ) -> StringViewArray {
        let mut out = StringViewBuilder::with_capacity(a.len());
        let mut text = String::new();
        for v in a {
            match v {
                Some(v) => {
                    text.clear();
                    write(&mut text, v);
                    out.append_value(&text);
                }
                None => out.append_null(),
            }
        }
        out.finish()
    }

    let out = match (from, a.data_type()) {
        (DataType::YearMonthInterval { start, end }, ArrowType::Interval(_)) => {
            rendered(a.as_primitive::<IntervalYearMonthType>(), |text, m| {
                write_year_month(text, m, *start, *end);
            })
        }
        (DataType::DayTimeInterval { start, end }, ArrowType::Duration(_)) => {
            rendered(a.as_primitive::<DurationMicrosecondType>(), |text, m| {
                write_day_time(text, m, *start, *end);
            })
        }
        (DataType::CalendarInterval, t) if krishiv_types::arrow::is_calendar_struct(t) => {
            let c = krishiv_types::calendar::Calendars::of(a)
                .ok_or_else(|| internal("a calendar interval that is not one"))?;
            c.iter()
                .map(|v| v.map(|v| calendar_string(v.months, v.days, v.micros)))
                .collect::<StringViewArray>()
        }
        (from, carrier) => {
            return Err(internal(&format!("a {from} value carried as {carrier}")));
        }
    };
    Ok(Arc::new(out))
}

/// The microseconds a day-time type with this end field keeps a multiple of;
/// SECOND keeps its fraction.
const fn micro_step(end: DayTimeField) -> i64 {
    match end {
        DayTimeField::Day => 86_400_000_000,
        DayTimeField::Hour => 3_600_000_000,
        DayTimeField::Minute => 60_000_000,
        DayTimeField::Second => 1,
    }
}

/// An interval column of type `to`, without what is below `to`'s end field.
pub(super) fn truncate_interval(to: &DataType, a: &dyn Array) -> Result<ArrayRef> {
    use krishiv_kernels::interval::{truncate_day_time, truncate_year_month};
    Ok(match to {
        DataType::YearMonthInterval { end, .. } => {
            let unit = i32::try_from(month_unit(*end)).map_err(|e| internal(&e.to_string()))?;
            Arc::new(truncate_year_month(a.as_primitive(), unit))
        }
        DataType::DayTimeInterval { end, .. } => {
            Arc::new(truncate_day_time(a.as_primitive(), micro_step(*end)))
        }
        // A calendar interval has no fields to cut.
        DataType::CalendarInterval => arrow_array::make_array(a.to_data()),
        other => return Err(internal(&format!("truncating a {other} as an interval"))),
    })
}

impl PhysExpr for IntervalToString {
    fn data_type(&self) -> &ArrowType {
        &ArrowType::Utf8View
    }

    fn is_constant(&self) -> bool {
        self.e.is_constant()
    }

    fn nullable(&self) -> bool {
        self.e.nullable()
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        let v = self.e.eval(batch, partition)?;
        let out = render_interval(&self.from, v.array().as_ref())?;
        Ok(match v {
            Value::Scalar(_) => Value::Scalar(out),
            Value::Array(_) => Value::Array(out),
        })
    }
}

/// A cast from or to a year-month or day-time interval other than to a string,
/// or from a string to a calendar interval.
pub(super) fn is_interval_cast(from: Option<&DataType>, to: &DataType) -> bool {
    let ansi = |t: &DataType| {
        matches!(
            t,
            DataType::YearMonthInterval { .. } | DataType::DayTimeInterval { .. }
        )
    };
    from.is_some_and(ansi) && *to != DataType::String
        || ansi(to)
        || (*to == DataType::CalendarInterval && from.is_none())
}

/// The size of a year-month type's end field, in months.
const fn month_unit(end: YearMonthField) -> i64 {
    match end {
        YearMonthField::Year => 12,
        YearMonthField::Month => 1,
    }
}

/// The size of a day-time type's end field, in microseconds.
const fn micro_unit(end: DayTimeField) -> i64 {
    match end {
        DayTimeField::Day => 86_400_000_000,
        DayTimeField::Hour => 3_600_000_000,
        DayTimeField::Minute => 60_000_000,
        DayTimeField::Second => 1_000_000,
    }
}

/// A cast from or to an ANSI interval (`is_interval_cast`). The source type is
/// `None` for a number or a string.
#[derive(Debug)]
struct IntervalCast {
    e: Arc<dyn PhysExpr>,
    from: Option<DataType>,
    to: DataType,
    arrow: ArrowType,
    try_cast: bool,
}

pub(super) fn interval_cast(
    e: Arc<dyn PhysExpr>,
    from: Option<DataType>,
    to: &DataType,
    mode: CastMode,
) -> Result<Arc<dyn PhysExpr>> {
    Ok(Arc::new(IntervalCast {
        e,
        from,
        to: to.clone(),
        arrow: to.to_arrow(),
        try_cast: mode == CastMode::Try,
    }))
}

impl IntervalCast {
    fn apply(&self, a: &ArrayRef) -> Result<ArrayRef> {
        use krishiv_kernels::interval_cast as k;
        if a.data_type() == &ArrowType::Null {
            return Ok(arrow_array::new_null_array(&self.arrow, a.len()));
        }
        let render = |v: i64| match &self.from {
            Some(DataType::YearMonthInterval { start, end }) => {
                let months = i32::try_from(v).unwrap_or_default();
                krishiv_types::interval::year_month_string(months, *start, *end)
            }
            Some(DataType::DayTimeInterval { start, end }) => {
                krishiv_types::interval::day_time_string(v, *start, *end)
            }
            _ => v.to_string(),
        };
        let from_name = self
            .from
            .as_ref()
            .map_or_else(|| type_name_of(a.data_type()), DataType::sql);
        let to_name = self.to.sql();
        let names = k::CastNames {
            from: &from_name,
            to: &to_name,
            text: &render,
        };
        let out: ArrayRef =
            match (&self.from, &self.to) {
                (Some(DataType::YearMonthInterval { .. }), DataType::YearMonthInterval { .. })
                | (Some(DataType::DayTimeInterval { .. }), DataType::DayTimeInterval { .. }) => {
                    truncate_interval(&self.to, a.as_ref())?
                }
                (Some(from), to) => {
                    let unit = match from {
                        DataType::YearMonthInterval { end, .. } => month_unit(*end),
                        DataType::DayTimeInterval { end, .. } => micro_unit(*end),
                        other => return Err(internal(&format!("an interval cast of {other:?}"))),
                    };
                    match to {
                        DataType::Decimal(_) => {
                            k::interval_to_decimal(a.as_ref(), unit, &self.arrow, self.try_cast)?
                        }
                        _ => k::interval_to_integral(
                            a.as_ref(),
                            unit,
                            &self.arrow,
                            self.try_cast,
                            names,
                        )?,
                    }
                }
                (None, to)
                    if matches!(
                        a.data_type(),
                        ArrowType::Utf8 | ArrowType::Utf8View | ArrowType::LargeUtf8
                    ) =>
                {
                    string_to_interval(a, to, self.try_cast)?
                }
                (None, DataType::YearMonthInterval { end, .. }) => Arc::new(
                    k::number_to_year_month(a.as_ref(), month_unit(*end), self.try_cast, names)?,
                ),
                (None, DataType::DayTimeInterval { end, .. }) => Arc::new(k::number_to_day_time(
                    a.as_ref(),
                    micro_unit(*end),
                    self.try_cast,
                    names,
                )?),
                (None, other) => return Err(internal(&format!("an interval cast to {other:?}"))),
            };
        Ok(out)
    }
}

/// A string column as `to`. A string that is no calendar interval is NULL in
/// every mode; for an ANSI interval only `TRY_CAST` gives NULL.
fn string_to_interval(a: &ArrayRef, to: &DataType, try_cast: bool) -> Result<ArrayRef> {
    use arrow_array::builder::{DurationMicrosecondBuilder, IntervalYearMonthBuilder};
    use krishiv_types::interval_parse::{cast_to_day_time, cast_to_year_month, parse_string};
    let view = to_view(a)?;
    let strings = view.as_string_view();
    Ok(match to {
        DataType::YearMonthInterval { start, end } => {
            let mut out = IntervalYearMonthBuilder::with_capacity(strings.len());
            for v in strings {
                match v.map(|s| cast_to_year_month(s, *start, *end)) {
                    Some(Ok(m)) => out.append_value(m),
                    Some(Err(e)) if !try_cast => return Err(e),
                    _ => out.append_null(),
                }
            }
            Arc::new(out.finish())
        }
        DataType::DayTimeInterval { start, end } => {
            let mut out = DurationMicrosecondBuilder::with_capacity(strings.len());
            for v in strings {
                match v.map(|s| cast_to_day_time(s, *start, *end)) {
                    Some(Ok(m)) => out.append_value(m),
                    Some(Err(e)) if !try_cast => return Err(e),
                    _ => out.append_null(),
                }
            }
            Arc::new(out.finish())
        }
        DataType::CalendarInterval => {
            krishiv_types::calendar::calendar_array(strings.into_iter().map(|v| {
                match v.map(parse_string) {
                    Some(Ok((c, _))) => Some(krishiv_types::calendar::CalendarValue::new(
                        c.months, c.days, c.micros,
                    )),
                    _ => None,
                }
            }))
        }
        other => return Err(internal(&format!("a string cast to {other:?}"))),
    })
}

/// Spark's SQL name of a number's Arrow type, for `CAST_OVERFLOW`.
fn type_name_of(t: &ArrowType) -> String {
    match t {
        ArrowType::Int8 => "TINYINT".to_owned(),
        ArrowType::Int16 => "SMALLINT".to_owned(),
        ArrowType::Int32 => "INT".to_owned(),
        ArrowType::Int64 => "BIGINT".to_owned(),
        ArrowType::Decimal64(p, s) | ArrowType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        other => other.to_string(),
    }
}

impl PhysExpr for IntervalCast {
    fn data_type(&self) -> &ArrowType {
        &self.arrow
    }

    fn is_constant(&self) -> bool {
        self.e.is_constant()
    }

    fn nullable(&self) -> bool {
        // A string that is no calendar interval is NULL in every mode.
        self.e.nullable() || self.try_cast || self.to == DataType::CalendarInterval
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        let v = self.e.eval(batch, partition)?;
        let out = self.apply(v.array())?;
        Ok(match v {
            Value::Scalar(_) => Value::Scalar(out),
            Value::Array(_) => Value::Array(out),
        })
    }
}

impl PhysExpr for Cast {
    fn data_type(&self) -> &ArrowType {
        &self.parts.to
    }

    fn is_constant(&self) -> bool {
        self.e.is_constant()
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        let v = self.e.eval(batch, partition)?;
        let mut out = apply(&self.parts, v.array())?;
        if let Some(to) = &self.geography
            && check_geography_in(&out, to).is_err()
        {
            if self.parts.mode != KernelMode::Try {
                check_geography_in(&out, to)?;
            }
            out = null_invalid_geography(&out, to)?;
        }
        Ok(match v {
            Value::Scalar(_) => Value::Scalar(out),
            Value::Array(_) => Value::Array(out),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::{
        ArrayRef, BinaryArray, Int32Array, LargeStringArray, RecordBatch, StringArray,
        StringViewArray,
    };
    use arrow_schema::{DataType as ArrowType, Field, Schema};
    use krishiv_common::config::Config;

    use super::super::{EvalEnv, PhysExpr, Value};
    use super::{Precision, apply, canonical_carrier, coerce_to, parts, unify};
    use crate::error::Result;
    use krishiv_plan::CastMode;
    use krishiv_types::DataType;

    /// An input column.
    #[derive(Debug)]
    struct Col(usize, ArrowType);

    impl PhysExpr for Col {
        fn data_type(&self) -> &ArrowType {
            &self.1
        }

        fn nullable(&self) -> bool {
            true
        }

        fn eval(&self, batch: &RecordBatch, _partition: u32) -> Result<Value> {
            Ok(Value::Array(Arc::clone(batch.column(self.0))))
        }
    }

    fn env() -> EvalEnv {
        EvalEnv::new(&Config::new(), Arc::from("test"))
    }

    /// A batch with one column per string and binary carrier.
    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("u", ArrowType::Utf8, true),
            Field::new("l", ArrowType::LargeUtf8, true),
            Field::new("v", ArrowType::Utf8View, true),
            Field::new("b", ArrowType::Binary, true),
            Field::new("bv", ArrowType::BinaryView, true),
            Field::new("i", ArrowType::Int32, true),
        ]));
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
                Arc::new(LargeStringArray::from(vec![Some("b"), None])),
                Arc::new(StringViewArray::from(vec![Some("c"), None])),
                Arc::new(BinaryArray::from(vec![Some(&b"d"[..]), None])),
                Arc::new(arrow_array::BinaryViewArray::from(vec![
                    Some(&b"e"[..]),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![Some(1), None])),
            ],
        )
        .unwrap()
    }

    fn col(index: usize, data_type: ArrowType) -> Arc<dyn PhysExpr> {
        Arc::new(Col(index, data_type))
    }

    /// Every string carrier maps to `Utf8View`, every binary one to
    /// `BinaryView`, and nothing else maps anywhere.
    #[test]
    fn canonical_carriers() {
        use ArrowType as T;
        for (t, want) in [
            (T::Utf8, Some(T::Utf8View)),
            (T::LargeUtf8, Some(T::Utf8View)),
            (T::Utf8View, Some(T::Utf8View)),
            (T::Binary, Some(T::BinaryView)),
            (T::LargeBinary, Some(T::BinaryView)),
            (T::BinaryView, Some(T::BinaryView)),
            (T::Int32, None),
            (T::Boolean, None),
            (T::Null, None),
            // A dictionary is not an encoding of the value type here.
            (T::Dictionary(Box::new(T::Int32), Box::new(T::Utf8)), None),
        ] {
            assert_eq!(canonical_carrier(&t), want, "{t}");
        }
    }

    /// A cast to `timestamp_ntz(p)` / `timestamp_ltz(p)`, `p` in 7..=9, keeps `p` digits of the value,
    /// the floor (Spark 4.3: `unix_nanos(cast('...123456789' as timestamp_ntz(7)))` ends in `700`;
    /// `1960-01-01 00:00:00.000000001` as `timestamp_ntz(7)` is `1960-01-01 00:00:00`), from a string
    /// and from a wider nanosecond timestamp alike.
    #[test]
    fn nanosecond_timestamp_targets_keep_p_digits() {
        use arrow_array::Array as _;
        use arrow_array::types::TimestampNanosecondType;
        let env = env();
        let strings: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![
            Some("2020-01-01 13:24:35.123456789"),
            Some("1960-01-01 00:00:00.000000001"),
            None,
        ]));
        let ntz = ArrowType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None);
        let mut nines = parts(&ArrowType::Utf8, ntz.clone(), CastMode::Ansi, &env).unwrap();
        nines.precision = Precision::of(&DataType::TimestampNtzNanos { precision: 9 });
        let full = apply(&nines, &strings).unwrap();
        for (p, want) in [
            (7, [1_577_885_075_123_456_700_i64, -315_619_200_000_000_000]),
            (8, [1_577_885_075_123_456_780, -315_619_200_000_000_000]),
            (9, [1_577_885_075_123_456_789, -315_619_199_999_999_999]),
        ] {
            let to = DataType::TimestampNtzNanos { precision: p };
            for (from, input) in [(ArrowType::Utf8, &strings), (ntz.clone(), &full)] {
                let mut cast = parts(&from, ntz.clone(), CastMode::Ansi, &env).unwrap();
                cast.precision = Precision::of(&to);
                let got = apply(&cast, input).unwrap();
                let got = got.as_primitive::<TimestampNanosecondType>();
                assert_eq!(&got.values()[..2], &want, "p {p} from {from}");
                assert!(got.is_null(2));
            }
        }
    }

    /// `coerce_to` keeps the carrier (no copy) and converts the other
    /// carriers with their values kept; anything else is an engine bug.
    #[test]
    fn coerce_to_converts_encodings_only() {
        let env = env();
        let batch = batch();
        let view = col(2, ArrowType::Utf8View);
        assert!(Arc::ptr_eq(
            &coerce_to(Arc::clone(&view), &ArrowType::Utf8View, &env).unwrap(),
            &view
        ));
        for (index, from, values) in [
            (0, ArrowType::Utf8, vec![Some("a"), None]),
            (1, ArrowType::LargeUtf8, vec![Some("b"), None]),
        ] {
            let e = coerce_to(col(index, from), &ArrowType::Utf8View, &env).unwrap();
            assert_eq!(e.data_type(), &ArrowType::Utf8View);
            let got = e.eval(&batch, 0).unwrap().into_array(2).unwrap();
            assert_eq!(got.as_string_view().iter().collect::<Vec<_>>(), values);
        }
        let e = coerce_to(col(3, ArrowType::Binary), &ArrowType::BinaryView, &env).unwrap();
        let got = e.eval(&batch, 0).unwrap().into_array(2).unwrap();
        assert_eq!(
            got.as_binary_view().iter().collect::<Vec<_>>(),
            vec![Some(&b"d"[..]), None]
        );
        // A different Spark type is not an encoding change.
        assert!(coerce_to(col(5, ArrowType::Int32), &ArrowType::Utf8View, &env).is_err());
        assert!(coerce_to(col(0, ArrowType::Utf8), &ArrowType::BinaryView, &env).is_err());
    }

    /// `coerce_to` without ANSI keeps the values too: the encoding change
    /// itself never depends on the session mode.
    #[test]
    fn coerce_to_in_legacy_mode_keeps_values() {
        let mut config = Config::new();
        config.set("spark.sql.ansi.enabled", "false").unwrap();
        let env = EvalEnv::new(&config, Arc::from("test"));
        let batch = batch();
        let e = coerce_to(col(0, ArrowType::Utf8), &ArrowType::Utf8View, &env).unwrap();
        assert_eq!(e.data_type(), &ArrowType::Utf8View);
        let got = e.eval(&batch, 0).unwrap().into_array(2).unwrap();
        assert_eq!(
            got.as_string_view().iter().collect::<Vec<_>>(),
            vec![Some("a"), None]
        );
    }

    /// `unify` puts one Spark type's two encodings in the canonical
    /// carrier and leaves everything else for the caller to reject.
    #[test]
    fn unify_meets_mixed_encodings_in_the_view() {
        let env = env();
        let batch = batch();
        let (l, r) = unify(col(0, ArrowType::Utf8), col(2, ArrowType::Utf8View), &env).unwrap();
        assert_eq!(l.data_type(), &ArrowType::Utf8View);
        assert_eq!(r.data_type(), &ArrowType::Utf8View);
        for (e, want) in [(&l, [Some("a"), None]), (&r, [Some("c"), None])] {
            let got = e.eval(&batch, 0).unwrap().into_array(2).unwrap();
            assert_eq!(got.as_string_view().iter().collect::<Vec<_>>(), want);
        }
        // Equal types pass through untouched.
        let (l, r) = unify(col(0, ArrowType::Utf8), col(0, ArrowType::Utf8), &env).unwrap();
        assert_eq!(
            (l.data_type(), r.data_type()),
            (&ArrowType::Utf8, &ArrowType::Utf8)
        );
        // Different Spark types are not unified: the caller's check fails.
        let (l, r) = unify(col(5, ArrowType::Int32), col(0, ArrowType::Utf8), &env).unwrap();
        assert_eq!(
            (l.data_type(), r.data_type()),
            (&ArrowType::Int32, &ArrowType::Utf8)
        );
        // Neither side is a string or binary carrier.
        let (l, r) = unify(col(5, ArrowType::Int32), col(5, ArrowType::Int32), &env).unwrap();
        assert_eq!(
            (l.data_type(), r.data_type()),
            (&ArrowType::Int32, &ArrowType::Int32)
        );
    }
}
