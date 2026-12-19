// SPDX-License-Identifier: Apache-2.0
//! The frequent-items aggregates `approx_top_k`, `approx_top_k_accumulate` and `approx_top_k_combine`: Spark's
//! `ApproxTopK`, `ApproxTopKAccumulate` and `ApproxTopKCombine` at tag v4.2.0 (`ApproxTopKAggregates.scala`), over
//! the port of datasketches-java's `ItemsSketch` in `krishiv_functions::sketch::approx_top_k`.
//!
//! A group keeps Spark's `ApproxTopKAggregateBuffer` (the sketch and a NULL count) over the item type. The partial
//! state of `approx_top_k` and `approx_top_k_accumulate` is the buffer's bytes; that of `approx_top_k_combine` is
//! Spark's `CombineInternal.serialize` (big-endian `maxItemsTracked`, the item DDL's length and UTF-8 bytes, then the
//! buffer), so a combine checks sizes and item types across partials as Spark does. A combine group that saw no
//! sketch writes zero bytes, which merge skips.
//!
//! Spark's final aggregate merges each partial buffer into a fresh one, and a merge re-adds items in slot order
//! (and can purge again), so the result of a purged sketch depends on it. A group that folded raw rows is therefore
//! merged into a fresh buffer once before it is evaluated, so a one-phase plan gives the bytes of Spark 4.2.0's
//! two-phase one.
//!
//! A NULL input row of `approx_top_k_combine` is skipped (Spark fails on it with a null pointer).
//!
//! A group is charged a header plus, for each distinct item, its slot in the map's three vectors (which double) and,
//! for strings, the string bytes seen; recomputed for each group a fold touched.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, StringArray,
    StringViewArray, StructArray, make_array, new_null_array,
};
use arrow_schema::{DataType, Fields};
use krishiv_common::error::{
    ApproxTopKSketchSizeNotMatch, ApproxTopKSketchTypeNotMatch, KrishivError,
};
use krishiv_functions::registry::approx_top_k::{MAX_ITEMS_TRACKED_LIMIT, VOID_MAX_ITEMS_TRACKED};
use krishiv_functions::sketch::approx_top_k::{
    ItemSerDe, JavaDouble, JavaFloat, JavaItem, SparkDecimal, TopKBuffer, lg_max_map_size,
};

use super::hll_sketch::BinaryRows;
use crate::error::{Result, internal};

/// Header and bookkeeping bytes charged for a buffer.
const OVERHEAD: usize = 512;

/// Map bytes of a slot besides the item: its count (8) and state (2), doubled by the vectors' growth.
const SLOT: usize = 2 * (8 + 2);

/// Which aggregate, with its constant sizes (checked when the aggregate was planned).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TopKOp {
    /// `approx_top_k(expr, k, maxItemsTracked)`.
    Agg {
        /// How many items the result keeps.
        k: i32,
        /// `maxItemsTracked`.
        max: i32,
    },
    /// `approx_top_k_accumulate(expr, maxItemsTracked)`.
    Accumulate {
        /// `maxItemsTracked`.
        max: i32,
    },
    /// `approx_top_k_combine(state[, maxItemsTracked])`; `None` when no size is given.
    Combine {
        /// `maxItemsTracked`, if given.
        max: Option<i32>,
    },
}

impl TopKOp {
    /// The Spark function's name, for errors.
    fn name(self) -> &'static str {
        match self {
            Self::Agg { .. } => "approx_top_k",
            Self::Accumulate { .. } => "approx_top_k_accumulate",
            Self::Combine { .. } => "approx_top_k_combine",
        }
    }

    /// The `lg` of a fresh buffer's largest map (`calMaxMapSize`); a combine without a size takes the limit's.
    fn lg(self) -> u32 {
        match self {
            Self::Agg { max, .. } | Self::Accumulate { max } | Self::Combine { max: Some(max) } => {
                lg_max_map_size(max)
            }
            Self::Combine { max: None } => lg_max_map_size(MAX_ITEMS_TRACKED_LIMIT),
        }
    }

    /// Whether the argument holds sketch states.
    pub(crate) fn takes_sketches(self) -> bool {
        matches!(self, Self::Combine { .. })
    }
}

/// An item type the sketch counts, from the Arrow type of the items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bool,
    Byte,
    Short,
    /// `int` and `date`.
    Int,
    /// `bigint`, `timestamp` and `timestamp_ntz`.
    Long,
    Float,
    Double,
    /// Every string type, collated ones included.
    Str,
    Decimal(u8, u8),
}

impl Kind {
    fn of(t: &DataType) -> Option<Self> {
        Some(match t {
            DataType::Boolean => Self::Bool,
            DataType::Int8 => Self::Byte,
            DataType::Int16 => Self::Short,
            DataType::Int32 | DataType::Date32 => Self::Int,
            DataType::Int64 | DataType::Timestamp(..) => Self::Long,
            DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Self::Str,
            DataType::Decimal128(p, s) => Self::Decimal(*p, u8::try_from(*s).ok()?),
            _ => return None,
        })
    }
}

/// Whether the sketch counts items of Arrow type `t`.
pub(crate) fn item_supported(t: &DataType) -> bool {
    Kind::of(t).is_some()
}

/// The Arrow type of `rule(item)`, a registry type rule over the item type (`result_type` or `state_type`).
pub(crate) fn typed(
    item: &DataType,
    rule: fn(krishiv_types::DataType) -> krishiv_types::DataType,
) -> Result<DataType> {
    let t = krishiv_types::DataType::from_arrow(item)
        .map_err(|e| internal(format!("approx_top_k over items of type {item:?}: {e}")))?;
    Ok(rule(t).to_arrow())
}

/// Spark's `dataTypeToDDL` of the item type: `StructField("item", t, nullable = false).toDDL`, and for every string
/// type `item string not null`.
fn item_ddl(t: &DataType) -> Option<String> {
    let sql = match t {
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Int8 => "TINYINT".to_owned(),
        DataType::Int16 => "SMALLINT".to_owned(),
        DataType::Int32 => "INT".to_owned(),
        DataType::Date32 => "DATE".to_owned(),
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_owned(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_owned(),
        DataType::Float32 => "FLOAT".to_owned(),
        DataType::Float64 => "DOUBLE".to_owned(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            return Some("item string not null".to_owned());
        }
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        _ => return None,
    };
    Some(format!("item {sql} NOT NULL"))
}

/// `toSQLType` of the type a DDL of [`item_ddl`]'s form names (`"INT"`, `"STRING"`), for the mismatch errors.
fn ddl_sql_type(ddl: &str) -> String {
    let t = ddl.strip_prefix("item ").unwrap_or(ddl);
    let t = t
        .strip_suffix(" NOT NULL")
        .or_else(|| t.strip_suffix(" not null"))
        .unwrap_or(t);
    format!("\"{}\"", t.to_uppercase())
}

/// An item as the aggregates read it from a column and write it to one.
trait Item: ItemSerDe + JavaItem + Sized {
    /// The serde context of a column of `kind`.
    fn ctx(kind: Kind) -> Self::Context;
    /// The value of non-NULL row `i` of `a`, a column of the item type.
    fn read(a: &dyn Array, i: usize) -> Result<Self>;
    /// Extra bytes an item holds outside the map.
    fn heap(&self) -> usize {
        0
    }
    /// A column of type `t` of these items.
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef>;
}

fn bad_column(t: &DataType) -> KrishivError {
    internal(format!("an approx_top_k item column of type {t:?}"))
}

/// The column `a` reinterpreted as the primitive type `to` of the same layout (`date` as `int`, a timestamp as `bigint`).
fn retype(a: &dyn Array, to: &DataType) -> Result<ArrayRef> {
    let data = a
        .to_data()
        .into_builder()
        .data_type(to.clone())
        .build()
        .map_err(|e| internal(format!("an approx_top_k item column: {e}")))?;
    Ok(make_array(data))
}

/// `a`, a column of `from` items, as a column of type `t`.
fn retyped(a: ArrayRef, t: &DataType) -> Result<ArrayRef> {
    if a.data_type() == t {
        Ok(a)
    } else {
        retype(&a, t)
    }
}

macro_rules! primitive_item {
    ($t:ty, $arrow:ty, $array:ty, $native:ty, $wrap:expr, $unwrap:expr) => {
        impl Item for $t {
            fn ctx(_: Kind) -> Self::Context {}
            fn read(a: &dyn Array, i: usize) -> Result<Self> {
                let v = if let Some(p) = a.as_primitive_opt::<$arrow>() {
                    p.value(i)
                } else {
                    let r = retype(
                        a,
                        &<$arrow as arrow_array::types::ArrowPrimitiveType>::DATA_TYPE,
                    )?;
                    r.as_primitive::<$arrow>().value(i)
                };
                Ok(($wrap)(v))
            }
            fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
                let a: $array = items.into_iter().map(|v| v.map($unwrap)).collect();
                retyped(Arc::new(a), t)
            }
        }
    };
}

primitive_item!(i8, Int8Type, Int8Array, i8, |v: i8| v, |v: i8| v);
primitive_item!(i16, Int16Type, Int16Array, i16, |v: i16| v, |v: i16| v);
primitive_item!(
    i32,
    arrow_array::types::Int32Type,
    Int32Array,
    i32,
    |v: i32| v,
    |v: i32| v
);
primitive_item!(
    i64,
    arrow_array::types::Int64Type,
    Int64Array,
    i64,
    |v: i64| v,
    |v: i64| v
);
primitive_item!(
    JavaFloat,
    Float32Type,
    Float32Array,
    f32,
    JavaFloat,
    |v: JavaFloat| v.0
);
primitive_item!(
    JavaDouble,
    Float64Type,
    Float64Array,
    f64,
    JavaDouble,
    |v: JavaDouble| v.0
);

impl Item for bool {
    fn ctx(_: Kind) -> Self::Context {}
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        Ok(a.as_boolean_opt()
            .ok_or_else(|| bad_column(a.data_type()))?
            .value(i))
    }
    fn column(items: Vec<Option<Self>>, _: &DataType) -> Result<ArrayRef> {
        Ok(Arc::new(BooleanArray::from(items)))
    }
}

impl Item for String {
    fn ctx(_: Kind) -> Self::Context {}
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        let s = match a.data_type() {
            DataType::Utf8 => a.as_string::<i32>().value(i),
            DataType::LargeUtf8 => a.as_string::<i64>().value(i),
            DataType::Utf8View => a.as_string_view().value(i),
            t => return Err(bad_column(t)),
        };
        Ok(s.to_owned())
    }
    fn heap(&self) -> usize {
        self.len()
    }
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
        Ok(match t {
            DataType::Utf8View => Arc::new(StringViewArray::from_iter(items)),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(items)),
            _ => Arc::new(StringArray::from_iter(items)),
        })
    }
}

impl Item for SparkDecimal {
    fn ctx(kind: Kind) -> Self::Context {
        match kind {
            Kind::Decimal(p, s) => (p, s),
            _ => (38, 0),
        }
    }
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        let DataType::Decimal128(p, s) = a.data_type() else {
            return Err(bad_column(a.data_type()));
        };
        Ok(Self {
            unscaled: a.as_primitive::<Decimal128Type>().value(i),
            precision: *p,
            scale: u8::try_from(*s).map_err(|_| bad_column(a.data_type()))?,
        })
    }
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
        let DataType::Decimal128(p, s) = t else {
            return Err(bad_column(t));
        };
        let a: Decimal128Array = items.into_iter().map(|v| v.map(|d| d.unscaled)).collect();
        Ok(Arc::new(a.with_precision_and_scale(*p, *s).map_err(
            |e| internal(format!("an approx_top_k decimal column: {e}")),
        )?))
    }
}

/// One group: its buffer, whether it folded raw rows, and the string bytes it was charged.
#[derive(Debug, Clone)]
struct Group<T> {
    buf: TopKBuffer<T>,
    raw: bool,
    heap: usize,
}

/// The groups of one item type.
#[derive(Debug)]
struct Groups<T> {
    lg: u32,
    kind: Kind,
    groups: Vec<Group<T>>,
}

impl<T: Item> Groups<T> {
    fn fresh(&self) -> Group<T> {
        Group {
            buf: TopKBuffer::new(self.lg),
            raw: false,
            heap: 0,
        }
    }

    fn resize(&mut self, n: usize) {
        while self.groups.len() < n {
            let g = self.fresh();
            self.groups.push(g);
        }
        self.groups.truncate(n);
    }

    fn charge(&self, g: usize) -> usize {
        self.groups.get(g).map_or(0, |g| {
            OVERHEAD
                .saturating_add(
                    g.buf
                        .sketch
                        .num_active()
                        .saturating_mul(SLOT.saturating_add(2 * std::mem::size_of::<Option<T>>())),
                )
                .saturating_add(g.heap)
        })
    }

    fn slot(&mut self, g: u32) -> Result<&mut Group<T>> {
        self.groups.get_mut(g as usize).ok_or_else(|| {
            internal("an approx_top_k group past the accumulator's groups".to_owned())
        })
    }

    fn update(
        &mut self,
        groups: &[u32],
        arg: &dyn Array,
        valid: &dyn Fn(usize) -> bool,
    ) -> Result<()> {
        for (i, &g) in groups.iter().enumerate() {
            if !valid(i) {
                continue;
            }
            let item = if arg.is_null(i) {
                None
            } else {
                Some(T::read(arg, i)?)
            };
            let slot = self.slot(g)?;
            slot.raw = true;
            if let Some(v) = &item {
                slot.heap = slot.heap.saturating_add(v.heap());
            }
            slot.buf.update(item.as_ref());
        }
        Ok(())
    }

    fn decode(&self, bytes: &[u8], name: &str) -> Result<TopKBuffer<T>> {
        TopKBuffer::from_bytes(bytes, T::ctx(self.kind))
            .ok_or_else(|| internal(format!("{name}: a sketch whose bytes do not decode")))
    }

    /// Merges buffer bytes into group `g`; `raw` marks a merge of the combine's raw input rows.
    fn merge_bytes(&mut self, g: u32, bytes: &[u8], raw: bool, name: &str) -> Result<()> {
        let input = self.decode(bytes, name)?;
        let slot = self.slot(g)?;
        slot.raw |= raw;
        slot.buf.merge(&input);
        Ok(())
    }

    /// Group `g`'s buffer as Spark's final aggregate holds it: one that folded raw rows merged into a fresh one.
    fn finished(&self, g: u32) -> Result<std::borrow::Cow<'_, TopKBuffer<T>>> {
        let slot = self.groups.get(g as usize).ok_or_else(|| {
            internal("an approx_top_k group past the accumulator's groups".to_owned())
        })?;
        if slot.raw {
            let mut fresh = TopKBuffer::new(self.lg);
            fresh.merge(&slot.buf);
            Ok(std::borrow::Cow::Owned(fresh))
        } else {
            Ok(std::borrow::Cow::Borrowed(&slot.buf))
        }
    }

    fn bytes(&self, g: u32) -> Result<Vec<u8>> {
        self.groups
            .get(g as usize)
            .map(|s| s.buf.to_bytes())
            .ok_or_else(|| {
                internal("an approx_top_k group past the accumulator's groups".to_owned())
            })
    }

    /// `approx_top_k`'s result of groups `ids`: `array<struct<item, count>>` of type `t`.
    fn top_k(&self, ids: &[u32], k: usize, t: &DataType) -> Result<ArrayRef> {
        let bad = || {
            internal(
                "an approx_top_k result of a type other than array<struct<item, count>>".to_owned(),
            )
        };
        let DataType::List(field) = t else {
            return Err(bad());
        };
        let DataType::Struct(fields) = field.data_type() else {
            return Err(bad());
        };
        let [item_field, _] = fields.iter().collect::<Vec<_>>()[..] else {
            return Err(bad());
        };
        let mut offsets = Vec::with_capacity(ids.len() + 1);
        offsets.push(0_i32);
        let mut items = Vec::new();
        let mut counts = Vec::new();
        for &g in ids {
            for (item, count) in self.finished(g)?.top_k(k) {
                items.push(item);
                counts.push(count);
            }
            offsets
                .push(i32::try_from(items.len()).map_err(|_| {
                    internal("an approx_top_k result of too many items".to_owned())
                })?);
        }
        let items = T::column(items, item_field.data_type())?;
        let counts = Arc::new(Int64Array::from(counts)) as ArrayRef;
        let structs = StructArray::try_new(Fields::clone(fields), vec![items, counts], None)
            .map_err(|e| internal(format!("an approx_top_k struct: {e}")))?;
        Ok(super::quantile::finish_lists(
            Arc::new(structs),
            offsets,
            Arc::clone(field),
            None,
        ))
    }
}

/// The groups of the accumulator, by item type.
#[derive(Debug)]
enum AnyGroups {
    Bool(Groups<bool>),
    Byte(Groups<i8>),
    Short(Groups<i16>),
    Int(Groups<i32>),
    Long(Groups<i64>),
    Float(Groups<JavaFloat>),
    Double(Groups<JavaDouble>),
    Str(Groups<String>),
    Decimal(Groups<SparkDecimal>),
}

macro_rules! each_kind {
    ($g:expr, $v:ident => $body:expr) => {
        match $g {
            AnyGroups::Bool($v) => $body,
            AnyGroups::Byte($v) => $body,
            AnyGroups::Short($v) => $body,
            AnyGroups::Int($v) => $body,
            AnyGroups::Long($v) => $body,
            AnyGroups::Float($v) => $body,
            AnyGroups::Double($v) => $body,
            AnyGroups::Str($v) => $body,
            AnyGroups::Decimal($v) => $body,
        }
    };
}

impl AnyGroups {
    fn new(kind: Kind, lg: u32) -> Self {
        fn g<T>(kind: Kind, lg: u32) -> Groups<T> {
            Groups {
                lg,
                kind,
                groups: Vec::new(),
            }
        }
        match kind {
            Kind::Bool => Self::Bool(g(kind, lg)),
            Kind::Byte => Self::Byte(g(kind, lg)),
            Kind::Short => Self::Short(g(kind, lg)),
            Kind::Int => Self::Int(g(kind, lg)),
            Kind::Long => Self::Long(g(kind, lg)),
            Kind::Float => Self::Float(g(kind, lg)),
            Kind::Double => Self::Double(g(kind, lg)),
            Kind::Str => Self::Str(g(kind, lg)),
            Kind::Decimal(..) => Self::Decimal(g(kind, lg)),
        }
    }
}

/// What a combine group took from its inputs (`CombineInternal`'s `maxItemsTracked` and item type).
#[derive(Debug, Clone, Default)]
struct CombineMeta {
    /// `maxItemsTracked`: the given size, else the first input's (`VOID_MAX_ITEMS_TRACKED` before one).
    max: i32,
    /// The first input's item DDL.
    ddl: Option<String>,
}

/// The per-group buffers of one approx_top_k aggregate.
#[derive(Debug)]
pub(crate) struct ApproxTopKAcc {
    op: TopKOp,
    /// The DDL of the item type (the state's `itemDataType` for a combine).
    ddl: String,
    groups: AnyGroups,
    /// For a combine, each group's size and item type.
    meta: Vec<CombineMeta>,
    /// Each group's charge, and their sum.
    charges: Vec<usize>,
    total: usize,
}

impl ApproxTopKAcc {
    /// A new accumulator over items of Arrow type `item`.
    pub(crate) fn new(op: TopKOp, item: &DataType) -> Result<Self> {
        let unsupported = || internal(format!("{} over items of type {item:?}", op.name()));
        let kind = Kind::of(item).ok_or_else(unsupported)?;
        let ddl = item_ddl(item).ok_or_else(unsupported)?;
        Ok(Self {
            op,
            ddl,
            groups: AnyGroups::new(kind, op.lg()),
            meta: Vec::new(),
            charges: Vec::new(),
            total: 0,
        })
    }

    /// The item type of a combine's state type `state` (its `itemDataType` field).
    pub(crate) fn state_item(state: &DataType) -> Option<&DataType> {
        match state {
            DataType::Struct(f) if f.len() == 4 => Some(f[2].data_type()),
            _ => None,
        }
    }

    pub(crate) fn takes_sketches(&self) -> bool {
        self.op.takes_sketches()
    }

    fn fresh_meta(&self) -> CombineMeta {
        CombineMeta {
            max: match self.op {
                TopKOp::Combine { max: Some(m) } => m,
                _ => VOID_MAX_ITEMS_TRACKED,
            },
            ddl: None,
        }
    }

    /// Adds groups up to `n` with their starting states.
    pub(crate) fn resize(&mut self, n: usize) {
        each_kind!(&mut self.groups, g => g.resize(n));
        if self.op.takes_sketches() {
            let m = self.fresh_meta();
            self.meta.resize(n, m);
        }
        while self.charges.len() < n {
            self.charges.push(OVERHEAD);
            self.total = self.total.saturating_add(OVERHEAD);
        }
        if n < self.charges.len() {
            self.charges.truncate(n);
            self.total = self.charges.iter().sum();
        }
    }

    /// Room for `new` more groups.
    pub(crate) fn reserve(&mut self, new: usize) {
        each_kind!(&mut self.groups, g => g.groups.reserve(new));
        self.charges.reserve(new);
        if self.op.takes_sketches() {
            self.meta.reserve(new);
        }
    }

    fn group_size(&self) -> usize {
        each_kind!(&self.groups, g => std::mem::size_of_val(&g.groups[..]).checked_div(g.groups.len()).unwrap_or(0))
            .max(std::mem::size_of::<Group<i64>>())
    }

    /// Bytes held.
    pub(crate) fn size(&self) -> usize {
        let cap = each_kind!(&self.groups, g => g.groups.capacity());
        self.total
            .saturating_add(cap.saturating_mul(self.group_size()))
            .saturating_add(
                self.charges
                    .capacity()
                    .saturating_mul(std::mem::size_of::<usize>()),
            )
            .saturating_add(
                self.meta
                    .capacity()
                    .saturating_mul(std::mem::size_of::<CombineMeta>()),
            )
    }

    /// An upper bound of group `g`'s partial state.
    pub(crate) fn state_bound(&self, g: u32) -> usize {
        self.charges
            .get(g as usize)
            .copied()
            .unwrap_or(0)
            .max(OVERHEAD)
    }

    /// The size after adding `new` groups and folding `rows` rows; `state_bytes` are the bytes of the states the
    /// rows carry and `largest` those of the largest one. A decoded item takes at most a few times its serialized
    /// bytes, and a merge holds one decoded input beside the groups.
    pub(crate) fn projected(
        &self,
        new: usize,
        rows: usize,
        states: bool,
        state_bytes: usize,
        largest: usize,
    ) -> usize {
        let per_item = SLOT.saturating_add(2 * std::mem::size_of::<Option<String>>());
        let fresh = new.saturating_mul(OVERHEAD.saturating_add(self.group_size()));
        let growth = if states || self.op.takes_sketches() {
            state_bytes
                .saturating_add(largest)
                .saturating_mul(per_item)
                .saturating_add(rows.saturating_mul(OVERHEAD))
        } else {
            rows.saturating_mul(per_item)
        };
        self.size()
            .saturating_add(fresh)
            .saturating_add(growth)
            .saturating_add(
                new.saturating_mul(
                    std::mem::size_of::<usize>() + std::mem::size_of::<CombineMeta>(),
                ),
            )
    }

    fn recharge(&mut self, groups: &[u32]) {
        for &g in groups {
            let now = each_kind!(&self.groups, s => s.charge(g as usize));
            let Some(c) = self.charges.get_mut(g as usize) else {
                continue;
            };
            self.total = self.total.saturating_sub(*c).saturating_add(now);
            *c = now;
        }
    }

    /// Takes a combine input's size and item DDL into group `g` (`updateMaxItemsTracked`, `updateItemDataType`).
    fn take_meta(&mut self, g: u32, max: i32, ddl: &str) -> Result<()> {
        let sized = matches!(self.op, TopKOp::Combine { max: Some(_) });
        let m = self.meta.get_mut(g as usize).ok_or_else(|| {
            internal("an approx_top_k group past the accumulator's groups".to_owned())
        })?;
        if !sized {
            if m.max == VOID_MAX_ITEMS_TRACKED {
                m.max = max;
            } else if m.max != max {
                return Err(ApproxTopKSketchSizeNotMatch {
                    size1: m.max.to_string(),
                    size2: max.to_string(),
                }
                .into());
            }
        }
        match &m.ddl {
            None => m.ddl = Some(ddl.to_owned()),
            Some(have) if have != ddl => {
                return Err(ApproxTopKSketchTypeNotMatch {
                    type1: ddl_sql_type(have),
                    type2: ddl_sql_type(ddl),
                }
                .into());
            }
            Some(_) => {}
        }
        if ddl != self.ddl {
            // The plan widened the item type (a UNION of sketches of two types): Spark would read these bytes as
            // the DDL's type; this input can only meet sketches of another type, which Spark refuses.
            return Err(ApproxTopKSketchTypeNotMatch {
                type1: ddl_sql_type(ddl),
                type2: ddl_sql_type(&self.ddl),
            }
            .into());
        }
        Ok(())
    }

    /// Folds one batch of raw inputs: items, or a combine's states. `valid` is false for a row the `FILTER` mask drops.
    pub(crate) fn update(
        &mut self,
        groups: &[u32],
        arg: &ArrayRef,
        valid: impl Fn(usize) -> bool,
    ) -> Result<()> {
        if arg.len() != groups.len() {
            return Err(internal(
                "an approx_top_k input column of another length than the group ids".to_owned(),
            ));
        }
        if self.op.takes_sketches() {
            self.update_states(groups, arg, &valid)?;
        } else {
            each_kind!(&mut self.groups, g => g.update(groups, arg.as_ref(), &valid))?;
        }
        self.recharge(groups);
        Ok(())
    }

    fn update_states(
        &mut self,
        groups: &[u32],
        arg: &ArrayRef,
        valid: &dyn Fn(usize) -> bool,
    ) -> Result<()> {
        let bad =
            || internal("an approx_top_k_combine input that is not a sketch state".to_owned());
        let s = arg.as_struct_opt().ok_or_else(bad)?;
        if s.num_columns() != 4 {
            return Err(bad());
        }
        let sketches = BinaryRows::of(s.column(0))?;
        let maxes = s
            .column(1)
            .as_primitive_opt::<arrow_array::types::Int32Type>()
            .ok_or_else(bad)?;
        let ddls = s.column(3);
        let name = self.op.name();
        for (i, &g) in groups.iter().enumerate() {
            if !valid(i) || s.is_null(i) {
                continue;
            }
            let (Some(bytes), false, false) = (sketches.get(i), maxes.is_null(i), ddls.is_null(i))
            else {
                continue;
            };
            let ddl = String::read(ddls.as_ref(), i)?;
            self.take_meta(g, maxes.value(i), &ddl)?;
            each_kind!(&mut self.groups, s => s.merge_bytes(g, bytes, true, name))?;
        }
        Ok(())
    }

    /// Merges the partial states into `groups`.
    pub(crate) fn merge(&mut self, groups: &[u32], states: &BinaryArray) -> Result<()> {
        if states.len() != groups.len() {
            return Err(internal(
                "an approx_top_k state of another length than its groups".to_owned(),
            ));
        }
        let name = self.op.name();
        for (row, &g) in groups.iter().enumerate() {
            if states.is_null(row) || states.value(row).is_empty() {
                continue;
            }
            let bytes = states.value(row);
            let sketch = if self.op.takes_sketches() {
                let (max, ddl, sketch) = split_combine(bytes)?;
                self.take_meta(g, max, &ddl)?;
                sketch
            } else {
                bytes
            };
            each_kind!(&mut self.groups, s => s.merge_bytes(g, sketch, false, name))?;
        }
        self.recharge(groups);
        Ok(())
    }

    /// The partial state of groups `ids` as `binary`.
    pub(crate) fn state(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        let rows = ids
            .iter()
            .map(|&g| {
                let buf = each_kind!(&self.groups, s => s.bytes(g))?;
                if !self.op.takes_sketches() {
                    return Ok(buf);
                }
                let m = self.meta.get(g as usize).ok_or_else(|| {
                    internal("an approx_top_k group past the accumulator's groups".to_owned())
                })?;
                Ok(match &m.ddl {
                    // No sketch seen: nothing to carry.
                    None => Vec::new(),
                    Some(ddl) => join_combine(m.max, ddl, &buf),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(vec![
            Arc::new(super::theta_sketch::binary_array(rows)?) as ArrayRef
        ])
    }

    /// The result of groups `ids`, of type `t`.
    pub(crate) fn evaluate(&self, ids: &[u32], t: &DataType) -> Result<ArrayRef> {
        match self.op {
            TopKOp::Agg { k, .. } => {
                let k = usize::try_from(k).unwrap_or(0);
                each_kind!(&self.groups, s => s.top_k(ids, k, t))
            }
            TopKOp::Accumulate { max } => {
                let maxes = vec![max; ids.len()];
                self.state_struct(ids, &maxes, t)
            }
            TopKOp::Combine { .. } => {
                let maxes = ids
                    .iter()
                    .map(|&g| {
                        self.meta.get(g as usize).map(|m| m.max).ok_or_else(|| {
                            internal(
                                "an approx_top_k group past the accumulator's groups".to_owned(),
                            )
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.state_struct(ids, &maxes, t)
            }
        }
    }

    /// `struct(sketch, maxItemsTracked, NULL, itemDataTypeDDL)` of type `t`.
    fn state_struct(&self, ids: &[u32], maxes: &[i32], t: &DataType) -> Result<ArrayRef> {
        let DataType::Struct(fields) = t else {
            return Err(internal(
                "an approx_top_k state of a type other than a struct".to_owned(),
            ));
        };
        if fields.len() != 4 {
            return Err(internal(
                "an approx_top_k state of other than four fields".to_owned(),
            ));
        }
        let sketches = ids
            .iter()
            .map(|&g| each_kind!(&self.groups, s => s.finished(g).map(|b| b.to_bytes())))
            .collect::<Result<Vec<_>>>()?;
        let n = ids.len();
        let sketch: ArrayRef = match fields[0].data_type() {
            DataType::BinaryView => Arc::new(BinaryViewArray::from_iter_values(sketches)),
            _ => Arc::new(super::theta_sketch::binary_array(sketches)?),
        };
        let maxes = Arc::new(Int32Array::from(maxes.to_vec())) as ArrayRef;
        let item = new_null_array(fields[2].data_type(), n);
        let ddls = ids
            .iter()
            .map(|&g| {
                Some(
                    self.meta
                        .get(g as usize)
                        .and_then(|m| m.ddl.clone())
                        .unwrap_or_else(|| self.ddl.clone()),
                )
            })
            .collect();
        let ddl = String::column(ddls, fields[3].data_type())?;
        StructArray::try_new(Fields::clone(fields), vec![sketch, maxes, item, ddl], None)
            .map(|a| Arc::new(a) as ArrayRef)
            .map_err(|e| internal(format!("an approx_top_k state: {e}")))
    }
}

/// `CombineInternal.serialize`: big-endian `maxItemsTracked`, the DDL's byte length, its UTF-8 bytes, the buffer.
fn join_combine(max: i32, ddl: &str, buf: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + ddl.len() + buf.len());
    out.extend_from_slice(&max.to_be_bytes());
    out.extend_from_slice(&u32::try_from(ddl.len()).unwrap_or(u32::MAX).to_be_bytes());
    out.extend_from_slice(ddl.as_bytes());
    out.extend_from_slice(buf);
    out
}

/// The parts of a [`join_combine`] state.
fn split_combine(bytes: &[u8]) -> Result<(i32, String, &[u8])> {
    let bad = || internal("an approx_top_k_combine state whose bytes do not decode".to_owned());
    let (max, rest) = bytes.split_first_chunk::<4>().ok_or_else(bad)?;
    let (len, rest) = rest.split_first_chunk::<4>().ok_or_else(bad)?;
    let len = usize::try_from(u32::from_be_bytes(*len)).map_err(|_| bad())?;
    if rest.len() < len {
        return Err(bad());
    }
    let (ddl, sketch) = rest.split_at(len);
    let ddl = std::str::from_utf8(ddl).map_err(|_| bad())?.to_owned();
    Ok((i32::from_be_bytes(*max), ddl, sketch))
}

#[cfg(test)]
mod tests;
