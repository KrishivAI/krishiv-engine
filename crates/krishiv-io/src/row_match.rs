// SPDX-License-Identifier: Apache-2.0
//! Evaluates a pushed predicate on a batch: which rows it may keep.
//!
//! Every row the predicate keeps is found, and possibly others: a leaf that cannot be evaluated
//! exactly here (floats, other collations, nested paths, a type it does not know) keeps every row,
//! and the `Filter` above the scan still does the exact work. Evaluation never raises. The Parquet
//! scan and readers of other formats share it.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array, ArrowPrimitiveType, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, TimeUnit};

use crate::request::{CmpOp, Collation, ColumnPath, PushdownExpr, ScalarValue};

/// What a node may evaluate to, per row, as two bitmaps: `may_true` holds
/// every row that may be TRUE, `may_false` every row that may be FALSE
/// (SQL NULL is neither). `None` stands for all rows (nothing is known).
#[derive(Debug, Clone, Default)]
pub(crate) struct Maybe {
    pub(crate) may_true: Option<BooleanBuffer>,
    may_false: Option<BooleanBuffer>,
}

impl Maybe {
    /// An exactly evaluated boolean column (NULL rows neither true nor false).
    fn exact(values: &BooleanBuffer, valid: Option<&BooleanBuffer>) -> Self {
        let (t, f) = match valid {
            Some(v) => (values & v, &!values & v),
            None => (values.clone(), !values),
        };
        Self {
            may_true: Some(t),
            may_false: Some(f),
        }
    }

    fn constant(b: bool, n: usize) -> Self {
        let (t, f) = if b {
            (BooleanBuffer::new_set(n), BooleanBuffer::new_unset(n))
        } else {
            (BooleanBuffer::new_unset(n), BooleanBuffer::new_set(n))
        };
        Self {
            may_true: Some(t),
            may_false: Some(f),
        }
    }

    fn not(self) -> Self {
        Self {
            may_true: self.may_false,
            may_false: self.may_true,
        }
    }
}

fn and(a: Option<BooleanBuffer>, b: Option<BooleanBuffer>) -> Option<BooleanBuffer> {
    match (a, b) {
        (Some(a), Some(b)) => Some(&a & &b),
        (x, None) | (None, x) => x,
    }
}

fn or(a: Option<BooleanBuffer>, b: Option<BooleanBuffer>) -> Option<BooleanBuffer> {
    Some(&a? | &b?)
}

/// The column a path names in `batch`: top-level paths only.
pub(crate) fn column<'a>(batch: &'a RecordBatch, c: &ColumnPath) -> Option<&'a dyn Array> {
    match c.0.as_slice() {
        [name] => batch.column_by_name(name).map(AsRef::as_ref),
        _ => None,
    }
}

/// `op` over two ordered values.
fn test<T: PartialOrd>(op: CmpOp, a: &T, b: &T) -> bool {
    match op {
        CmpOp::Eq => a == b,
        CmpOp::NotEq => a != b,
        CmpOp::Lt => a < b,
        CmpOp::LtEq => a <= b,
        CmpOp::Gt => a > b,
        CmpOp::GtEq => a >= b,
    }
}

fn prim<T: ArrowPrimitiveType>(a: &dyn Array, op: CmpOp, v: T::Native) -> BooleanBuffer
where
    T::Native: PartialOrd,
{
    let values = a.as_primitive::<T>().values();
    BooleanBuffer::collect_bool(values.len(), |i| test(op, &values[i], &v))
}

/// `op(value, lit)` for every row of a byte-string column, or `None` for a
/// type that is not one.
fn bytes(a: &dyn Array, f: impl Fn(&[u8]) -> bool) -> Option<BooleanBuffer> {
    let n = a.len();
    Some(match a.data_type() {
        DataType::Utf8View => {
            let s = a.as_string_view();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i).as_bytes()))
        }
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i).as_bytes()))
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i).as_bytes()))
        }
        DataType::BinaryView => {
            let s = a.as_binary_view();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i)))
        }
        DataType::Binary => {
            let s = a.as_binary::<i32>();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i)))
        }
        DataType::LargeBinary => {
            let s = a.as_binary::<i64>();
            BooleanBuffer::collect_bool(n, |i| f(s.value(i)))
        }
        _ => return None,
    })
}

/// `column op lit` evaluated exactly, or `None` when the pair of types is
/// not one this module compares exactly (floats are never: Spark orders
/// NaN last and equates -0.0 with 0.0).
pub(crate) fn compare(a: &dyn Array, op: CmpOp, lit: &ScalarValue) -> Option<BooleanBuffer> {
    use ScalarValue as S;
    Some(match (a.data_type(), lit) {
        (DataType::Int8, S::Int8(v)) => prim::<Int8Type>(a, op, *v),
        (DataType::Int16, S::Int16(v)) => prim::<Int16Type>(a, op, *v),
        (DataType::Int32, S::Int32(v)) => prim::<Int32Type>(a, op, *v),
        (DataType::Int64, S::Int64(v)) => prim::<Int64Type>(a, op, *v),
        (DataType::Date32, S::Date32(v)) => prim::<Date32Type>(a, op, *v),
        (DataType::Timestamp(TimeUnit::Microsecond, _), S::TimestampMicros(v)) => {
            prim::<TimestampMicrosecondType>(a, op, *v)
        }
        (
            DataType::Decimal64(_, s),
            S::Decimal128 {
                unscaled, scale, ..
            },
        ) if s == scale => match i64::try_from(*unscaled) {
            Ok(v) => prim::<Decimal64Type>(a, op, v),
            // Beyond every value of the column: not filtered here.
            Err(_) => return None,
        },
        (
            DataType::Decimal128(_, s),
            S::Decimal128 {
                unscaled, scale, ..
            },
        ) if s == scale => prim::<Decimal128Type>(a, op, *unscaled),
        (DataType::Boolean, S::Boolean(v)) => {
            let values = a.as_boolean().values();
            BooleanBuffer::collect_bool(values.len(), |i| test(op, &values.value(i), v))
        }
        (_, S::Utf8(v))
            if matches!(
                a.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) =>
        {
            let v = v.as_bytes();
            bytes(a, |x| test(op, &x, &v))?
        }
        (_, S::Binary(v))
            if matches!(
                a.data_type(),
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            ) =>
        {
            bytes(a, |x| test(op, &x, &v.as_slice()))?
        }
        _ => return None,
    })
}

/// The `IN` lists at most this long are compared value by value (one
/// vectorised pass each); longer ones look each row up in the sorted values.
const IN_PASSES_MAX: usize = 8;

/// `column IN values` evaluated exactly (NULL rows aside), or `None` as for
/// [`compare`] when a value's type is not one compared exactly here.
fn in_list(a: &dyn Array, values: &[ScalarValue]) -> Option<BooleanBuffer> {
    use ScalarValue as S;
    fn passes(a: &dyn Array, values: &[ScalarValue]) -> Option<BooleanBuffer> {
        values
            .iter()
            .try_fold(BooleanBuffer::new_unset(a.len()), |acc, v| {
                Some(&acc | &compare(a, CmpOp::Eq, v)?)
            })
    }
    /// The values as `T`'s natives, sorted, or `None` if one is not one.
    fn natives<'v, N: Ord>(
        values: &'v [ScalarValue],
        f: impl Fn(&'v ScalarValue) -> Option<N>,
    ) -> Option<Vec<N>> {
        let mut v = values.iter().map(f).collect::<Option<Vec<N>>>()?;
        v.sort_unstable();
        Some(v)
    }
    fn lookup<T: ArrowPrimitiveType>(
        a: &dyn Array,
        values: &[ScalarValue],
        f: impl Fn(&ScalarValue) -> Option<T::Native>,
    ) -> Option<BooleanBuffer>
    where
        T::Native: Ord,
    {
        let sorted = natives(values, f)?;
        let col = a.as_primitive::<T>().values();
        Some(BooleanBuffer::collect_bool(col.len(), |i| {
            sorted.binary_search(&col[i]).is_ok()
        }))
    }
    if values.len() <= IN_PASSES_MAX {
        return passes(a, values);
    }
    let decimal = |s: i8| {
        move |v: &ScalarValue| match v {
            S::Decimal128 {
                unscaled, scale, ..
            } if *scale == s => Some(*unscaled),
            _ => None,
        }
    };
    match a.data_type() {
        DataType::Int8 => lookup::<Int8Type>(a, values, |v| match v {
            S::Int8(x) => Some(*x),
            _ => None,
        }),
        DataType::Int16 => lookup::<Int16Type>(a, values, |v| match v {
            S::Int16(x) => Some(*x),
            _ => None,
        }),
        DataType::Int32 => lookup::<Int32Type>(a, values, |v| match v {
            S::Int32(x) => Some(*x),
            _ => None,
        }),
        DataType::Int64 => lookup::<Int64Type>(a, values, |v| match v {
            S::Int64(x) => Some(*x),
            _ => None,
        }),
        DataType::Date32 => lookup::<Date32Type>(a, values, |v| match v {
            S::Date32(x) => Some(*x),
            _ => None,
        }),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            lookup::<TimestampMicrosecondType>(a, values, |v| match v {
                S::TimestampMicros(x) => Some(*x),
                _ => None,
            })
        }
        DataType::Decimal128(_, s) => lookup::<Decimal128Type>(a, values, decimal(*s)),
        // A literal beyond every Decimal64 value is not filtered here (as in
        // `compare`): the whole list is then not evaluated.
        DataType::Decimal64(_, s) => {
            let d = decimal(*s);
            lookup::<Decimal64Type>(a, values, |v| i64::try_from(d(v)?).ok())
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let sorted = natives(values, |v: &ScalarValue| match v {
                S::Utf8(x) => Some(x.as_bytes()),
                _ => None,
            })?;
            bytes(a, |x| sorted.binary_search(&x).is_ok())
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let sorted = natives(values, |v: &ScalarValue| match v {
                S::Binary(x) => Some(x.as_slice()),
                _ => None,
            })?;
            bytes(a, |x| sorted.binary_search(&x).is_ok())
        }
        _ => passes(a, values),
    }
}

/// Evaluates `e` (negation normal form) on `batch`.
pub(crate) fn eval(e: &PushdownExpr, batch: &RecordBatch) -> Maybe {
    let n = batch.num_rows();
    let exact = |c: &ColumnPath, f: &dyn Fn(&dyn Array) -> Option<BooleanBuffer>| {
        column(batch, c)
            .and_then(|a| {
                let values = f(a)?;
                let nulls = a.logical_nulls();
                Some(Maybe::exact(
                    &values,
                    nulls.as_ref().map(arrow_buffer::NullBuffer::inner),
                ))
            })
            .unwrap_or_default()
    };
    let binary = |c: &Collation| *c == Collation::Utf8Binary;
    match e {
        PushdownExpr::Constant(b) => Maybe::constant(*b, n),
        PushdownExpr::And(xs) => {
            let conj = |acc: Maybe, m: Maybe| Maybe {
                may_true: and(acc.may_true, m.may_true),
                may_false: or(acc.may_false, m.may_false),
            };
            // A runtime filter lowers to an `In` of its keys (for
            // statistics) beside a `Membership` over the same keys. Where
            // that membership is evaluated and exact, the `In` keeps no row
            // fewer: it is skipped (as unknown), not compared value by value.
            let mut covered: Vec<&ColumnPath> = Vec::new();
            let mut acc = Maybe::constant(true, n);
            for x in xs {
                if let PushdownExpr::Membership { column: c, filter } = x {
                    let m = eval(x, batch);
                    if m.may_true.is_some() && filter.keys.exact_rows() {
                        covered.push(c);
                    }
                    acc = conj(acc, m);
                }
            }
            for x in xs {
                match x {
                    PushdownExpr::Membership { .. } => {}
                    PushdownExpr::In { column: c, .. } if covered.contains(&c) => {
                        acc = conj(acc, Maybe::default());
                    }
                    _ => acc = conj(acc, eval(x, batch)),
                }
            }
            acc
        }
        PushdownExpr::Or(xs) => xs.iter().fold(Maybe::constant(false, n), |acc, x| {
            let m = eval(x, batch);
            Maybe {
                may_true: or(acc.may_true, m.may_true),
                may_false: and(acc.may_false, m.may_false),
            }
        }),
        PushdownExpr::Not(x) => eval(x, batch).not(),
        PushdownExpr::IsNull(c) | PushdownExpr::IsNotNull(c) => {
            let Some(a) = column(batch, c) else {
                return Maybe::default();
            };
            let null = match a.logical_nulls() {
                Some(nulls) => !nulls.inner(),
                None => BooleanBuffer::new_unset(n),
            };
            let m = Maybe::exact(&null, None);
            if matches!(e, PushdownExpr::IsNull(_)) {
                m
            } else {
                m.not()
            }
        }
        PushdownExpr::Cmp {
            column: c,
            op,
            value,
            collation,
        } if binary(collation) => exact(c, &|a| compare(a, *op, value)),
        PushdownExpr::In {
            column: c,
            values,
            collation,
        } if binary(collation) => exact(c, &|a| in_list(a, values)),
        PushdownExpr::StartsWith {
            column: c,
            prefix,
            collation,
        } if binary(collation) => exact(c, &|a| {
            matches!(
                a.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            .then(|| bytes(a, |x| x.starts_with(prefix.as_bytes())))?
        }),
        PushdownExpr::Contains {
            column: c,
            needle,
            collation,
        } if binary(collation) => exact(c, &|a| {
            let finder = memchr::memmem::Finder::new(needle.as_bytes());
            matches!(
                a.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            .then(|| bytes(a, |x| finder.find(x).is_some()))?
        }),
        PushdownExpr::Membership { column: c, filter } => {
            // The filter keeps a superset (Bloom false positives): a kept
            // row may be true, a dropped one is certainly not (or NULL).
            let may_true = column(batch, c)
                .and_then(|a| filter.keys.evaluate(a))
                .map(|b| b.values().clone());
            Maybe {
                may_true,
                may_false: None,
            }
        }
        _ => Maybe::default(),
    }
}

/// The rows of `batch` the predicate may keep.
pub(crate) fn evaluate(e: &PushdownExpr, batch: &RecordBatch) -> BooleanBuffer {
    eval(e, batch)
        .may_true
        .unwrap_or_else(|| BooleanBuffer::new_set(batch.num_rows()))
}

/// Finds the rows of a batch a pushed predicate may keep, for a reader of another format.
///
/// Every row the predicate keeps is found, and possibly others: what cannot be evaluated here (see
/// the module) keeps every row. Evaluation never raises.
#[derive(Clone, Debug)]
pub struct RowMatcher {
    expr: PushdownExpr,
    columns: Vec<ColumnPath>,
}

impl RowMatcher {
    /// `None` when `predicate` reads no top-level column, so it can drop nothing here.
    #[must_use]
    pub fn new(predicate: &PushdownExpr) -> Option<Self> {
        let expr = predicate.to_nnf();
        let columns = columns(&expr);
        (!columns.is_empty()).then_some(Self { expr, columns })
    }

    /// The columns a batch must have. One it lacks keeps every row.
    #[must_use]
    pub fn columns(&self) -> &[ColumnPath] {
        &self.columns
    }

    /// The rows of `batch` that may match.
    #[must_use]
    pub fn matching(&self, batch: &RecordBatch) -> BooleanBuffer {
        evaluate(&self.expr, batch)
    }
}

/// The top-level columns `e` reads, deduplicated, in order of appearance
/// (leaves on nested paths are not evaluated here and add none).
pub(crate) fn columns(e: &PushdownExpr) -> Vec<ColumnPath> {
    fn walk(e: &PushdownExpr, out: &mut Vec<ColumnPath>) {
        let c = match e {
            PushdownExpr::And(xs) | PushdownExpr::Or(xs) => {
                xs.iter().for_each(|x| walk(x, out));
                return;
            }
            PushdownExpr::Not(x) => return walk(x, out),
            PushdownExpr::Constant(_) => return,
            PushdownExpr::IsNull(c)
            | PushdownExpr::IsNotNull(c)
            | PushdownExpr::Cmp { column: c, .. }
            | PushdownExpr::In { column: c, .. }
            | PushdownExpr::StartsWith { column: c, .. }
            | PushdownExpr::Contains { column: c, .. }
            | PushdownExpr::Membership { column: c, .. } => c,
        };
        if c.0.len() == 1 && !out.contains(c) {
            out.push(c.clone());
        }
    }
    let mut out = Vec::new();
    walk(e, &mut out);
    out
}
