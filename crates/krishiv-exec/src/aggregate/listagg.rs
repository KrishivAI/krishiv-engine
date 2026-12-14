// SPDX-License-Identifier: Apache-2.0
//! The `listagg` accumulator: the non-NULL values of a group joined by a
//! delimiter, in input order or sorted by ordering keys.
//!
//! The values are collected as `collect_list` collects them
//! ([`CollectAcc`]), each a struct of the value and its ordering keys, so a
//! group's values and keys stay in step. Partial states merge associatively
//! and a partial phase, an exchange and a final phase compose. Unordered
//! groups merge in partition-index order (see
//! [`is_order_sensitive`](super::is_order_sensitive)); ordered groups sort
//! once, at evaluation, so the merge order never matters.
//!
//! The partial state is one list per struct field (the values, then one
//! list per ordering key), all Arrow arrays. NULL values never enter the
//! state; NULL ordering keys do (they order first or last, as written).
//!
//! Memory is the collect accumulator's: [`ListAggAcc::projected`] counts the
//! value and every ordering key.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, IntervalYearMonthType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, ListArray, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, TimeUnit};

use super::accumulator::Running;
use super::collect::{CollectAcc, normalize};
use super::kept::Kept;
use crate::error::{Result, internal};

/// The per-group state of one `listagg` aggregate.
#[derive(Debug)]
pub(super) struct ListAggAcc {
    /// The delimiter bytes (empty when none or NULL was written).
    delimiter: Vec<u8>,
    /// Whether the values (and the delimiter) are binary.
    binary: bool,
    /// One per ordering key, in order: descending, nulls first.
    orders: Vec<(bool, bool)>,
    /// The collected struct: the value (`STRING` or `BINARY` as Arrow
    /// views), then one field per ordering key.
    fields: Fields,
    /// The collected values with their keys.
    rows: CollectAcc,
}

impl ListAggAcc {
    /// An accumulator joining `value_type` values (of `delimiter`, with
    /// `orders` directions) over ordering keys of `key_types`.
    pub(super) fn new(
        delimiter: Vec<u8>,
        orders: Vec<(bool, bool)>,
        value_type: DataType,
        key_types: Vec<DataType>,
    ) -> Result<Self> {
        // Only keys with a value ordering here sort: the others would
        // compare equal and leave the values unsorted without an error.
        if let Some(t) = key_types.iter().find(|t| !orderable(t)) {
            return Err(super::unsupported(format!(
                "listagg ordered by a key of type {t}"
            )));
        }
        let binary = matches!(
            value_type,
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary
        );
        let fields: Fields = std::iter::once(value_type)
            .chain(key_types)
            .enumerate()
            .map(|(i, t)| Field::new(format!("c{i}"), t, true))
            .collect();
        Ok(Self {
            delimiter,
            binary,
            orders,
            rows: CollectAcc::new(DataType::Struct(fields.clone()), false)?,
            fields,
        })
    }

    /// Every per-group vector as (length, capacity, element size).
    pub(super) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        self.rows.vecs()
    }

    /// Bytes held.
    pub(super) fn size(&self) -> usize {
        self.rows.size()
    }

    /// [`size`](Self::size) after [`resize`](Self::resize) to `new` more
    /// groups and an update with the columns `col` (the value, then the
    /// keys), or a merge of them when they hold `states`.
    pub(super) fn projected<'a>(
        &self,
        new: usize,
        col: &dyn Fn(usize) -> Option<&'a ArrayRef>,
        states: bool,
    ) -> usize {
        let cols = (0..self.fields.len()).filter_map(col);
        let kept = cols.map(|c| Kept::whole(c, states, false));
        self.projected_kept(new, kept.reduce(Kept::beside).unwrap_or_default())
    }

    /// The columns a fold reads: the value and the ordering keys.
    pub(super) fn columns(&self) -> usize {
        self.fields.len()
    }

    /// [`projected`](Self::projected) for a batch of which the values `kept`
    /// (every column's bytes) go to this accumulator.
    pub(super) fn projected_kept(&self, new: usize, kept: Kept) -> usize {
        self.rows.projected_kept(new, kept)
    }

    /// Adds groups up to `n` with empty states.
    pub(super) fn resize(&mut self, n: usize) {
        self.rows.resize(n);
    }

    /// Reserves room for `new` more groups.
    pub(super) fn reserve(&mut self, new: usize) {
        self.rows.reserve(new);
    }

    /// `cols` (the value, then the keys) as the struct the groups collect.
    fn rows_of(&self, cols: &[ArrayRef]) -> Result<ArrayRef> {
        let cols = cols
            .iter()
            .zip(&self.fields)
            .map(|(c, f)| normalize(Arc::clone(c), f.data_type()))
            .collect::<Result<Vec<_>>>()?;
        StructArray::try_new(self.fields.clone(), cols, None)
            .map(|a| Arc::new(a) as ArrayRef)
            .map_err(|e| internal(e.to_string()))
    }

    /// Folds the valid rows of `cols` (the values, then one ordering-key
    /// column per key) into `groups`, in row order. With `run`, each snapshot
    /// takes the state after its row.
    pub(super) fn fold(
        &mut self,
        groups: &[u32],
        cols: &[&ArrayRef],
        valid: &dyn Fn(usize) -> bool,
        run: Option<&Running<'_>>,
    ) -> Result<()> {
        if cols.len() != self.fields.len() {
            return Err(internal(
                "a listagg fold of another shape than its value and keys".to_owned(),
            ));
        }
        if cols.iter().any(|c| c.len() != groups.len()) {
            return Err(internal(
                "a listagg column of another length than the group ids".to_owned(),
            ));
        }
        // An untyped NULL column holds no values: every state, a snapshot's
        // too, stays the empty one it was made as.
        if cols
            .first()
            .is_some_and(|c| matches!(c.data_type(), DataType::Null))
        {
            return Ok(());
        }
        let cols: Vec<ArrayRef> = cols.iter().map(|&c| Arc::clone(c)).collect();
        let rows = self.rows_of(&cols)?;
        self.rows.update(groups, &rows, valid, run)
    }

    /// Merges partial states (values lists, then one key list per key)
    /// into `groups`.
    pub(super) fn merge(&mut self, groups: &[u32], states: &[&ArrayRef]) -> Result<()> {
        let lists: Vec<&ListArray> = states
            .iter()
            .map(|s| {
                s.as_list_opt::<i32>().ok_or_else(|| {
                    internal(format!(
                        "a listagg state of another type than a list: {}",
                        s.data_type()
                    ))
                })
            })
            .collect::<Result<_>>()?;
        if lists.len() != self.fields.len() {
            return Err(internal(
                "a listagg state of another shape than its values and keys".to_owned(),
            ));
        }
        if lists.iter().any(|l| l.len() != groups.len()) {
            return Err(internal(
                "a listagg state of another length than the group ids".to_owned(),
            ));
        }
        // Each column's lists may start elsewhere in its values (a slice): cut
        // them to the values they span, so one set of offsets fits all.
        let mut offsets: Option<Vec<i32>> = None;
        let mut nulls: Option<NullBuffer> = None;
        let mut cols = Vec::with_capacity(lists.len());
        for l in &lists {
            let at = l.value_offsets();
            let first = at.first().copied().unwrap_or(0);
            let own: Vec<i32> = at.iter().map(|o| o.saturating_sub(first)).collect();
            let len = own.last().copied().unwrap_or(0);
            let (first, len) = (
                usize::try_from(first).unwrap_or(0),
                usize::try_from(len).unwrap_or(0),
            );
            cols.push(l.values().slice(first, len));
            nulls = NullBuffer::union(nulls.as_ref(), l.nulls());
            match &offsets {
                Some(o) if *o != own => {
                    return Err(internal(
                        "a listagg state whose values and keys differ".to_owned(),
                    ));
                }
                Some(_) => {}
                None => offsets = Some(own),
            }
        }
        let rows = self.rows_of(&cols)?;
        let list = ListArray::try_new(
            Arc::new(Field::new("element", rows.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(offsets.unwrap_or_else(|| vec![0]))),
            rows,
            nulls,
        )
        .map_err(|e| internal(e.to_string()))?;
        self.rows.merge(groups, &(Arc::new(list) as ArrayRef))
    }

    /// The partial states of groups `ids`: the values, then one list per
    /// ordering key (never NULL; empty groups hold empty lists).
    pub(super) fn state(&self, ids: &[u32]) -> Result<Vec<ArrayRef>> {
        let (offsets, rows) = self.rows.gathered(ids)?;
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        rows.as_struct()
            .columns()
            .iter()
            .map(|c| {
                let field = Arc::new(Field::new("element", c.data_type().clone(), true));
                ListArray::try_new(field, offsets.clone(), Arc::clone(c), None)
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(|e| internal(e.to_string()))
            })
            .collect()
    }

    /// The final values of groups `ids` (NULL for no value).
    pub(super) fn evaluate(&self, ids: &[u32]) -> Result<ArrayRef> {
        if self.orders.is_empty() {
            // Fold order is the chain's: nothing to gather.
            return self.output(ids.len(), |i, out| match ids.get(i) {
                Some(&g) => self.join_chain(g, out),
                None => Ok(false),
            });
        }
        let (offsets, rows) = self.rows.gathered(ids)?;
        let (value, keys) = rows
            .as_struct()
            .columns()
            .split_first()
            .ok_or_else(|| internal("a listagg state without values".to_owned()))?;
        let at = |i: usize| {
            let o = offsets.get(i).and_then(|&o| usize::try_from(o).ok());
            o.unwrap_or(0)
        };
        self.output(ids.len(), |i, out| {
            self.join_sorted(value, keys, at(i)..at(i + 1), out)
        })
    }

    /// A column of `n` values, each written by `join` into an empty buffer
    /// (NULL where it returns false): one value at a time, in one buffer.
    fn output(
        &self,
        n: usize,
        mut join: impl FnMut(usize, &mut Vec<u8>) -> Result<bool>,
    ) -> Result<ArrayRef> {
        let mut joined = Vec::new();
        if self.binary {
            let mut out = BinaryViewBuilder::with_capacity(n);
            for i in 0..n {
                joined.clear();
                if join(i, &mut joined)? {
                    out.append_value(&joined);
                } else {
                    out.append_null();
                }
            }
            Ok(Arc::new(out.finish()))
        } else {
            let mut out = StringViewBuilder::with_capacity(n);
            for i in 0..n {
                joined.clear();
                if join(i, &mut joined)? {
                    let text = std::str::from_utf8(&joined).map_err(|e| internal(e.to_string()))?;
                    out.append_value(text);
                } else {
                    out.append_null();
                }
            }
            Ok(Arc::new(out.finish()))
        }
    }

    /// Writes the values of group `g`, joined in fold order, to `out`; false
    /// for no value.
    fn join_chain(&self, g: u32, out: &mut Vec<u8>) -> Result<bool> {
        let mut any = false;
        self.rows.each_run(g, |values, rows| {
            let value = values
                .as_struct_opt()
                .and_then(|s| s.columns().first())
                .ok_or_else(|| internal("a listagg state without values".to_owned()))?;
            for row in rows {
                if any {
                    out.extend_from_slice(&self.delimiter);
                }
                any = true;
                out.extend_from_slice(value_bytes(value, row)?);
            }
            Ok(())
        })?;
        Ok(any)
    }

    /// Writes the values at `rows`, joined in the order of their `keys`, to
    /// `out`; false for no value.
    fn join_sorted(
        &self,
        value: &ArrayRef,
        keys: &[ArrayRef],
        rows: Range<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool> {
        let mut rows: Vec<usize> = rows.collect();
        rows.sort_by(|&a, &b| self.row_cmp(keys, a, b));
        for (i, &row) in rows.iter().enumerate() {
            if i > 0 {
                out.extend_from_slice(&self.delimiter);
            }
            out.extend_from_slice(value_bytes(value, row)?);
        }
        Ok(!rows.is_empty())
    }

    /// Spark's ordering of rows `a` and `b` by the ordering keys.
    fn row_cmp(&self, keys: &[ArrayRef], a: usize, b: usize) -> Ordering {
        for (key, &(desc, nulls_first)) in keys.iter().zip(&self.orders) {
            let ord = key_cmp(key, a, key, b, key.data_type(), nulls_first);
            let ord = if desc { ord.reverse() } else { ord };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// The non-NULL value bytes of `col` at `row`.
fn value_bytes(col: &ArrayRef, row: usize) -> Result<&[u8]> {
    debug_assert!(col.is_valid(row));
    Ok(match col.data_type() {
        DataType::Utf8View => col.as_string_view().value(row).as_bytes(),
        DataType::Utf8 => col.as_string::<i32>().value(row).as_bytes(),
        DataType::BinaryView => col.as_binary_view().value(row),
        DataType::Binary => col.as_binary::<i32>().value(row),
        t => return Err(internal(format!("a listagg value of type {t}"))),
    })
}

/// Spark's ordering of two ordering-key values: NULLs first or last as
/// written, NaN the largest, `-0.0` equal to `0.0`.
fn key_cmp(
    x: &ArrayRef,
    xr: usize,
    y: &ArrayRef,
    yr: usize,
    t: &DataType,
    nulls_first: bool,
) -> Ordering {
    let (xn, yn) = (!x.is_valid(xr), !y.is_valid(yr));
    match (xn, yn) {
        (true, true) => return Ordering::Equal,
        (true, false) => {
            return if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        (false, true) => {
            return if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        (false, false) => {}
    }
    match t {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Date32
        | DataType::Interval(IntervalUnit::YearMonth)
        | DataType::Int64
        | DataType::Timestamp(..)
        | DataType::Boolean
        | DataType::Decimal64(..)
        | DataType::Decimal128(..) => int_key(x, xr).cmp(&int_key(y, yr)),
        DataType::Float32 | DataType::Float64 => {
            let (u, v) = (float_key(x, xr), float_key(y, yr));
            match (u.is_nan(), v.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => u.partial_cmp(&v).unwrap_or(Ordering::Equal),
            }
        }
        DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
            byte_key(x, xr).cmp(byte_key(y, yr))
        }
        // `ListAggAcc::new` refuses every other key type.
        _ => Ordering::Equal,
    }
}

/// Whether `key_cmp` orders keys of type `t`.
fn orderable(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Interval(IntervalUnit::YearMonth)
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Boolean
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::BinaryView
    )
}

/// `a[i]` as an `i128` (integral, boolean, decimal, date, timestamp).
fn int_key(a: &ArrayRef, i: usize) -> i128 {
    match a.data_type() {
        DataType::Int8 => i128::from(a.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => i128::from(a.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => i128::from(a.as_primitive::<Int32Type>().value(i)),
        DataType::Date32 => i128::from(a.as_primitive::<Date32Type>().value(i)),
        DataType::Interval(IntervalUnit::YearMonth) => {
            i128::from(a.as_primitive::<IntervalYearMonthType>().value(i))
        }
        DataType::Int64 => i128::from(a.as_primitive::<Int64Type>().value(i)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            i128::from(a.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        DataType::Boolean => i128::from(a.as_boolean().value(i)),
        DataType::Decimal64(..) => i128::from(a.as_primitive::<Decimal64Type>().value(i)),
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().value(i),
        _ => 0,
    }
}

/// `a[i]` as an `f64` (floats only; anything else is zero).
fn float_key(a: &ArrayRef, i: usize) -> f64 {
    if *a.data_type() == DataType::Float32 {
        return f64::from(a.as_primitive::<Float32Type>().value(i));
    }
    if *a.data_type() == DataType::Float64 {
        return a.as_primitive::<Float64Type>().value(i);
    }
    0.0
}

/// `a[i]` as bytes (strings and binaries; anything else is empty).
fn byte_key(a: &ArrayRef, i: usize) -> &[u8] {
    match a.data_type() {
        DataType::Utf8View => a.as_string_view().value(i).as_bytes(),
        DataType::Utf8 => a.as_string::<i32>().value(i).as_bytes(),
        DataType::BinaryView => a.as_binary_view().value(i),
        DataType::Binary => a.as_binary::<i32>().value(i),
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Fields, IntervalUnit, TimeUnit};
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn new(key: DataType) -> Result<ListAggAcc> {
        ListAggAcc::new(
            Vec::new(),
            vec![(false, false)],
            DataType::Utf8View,
            vec![key],
        )
    }

    /// Keys without a value ordering are refused rather than left unsorted.
    #[test]
    fn unorderable_keys_are_refused() {
        for key in [
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true)])),
            DataType::List(Arc::new(Field::new("e", DataType::Int32, true))),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Duration(TimeUnit::Microsecond),
        ] {
            let e = new(key.clone()).err().map(|e| e.error_class());
            assert_eq!(e, Some(ErrorClass::KrishivUnsupportedFeature), "{key}");
        }
    }

    #[test]
    fn orderable_keys_are_accepted() {
        for key in [
            DataType::Int8,
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Float64,
            DataType::Utf8View,
            DataType::Decimal128(10, 2),
        ] {
            assert!(new(key.clone()).is_ok(), "{key}");
        }
    }

    fn strs(v: Vec<&str>) -> ArrayRef {
        Arc::new(arrow_array::StringArray::from(v))
    }

    fn ints(v: Vec<i32>) -> ArrayRef {
        Arc::new(arrow_array::Int32Array::from(v))
    }

    /// Partial states round-trip: folded values come out as lists, merge
    /// into a second accumulator in key order.
    #[test]
    fn states_merge_in_key_order() {
        let mut a = ListAggAcc::new(
            b",".to_vec(),
            vec![(false, false)],
            DataType::Utf8View,
            vec![DataType::Int32],
        )
        .unwrap();
        a.resize(2);
        a.reserve(1);
        let values = strs(vec!["c", "a", "b", "z"]);
        let keys = ints(vec![3, 1, 2, 9]);
        // Row 3 is filtered out; rows 0..3 go to groups 0, 0, 1.
        a.fold(&[0, 0, 1, 1], &[&values, &keys], &|i| i != 3, None)
            .unwrap();
        let states = a.state(&[0, 1]).unwrap();
        assert_eq!(states.len(), 2);
        let mut b = ListAggAcc::new(
            b",".to_vec(),
            vec![(false, false)],
            DataType::Utf8View,
            vec![DataType::Int32],
        )
        .unwrap();
        b.resize(3);
        let refs: Vec<&ArrayRef> = states.iter().collect();
        b.merge(&[2, 2], &refs).unwrap();
        let out = b.evaluate(&[0, 1, 2]).unwrap();
        let out = out.as_string_view();
        assert!(out.is_null(0));
        assert!(out.is_null(1));
        assert_eq!(out.value(2), "a,b,c");
    }

    /// An unordered group joins its values in fold order across batches, with
    /// other groups' rows between them, as text and as binary.
    #[test]
    fn unordered_groups_join_in_fold_order() {
        let one = |t: DataType, batches: [ArrayRef; 2]| {
            let mut a = ListAggAcc::new(b"; ".to_vec(), Vec::new(), t, Vec::new()).unwrap();
            a.resize(3);
            // Group 0 has runs of two rows and of one, and a row left out.
            a.fold(&[0, 0, 1, 0], &[&batches[0]], &|_| true, None)
                .unwrap();
            a.fold(&[1, 0, 0, 0], &[&batches[1]], &|i| i != 2, None)
                .unwrap();
            a.evaluate(&[1, 2, 0]).unwrap()
        };
        let texts = [
            strs(vec!["a", "", "b", "c"]),
            strs(vec!["d", "e", "x", "f"]),
        ];
        let out = one(DataType::Utf8View, texts);
        let got: Vec<Option<&str>> = out.as_string_view().iter().collect();
        assert_eq!(got, [Some("b; d"), None, Some("a; ; c; e; f")]);
        let bytes = |v: Vec<&[u8]>| Arc::new(arrow_array::BinaryArray::from(v)) as ArrayRef;
        let batches = [
            bytes(vec![b"\xff", b"", b"b", b"c"]),
            bytes(vec![b"d", b"e", b"x", b"f"]),
        ];
        let out = one(DataType::BinaryView, batches);
        let got: Vec<Option<&[u8]>> = out.as_binary_view().iter().collect();
        let long: &[u8] = b"\xff; ; c; e; f";
        assert_eq!(got, [Some(b"b; d".as_slice()), None, Some(long)]);
    }

    /// A projection covers the value and every ordering key, raw and merged.
    #[test]
    fn projections_cover_every_key() {
        let long = |p: &str| -> ArrayRef {
            let texts = (0..2_000).map(|i| format!("{p}-{i:06}-long-enough-for-a-buffer"));
            Arc::new(arrow_array::StringViewArray::from_iter_values(texts))
        };
        let cols = [long("value"), long("first"), long("second")];
        let acc = || {
            let t = DataType::Utf8View;
            let orders = vec![(false, false); 2];
            ListAggAcc::new(Vec::new(), orders, t.clone(), vec![t.clone(), t]).unwrap()
        };
        let groups: Vec<u32> = (0..2_000).map(|i| i % 7).collect();
        let ids: Vec<u32> = (0..7).collect();
        let (mut a, mut b) = (acc(), acc());
        for new in [7, 0] {
            let want = a.projected(new, &|n| cols.get(n), false);
            a.reserve(new);
            a.resize(7);
            let refs: Vec<&ArrayRef> = cols.iter().collect();
            a.fold(&groups, &refs, &|_| true, None).unwrap();
            assert!(a.size() <= want, "{} > {want}", a.size());
            let states = a.state(&ids).unwrap();
            let want = b.projected(new, &|n| states.get(n), true);
            b.reserve(new);
            b.resize(7);
            let refs: Vec<&ArrayRef> = states.iter().collect();
            b.merge(&ids, &refs).unwrap();
            assert!(b.size() <= want, "{} > {want}", b.size());
        }
    }

    /// Misshapen folds and states are refused, not misread.
    #[test]
    fn misshapen_inputs_are_refused() {
        let mut a = new(DataType::Int32).unwrap();
        a.resize(1);
        let values = strs(vec!["a"]);
        let keys = ints(vec![1]);
        assert!(a.fold(&[0], &[], &|_| true, None).is_err());
        assert!(a.fold(&[0], &[&values], &|_| true, None).is_err());
        assert!(a.fold(&[0, 0], &[&values, &keys], &|_| true, None).is_err());
        let nulls: ArrayRef = arrow_array::new_null_array(&DataType::Null, 1);
        a.fold(&[0], &[&nulls, &keys], &|_| true, None).unwrap();
        // A state that is not a list, has the wrong arity, or the wrong length.
        assert!(a.merge(&[0], &[&values, &keys]).is_err());
        let states = a.state(&[0]).unwrap();
        let one: Vec<&ArrayRef> = states.iter().take(1).collect();
        assert!(a.merge(&[0], &one).is_err());
        let both: Vec<&ArrayRef> = states.iter().collect();
        assert!(a.merge(&[0, 0], &both).is_err());
    }
}
