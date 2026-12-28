// SPDX-License-Identifier: Apache-2.0
//! What a batch adds to the aggregates that keep their values
//! (`collect_list`, `collect_set`, `listagg`, `mode`), per radix partition: a
//! partition's stores double on their own, so each is projected from its own
//! rows.

use std::borrow::Cow;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait};
use arrow_schema::DataType;

use super::collect::views_len;
use super::mode::row_lens;

/// The values one partition keeps of a batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Kept {
    /// The values: rows, or the elements of their state lists.
    pub(crate) values: usize,
    /// An upper bound of the bytes a kept copy of them holds.
    pub(crate) bytes: usize,
    /// The bytes of their [encoding](crate::hash::KeyEncoder) as distinct
    /// values, for the nested types, whose elements it pads to many times
    /// their size; 0 for the others and where it was not asked for.
    pub(crate) encoded: usize,
    /// The bytes of the longest of them as Spark's row, at most, where
    /// `encoded` is held and a `mode` hashes the type so: a tie writes one at
    /// a time.
    pub(crate) widest: usize,
}

impl Kept {
    /// What the whole of column `a` adds; `states` says it holds lists of
    /// values, `distinct` that their encoding is kept too.
    pub(crate) fn whole(a: &ArrayRef, states: bool, distinct: bool) -> Self {
        let rows = Of::One(a.len());
        Self::by_part(a, states, distinct, &rows, 1)
            .first()
            .copied()
            .unwrap_or_default()
    }

    /// [`whole`](Self::whole) for each of `parts` partitions, row `i` being
    /// of partition `of[i]`.
    pub(crate) fn of_rows(
        a: &ArrayRef,
        states: bool,
        distinct: bool,
        of: &[u8],
        parts: usize,
    ) -> Vec<Self> {
        Self::by_part(a, states, distinct, &Of::Each(Cow::Borrowed(of)), parts)
    }

    /// An upper bound of the bytes of their (group, value) pairs in a key
    /// table: the encoding of each value, at most twice its kept bytes unless
    /// nested, with its group's 5 bytes.
    pub(crate) fn pair_bytes(self) -> usize {
        self.bytes
            .saturating_mul(2)
            .max(self.encoded)
            .saturating_add(self.values.saturating_mul(8))
    }

    fn by_part(
        a: &ArrayRef,
        states: bool,
        distinct: bool,
        rows: &Of<'_>,
        parts: usize,
    ) -> Vec<Self> {
        let mut bytes = vec![0; parts];
        let mut encoded = vec![0; parts];
        let mut widest = vec![0_usize; parts];
        let mut encode = |a: &dyn Array, of: &Of<'_>| {
            if distinct && a.data_type().is_nested() {
                let lens = encoded_lens(a);
                if let Of::One(_) = of {
                    grow(&mut encoded, 0, lens.iter().sum());
                }
                of.each(|i, p| grow(&mut encoded, p, lens.get(i).copied().unwrap_or(0)));
                let lens = row_lens(a);
                let mut widen = |p: usize, len: Option<&usize>| {
                    if let (Some(w), Some(&len)) = (widest.get_mut(p), len) {
                        *w = len.max(*w);
                    }
                };
                if let Of::One(_) = of {
                    widen(0, lens.iter().max());
                }
                of.each(|i, p| widen(p, lens.get(i)));
            }
        };
        let values = match a.as_list_opt::<i32>() {
            Some(l) if states => {
                let (values, of) = elements(l.value_offsets(), l.values().as_ref(), rows);
                add(values.as_ref(), &of, &mut bytes);
                encode(values.as_ref(), &of);
                of.counts(parts)
            }
            _ => {
                add(a.as_ref(), rows, &mut bytes);
                encode(a.as_ref(), rows);
                rows.counts(parts)
            }
        };
        let kept = values.into_iter().zip(bytes).zip(encoded).zip(widest);
        kept.map(|(((values, bytes), encoded), widest)| Self {
            values,
            bytes,
            encoded,
            widest,
        })
        .collect()
    }

    /// Both together: another column of the same values.
    pub(crate) fn beside(self, other: Self) -> Self {
        Self {
            values: self.values.max(other.values),
            bytes: self.bytes.saturating_add(other.bytes),
            encoded: self.encoded.saturating_add(other.encoded),
            widest: self.widest.max(other.widest),
        }
    }
}

/// The bytes the row format takes for each row of `a` (`arrow_row`'s
/// `row_lengths`, which it does not offer), or a few more where a row is NULL.
fn encoded_lens(a: &dyn Array) -> Vec<usize> {
    use DataType as T;
    /// A NULL, an empty or a `len`-byte value in blocks: of 8 bytes and a mark
    /// up to 32 bytes, then of 32.
    fn padded(len: usize) -> usize {
        if len <= 32 {
            1 + len.div_ceil(8) * 9
        } else {
            4 + len.div_ceil(32) * 33 + 1
        }
    }
    /// A mark and each element's row as a value of its own.
    fn lists<O: OffsetSizeTrait>(offsets: &[O], values: &dyn Array) -> Vec<usize> {
        let (values, _) = elements(offsets, values, &Of::One(0));
        let lens = encoded_lens(values.as_ref());
        let mut lens = lens.into_iter();
        let len = |w: &[O]| {
            let n = w.first().zip(w.last());
            let n = n.map_or(0, |(s, e)| e.as_usize().saturating_sub(s.as_usize()));
            1 + lens.by_ref().take(n).map(padded).sum::<usize>()
        };
        offsets.windows(2).map(len).collect()
    }
    let n = a.len();
    fn spans<O: OffsetSizeTrait>(offsets: &[O]) -> Vec<usize> {
        let len = |w: &[O]| {
            let n = w.first().zip(w.last());
            n.map_or(0, |(s, e)| e.as_usize().saturating_sub(s.as_usize()))
        };
        offsets.windows(2).map(|w| padded(len(w))).collect()
    }
    let views = |views: &[u128]| {
        let len = |v: &u128| usize::try_from(v & 0xFFFF_FFFF).unwrap_or(0);
        views.iter().map(|v| padded(len(v))).collect()
    };
    match a.data_type() {
        _ if n == 0 => Vec::new(),
        T::Null | T::Boolean => vec![2; n],
        T::FixedSizeBinary(size) => vec![1 + usize::try_from(*size).unwrap_or(0); n],
        T::Utf8 => spans(a.as_string::<i32>().value_offsets()),
        T::Binary => spans(a.as_binary::<i32>().value_offsets()),
        T::LargeUtf8 => spans(a.as_string::<i64>().value_offsets()),
        T::LargeBinary => spans(a.as_binary::<i64>().value_offsets()),
        T::Utf8View => views(a.as_string_view().views()),
        T::BinaryView => views(a.as_binary_view().views()),
        T::Struct(_) => {
            let mut lens = vec![1; n];
            for c in a.as_struct().columns() {
                // A NULL struct has NULL fields, none longer than a value.
                for (l, c) in lens.iter_mut().zip(encoded_lens(c.as_ref())) {
                    *l += c;
                }
            }
            lens
        }
        T::List(_) => {
            let l = a.as_list::<i32>();
            lists(l.value_offsets(), l.values().as_ref())
        }
        T::LargeList(_) => {
            let l = a.as_list::<i64>();
            lists(l.value_offsets(), l.values().as_ref())
        }
        T::Map(..) => {
            let m = a.as_map();
            lists(m.value_offsets(), m.entries())
        }
        T::FixedSizeList(_, size) => {
            let lens = encoded_lens(a.as_fixed_size_list().values().as_ref());
            let size = usize::try_from(*size).unwrap_or(0);
            // A NULL has elements too, which are not encoded.
            let each = |i: usize| lens.iter().skip(i * size).take(size).sum::<usize>();
            (0..n)
                .map(|i| 1 + if a.is_valid(i) { each(i) } else { 0 })
                .collect()
        }
        t => match t.primitive_width() {
            Some(width) => vec![1 + width; n],
            // A carrier that shares values between rows (a dictionary): no
            // value is longer than all of them.
            None => vec![padded(a.get_buffer_memory_size()); n],
        },
    }
}

/// The partition of each row of a column.
enum Of<'a> {
    /// So many rows, all of partition 0.
    One(usize),
    Each(Cow<'a, [u8]>),
}

impl Of<'_> {
    fn counts(&self, parts: usize) -> Vec<usize> {
        let mut counts = vec![0; parts];
        self.each(|_, p| {
            if let Some(c) = counts.get_mut(p) {
                *c += 1;
            }
        });
        if let (Self::One(n), Some(c)) = (self, counts.first_mut()) {
            *c = *n;
        }
        counts
    }

    /// Calls `f` with each row and its partition; not for [`One`](Self::One).
    fn each(&self, mut f: impl FnMut(usize, usize)) {
        if let Self::Each(of) = self {
            for (row, &p) in of.iter().enumerate() {
                f(row, usize::from(p));
            }
        }
    }
}

/// The elements that `offsets` span of `values`, each of its row's partition.
fn elements<O: OffsetSizeTrait>(
    offsets: &[O],
    values: &dyn Array,
    rows: &Of<'_>,
) -> (ArrayRef, Of<'static>) {
    let first = offsets.first().map_or(0, |o| o.as_usize());
    let last = offsets.last().map_or(0, |o| o.as_usize());
    let len = last.saturating_sub(first);
    let of = match rows {
        Of::One(_) => Of::One(len),
        Of::Each(of) => {
            let mut each = Vec::with_capacity(len);
            for (&p, w) in of.iter().zip(offsets.windows(2)) {
                let n = w.first().zip(w.last());
                let n = n.map_or(0, |(s, e)| e.as_usize().saturating_sub(s.as_usize()));
                each.resize(each.len() + n, p);
            }
            Of::Each(Cow::Owned(each))
        }
    };
    (values.slice(first, len), of)
}

/// Adds to `bytes` what the rows of `a` take in each partition: at least
/// [`kept_bytes`](super::collect::kept_bytes) of that partition's rows, with
/// strings and binaries as the views they are kept as.
fn add(a: &dyn Array, of: &Of<'_>, bytes: &mut [usize]) {
    use DataType as T;
    let counts = of.counts(bytes.len());
    // `width` bytes a row, and for a partition with any the validity and an
    // offset more than rows.
    let mut fixed = |width: usize| {
        for (b, &n) in bytes.iter_mut().zip(&counts) {
            if n > 0 {
                *b = b
                    .saturating_add(n.saturating_mul(width))
                    .saturating_add(n.div_ceil(8) + size_of::<i64>());
            }
        }
    };
    match a.data_type() {
        T::Null => fixed(0),
        T::Boolean => fixed(1),
        T::FixedSizeBinary(size) => fixed(usize::try_from(*size).unwrap_or(0)),
        T::Utf8 | T::Binary | T::LargeUtf8 | T::LargeBinary | T::Utf8View | T::BinaryView => {
            fixed(size_of::<u128>());
            texts(a, of, bytes);
        }
        T::Struct(_) => {
            fixed(0);
            for c in a.as_struct().columns() {
                add(c.as_ref(), of, bytes);
            }
        }
        T::List(_) => {
            fixed(size_of::<i32>());
            let l = a.as_list::<i32>();
            let (values, of) = elements(l.value_offsets(), l.values().as_ref(), of);
            add(values.as_ref(), &of, bytes);
        }
        T::LargeList(_) => {
            fixed(size_of::<i64>());
            let l = a.as_list::<i64>();
            let (values, of) = elements(l.value_offsets(), l.values().as_ref(), of);
            add(values.as_ref(), &of, bytes);
        }
        T::Map(..) => {
            fixed(size_of::<i32>());
            let m = a.as_map();
            let (values, of) = elements(m.value_offsets(), m.entries(), of);
            add(values.as_ref(), &of, bytes);
        }
        T::FixedSizeList(_, size) => {
            fixed(0);
            let l = a.as_fixed_size_list();
            let size = usize::try_from(*size).unwrap_or(0);
            let of = match of {
                Of::One(n) => Of::One(n.saturating_mul(size)),
                Of::Each(of) => {
                    let each = of.iter().flat_map(|&p| std::iter::repeat_n(p, size));
                    Of::Each(Cow::Owned(each.collect()))
                }
            };
            add(l.values().as_ref(), &of, bytes);
        }
        t => match t.primitive_width() {
            Some(width) => fixed(width),
            // A carrier that shares values between rows (a dictionary): each
            // partition may hold them all.
            None => {
                fixed(0);
                let all = a.get_buffer_memory_size();
                for (b, &n) in bytes.iter_mut().zip(&counts) {
                    if n > 0 {
                        *b = b.saturating_add(all);
                    }
                }
            }
        },
    }
}

/// Adds the lengths of the string or binary values of `a`.
fn texts(a: &dyn Array, of: &Of<'_>, bytes: &mut [usize]) {
    use DataType as T;
    match a.data_type() {
        T::Utf8 => spans(a.as_string::<i32>().value_offsets(), of, bytes),
        T::Binary => spans(a.as_binary::<i32>().value_offsets(), of, bytes),
        T::LargeUtf8 => spans(a.as_string::<i64>().value_offsets(), of, bytes),
        T::LargeBinary => spans(a.as_binary::<i64>().value_offsets(), of, bytes),
        T::Utf8View => views(a, a.as_string_view().views(), of, bytes),
        T::BinaryView => views(a, a.as_binary_view().views(), of, bytes),
        _ => {}
    }
}

/// Adds `len` to partition `p`.
fn grow(bytes: &mut [usize], p: usize, len: usize) {
    if let Some(b) = bytes.get_mut(p) {
        *b = b.saturating_add(len);
    }
}

fn spans<O: OffsetSizeTrait>(offsets: &[O], of: &Of<'_>, bytes: &mut [usize]) {
    let at = |i: usize| offsets.get(i).map_or(0, |o| o.as_usize());
    if let Of::One(n) = of {
        grow(bytes, 0, at(*n).saturating_sub(at(0)));
    }
    of.each(|i, p| grow(bytes, p, at(i + 1).saturating_sub(at(i))));
}

fn views(a: &dyn Array, views: &[u128], of: &Of<'_>, bytes: &mut [usize]) {
    if let Of::One(_) = of {
        grow(bytes, 0, views_len(a));
    }
    of.each(|i, p| {
        let len = views.get(i).map_or(0, |v| v & 0xFFFF_FFFF);
        grow(bytes, p, usize::try_from(len).unwrap_or(0));
    });
}

#[cfg(test)]
mod tests;
