// SPDX-License-Identifier: Apache-2.0
//! How many values the decoded keys of some groups hold, told before they are decoded: a key with a list may hold far
//! more of them than it has columns, and the encoded bytes of a key do not tell which of its columns they belong to.

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait};
use arrow_buffer::OffsetBuffer;
use arrow_schema::DataType;

/// The fewest bytes of an encoded key that one element of a list takes: two that frame it and a block of 8.
const ELEMENT: usize = 10;

/// The most elements one key has had in each list and map of the key types, also in those inside others, in the order
/// of the types.
#[derive(Debug, Default)]
pub(super) struct ListKeys(Vec<usize>);

impl ListKeys {
    pub(super) fn new(types: &[DataType]) -> Self {
        Self(vec![0; types.iter().map(lists).sum()])
    }

    /// The most elements of one row of `keys`, columns of `types`; nothing where the types have no list.
    pub(super) fn of(types: &[DataType], keys: &[ArrayRef]) -> Self {
        let mut most = Vec::new();
        for (ty, key) in types.iter().zip(keys) {
            if lists(ty) > 0 {
                measure(ty, key, key.len(), &|i| (i, i + 1), &mut most);
            }
        }
        Self(most)
    }

    /// Takes in the keys `other` was measured on.
    pub(super) fn widen(&mut self, other: &Self) {
        for (a, b) in self.0.iter_mut().zip(&other.0) {
            *a = (*a).max(*b);
        }
    }

    /// An upper bound of the values in the decoded columns `types` of `rows` keys of `encoded` bytes in all: each row,
    /// field and element, whatever its type is, counts as one.
    pub(super) fn values(&self, types: &[DataType], rows: usize, encoded: usize) -> usize {
        let mut count = Count {
            most: self.0.iter(),
            keys: rows,
            fit: encoded / ELEMENT,
        };
        (types.iter().map(|ty| count.values(ty, rows))).fold(0, usize::saturating_add)
    }
}

struct Count<'a> {
    most: std::slice::Iter<'a, usize>,
    keys: usize,
    /// The elements that the encoded bytes have room for.
    fit: usize,
}

impl Count<'_> {
    /// The values of a column of type `ty` with `rows` rows.
    fn values(&mut self, ty: &DataType, rows: usize) -> usize {
        let inner = match ty {
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::Map(f, _) => {
                let most = self.most.next().copied().unwrap_or(usize::MAX);
                let elements = self.keys.saturating_mul(most).min(self.fit);
                self.values(f.data_type(), elements)
            }
            // Its elements have no bytes of their own where it is NULL.
            DataType::FixedSizeList(f, n) => {
                let n = usize::try_from(*n).unwrap_or(0);
                self.values(f.data_type(), rows.saturating_mul(n))
            }
            DataType::Struct(fields) => (fields.iter())
                .map(|f| self.values(f.data_type(), rows))
                .fold(0, usize::saturating_add),
            _ => 0,
        };
        rows.saturating_add(inner)
    }
}

/// How many lists and maps lie inside each other in `ty`, at most. A list is decoded from a copy of its encoded
/// elements, which stays until they are decoded, so that many copies of a key are held at once.
pub(super) fn depth(ty: &DataType) -> usize {
    match ty {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => 1 + depth(f.data_type()),
        DataType::FixedSizeList(f, _) => depth(f.data_type()),
        DataType::Struct(fields) => {
            (fields.iter().map(|f| depth(f.data_type())).max()).unwrap_or(0)
        }
        _ => 0,
    }
}

/// The lists and maps in `ty`.
fn lists(ty: &DataType) -> usize {
    match ty {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => 1 + lists(f.data_type()),
        DataType::FixedSizeList(f, _) => lists(f.data_type()),
        DataType::Struct(fields) => fields.iter().map(|f| lists(f.data_type())).sum(),
        _ => 0,
    }
}

/// The rows of an array that belong to a key, from its first to the one behind its last.
type Rows<'a> = &'a dyn Fn(usize) -> (usize, usize);

/// Adds the most elements one of the `n` keys has in each list of `array`, of type `ty`; `rows` gives the rows of
/// `array` that belong to a key. This runs before the memory of the batch is held, so it looks the rows up through the
/// offsets and keeps none. A list this cannot read has no limit, so that only the encoded bytes bound it: the two list
/// views, which no column has (`krishiv_types` refuses them).
fn measure(ty: &DataType, array: &dyn Array, n: usize, rows: Rows<'_>, most: &mut Vec<usize>) {
    match (ty, array.data_type()) {
        (DataType::List(f), DataType::List(_)) => {
            let a = array.as_list::<i32>();
            elements(f.data_type(), a.offsets(), a.values(), n, rows, most);
        }
        (DataType::LargeList(f), DataType::LargeList(_)) => {
            let a = array.as_list::<i64>();
            elements(f.data_type(), a.offsets(), a.values(), n, rows, most);
        }
        (DataType::Map(f, _), DataType::Map(..)) => {
            let a = array.as_map();
            elements(f.data_type(), a.offsets(), a.entries(), n, rows, most);
        }
        (DataType::FixedSizeList(f, size), DataType::FixedSizeList(_, m)) if size == m => {
            let size = usize::try_from(*size).unwrap_or(0);
            let inner = |key| {
                let (from, to) = rows(key);
                (from * size, to * size)
            };
            let values = array.as_fixed_size_list().values();
            measure(f.data_type(), values, n, &inner, most);
        }
        (DataType::Struct(fields), DataType::Struct(given)) if fields.len() == given.len() => {
            for (f, column) in fields.iter().zip(array.as_struct().columns()) {
                if lists(f.data_type()) > 0 {
                    measure(f.data_type(), column, n, rows, most);
                }
            }
        }
        _ => most.extend(std::iter::repeat_n(usize::MAX, lists(ty))),
    }
}

/// [`measure`] of a list with these `offsets` into `values`, of type `ty`.
fn elements<O: OffsetSizeTrait>(
    ty: &DataType,
    offsets: &OffsetBuffer<O>,
    values: &dyn Array,
    n: usize,
    rows: Rows<'_>,
    most: &mut Vec<usize>,
) {
    let inner = |key| {
        let (from, to) = rows(key);
        (offsets[from].as_usize(), offsets[to].as_usize())
    };
    let count = |key| {
        let (from, to) = inner(key);
        to - from
    };
    most.push((0..n).map(count).max().unwrap_or(0));
    if lists(ty) > 0 {
        measure(ty, values, n, &inner, most);
    }
}
