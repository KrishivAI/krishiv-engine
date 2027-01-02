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
                let rows: Vec<_> = (0..key.len()).map(|i| (i, i + 1)).collect();
                measure(ty, key, &rows, &mut most);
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

/// Adds the most elements one key has in each list of `array`, of type `ty`; `keys` are the rows of `array` that belong
/// to each key. A list this cannot read has no limit, so that only the encoded bytes bound it.
fn measure(ty: &DataType, array: &dyn Array, keys: &[(usize, usize)], most: &mut Vec<usize>) {
    match (ty, array.data_type()) {
        (DataType::List(f), DataType::List(_)) => {
            let a = array.as_list::<i32>();
            let keys = elements(a.offsets(), keys, most);
            measure(f.data_type(), a.values(), &keys, most);
        }
        (DataType::LargeList(f), DataType::LargeList(_)) => {
            let a = array.as_list::<i64>();
            let keys = elements(a.offsets(), keys, most);
            measure(f.data_type(), a.values(), &keys, most);
        }
        (DataType::Map(f, _), DataType::Map(..)) => {
            let a = array.as_map();
            let keys = elements(a.offsets(), keys, most);
            measure(f.data_type(), a.entries(), &keys, most);
        }
        (DataType::FixedSizeList(f, n), DataType::FixedSizeList(_, m)) if n == m => {
            let n = usize::try_from(*n).unwrap_or(0);
            let keys: Vec<_> = keys.iter().map(|&(from, to)| (from * n, to * n)).collect();
            measure(
                f.data_type(),
                array.as_fixed_size_list().values(),
                &keys,
                most,
            );
        }
        (DataType::Struct(fields), DataType::Struct(given)) if fields.len() == given.len() => {
            for (f, column) in fields.iter().zip(array.as_struct().columns()) {
                if lists(f.data_type()) > 0 {
                    measure(f.data_type(), column, keys, most);
                }
            }
        }
        _ => most.extend(std::iter::repeat_n(usize::MAX, lists(ty))),
    }
}

/// The elements that belong to each key, whose lists are at `keys`; adds the most of one key.
fn elements<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    keys: &[(usize, usize)],
    most: &mut Vec<usize>,
) -> Vec<(usize, usize)> {
    let keys: Vec<_> = (keys.iter())
        .map(|&(from, to)| (offsets[from].as_usize(), offsets[to].as_usize()))
        .collect();
    most.push(keys.iter().map(|(from, to)| to - from).max().unwrap_or(0));
    keys
}
