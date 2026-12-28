// SPDX-License-Identifier: Apache-2.0
//! Version 2 of the routing hash `H_kg`: the hashes of array, struct and map values, built from the hashes of
//! their elements (0.4 gap 5). The definition is in the [module docs](super).

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait, StructArray};
use arrow_buffer::ArrowNativeType as _;
use krishiv_types::arrow::{is_spatial_struct, is_variant_struct};

use super::{column_hashes, fold_column, xxh64_fixed};
use crate::error::KernelError;

/// The start of an array's fold (version 2; this and the three below are the next fractional digits of pi after
/// [`FOLD_INIT`](super::FOLD_INIT)).
pub const LIST_INIT: u64 = 0x1319_8A2E_0370_7344;
/// The start of a struct's fold (version 2).
pub const STRUCT_INIT: u64 = 0xA409_3822_299F_31D0;
/// The start of a map's fold (version 2).
pub const MAP_INIT: u64 = 0x082E_FA98_EC4E_6C89;
/// The start of the fold of one map entry, its key then its value (version 2).
pub const ENTRY_INIT: u64 = 0x4528_21E6_38D0_1377;

/// The hash of an array's or a map's length.
#[inline]
fn len_hash(len: usize) -> u64 {
    xxh64_fixed::<8>(len as u128)
}

/// How many child values are hashed at a time, so the scratch does not grow with the lists.
const CHUNK: usize = 1024;

/// Writes the hashes of the `len` values of `child` from `start` to `hashes`, and nothing else.
fn child_hashes(
    child: &dyn Array,
    start: usize,
    len: usize,
    hashes: &mut Vec<u64>,
) -> Result<(), KernelError> {
    hashes.resize(len, 0);
    column_hashes(child.slice(start, len).as_ref(), hashes)
}

/// The start and length of the elements `offsets` spans.
fn span<O: OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    let first = offsets.first().map_or(0, |o| o.as_usize());
    let last = offsets.last().map_or(0, |o| o.as_usize());
    (first, last.saturating_sub(first))
}

/// The hashes of a run of a list's child values, in order, [`CHUNK`] at a time.
struct Elements<'a> {
    child: &'a dyn Array,
    /// The next value to hash, and how many are left from there.
    next: usize,
    left: usize,
    hashes: Vec<u64>,
    /// How many of `hashes` were taken.
    taken: usize,
}

impl<'a> Elements<'a> {
    /// Hashes the first chunk, which refuses a type without a routing hash even when there are no values.
    fn new(child: &'a dyn Array, start: usize, len: usize) -> Result<Self, KernelError> {
        let mut elements = Self {
            child,
            next: start,
            left: len,
            hashes: Vec::new(),
            taken: 0,
        };
        elements.refill()?;
        Ok(elements)
    }

    fn refill(&mut self) -> Result<(), KernelError> {
        let len = self.left.min(CHUNK);
        child_hashes(self.child, self.next, len, &mut self.hashes)?;
        self.next = self.next.saturating_add(len);
        self.left = self.left.saturating_sub(len);
        self.taken = 0;
        Ok(())
    }

    /// The hash of the list of the next `len` values.
    fn list_hash(&mut self, len: usize) -> Result<u64, KernelError> {
        let mut hash = fold_column(LIST_INIT, len_hash(len));
        let mut wanted = len;
        while wanted > 0 {
            if self.taken == self.hashes.len() {
                self.refill()?;
            }
            let rest = self.hashes.get(self.taken..).unwrap_or_default();
            let part = rest.get(..wanted).unwrap_or(rest);
            if part.is_empty() {
                break;
            }
            hash = part.iter().fold(hash, |h, &e| fold_column(h, e));
            self.taken = self.taken.saturating_add(part.len());
            wanted = wanted.saturating_sub(part.len());
        }
        Ok(hash)
    }
}

/// Each row's hash of a `List` or `LargeList`. A NULL row's slot is the caller's to overwrite.
pub(super) fn list_hashes<O: OffsetSizeTrait>(
    a: &dyn Array,
    out: &mut [u64],
) -> Result<(), KernelError> {
    let list = a.as_list::<O>();
    let (start, len) = span(list.value_offsets());
    let mut elements = Elements::new(list.values().as_ref(), start, len)?;
    for (dst, row) in out.iter_mut().zip(list.value_offsets().windows(2)) {
        *dst = elements.list_hash(span(row).1)?;
    }
    Ok(())
}

/// Each row's hash of a `FixedSizeList`: the hash of the list of the same elements.
pub(super) fn fixed_list_hashes(a: &dyn Array, out: &mut [u64]) -> Result<(), KernelError> {
    let list = a.as_fixed_size_list();
    let size = usize::try_from(list.value_length()).unwrap_or(0);
    let len = size.saturating_mul(list.len());
    let mut elements = Elements::new(list.values().as_ref(), 0, len)?;
    for dst in out {
        *dst = elements.list_hash(size)?;
    }
    Ok(())
}

/// Each row's hash of a struct: its fields' hashes in order. Field names do not count.
pub(super) fn struct_hashes(a: &StructArray, out: &mut [u64]) -> Result<(), KernelError> {
    if is_variant_struct(a.data_type()) || is_spatial_struct(a.data_type()) {
        return Err(super::super::unsupported(a.data_type()));
    }
    out.fill(STRUCT_INIT);
    let mut field = vec![0; a.len()];
    for column in a.columns() {
        column_hashes(column.as_ref(), &mut field)?;
        for (h, &f) in out.iter_mut().zip(&field) {
            *h = fold_column(*h, f);
        }
    }
    Ok(())
}

/// Each row's hash of a map: its entries' hashes in ascending order, so the order the entries are stored in does
/// not count.
pub(super) fn map_hashes(a: &dyn Array, out: &mut [u64]) -> Result<(), KernelError> {
    let map = a.as_map();
    let (mut keys, mut entries) = (Vec::new(), Vec::new());
    // Refuses a type without a routing hash even when there are no rows.
    child_hashes(map.keys().as_ref(), 0, 0, &mut keys)?;
    child_hashes(map.values().as_ref(), 0, 0, &mut entries)?;
    let mut offsets = map.value_offsets();
    let mut out = out.iter_mut();
    while offsets.len() > 1 {
        // As many whole rows as fit in a chunk, and at least one: sorting needs all of a row's entries.
        let (start, _) = span(offsets);
        let rows = offsets
            .partition_point(|o| o.as_usize().saturating_sub(start) <= CHUNK)
            .saturating_sub(1)
            .max(1);
        let group = offsets.get(..=rows).unwrap_or(offsets);
        let (_, len) = span(group);
        child_hashes(map.keys().as_ref(), start, len, &mut keys)?;
        child_hashes(map.values().as_ref(), start, len, &mut entries)?;
        for (v, &k) in entries.iter_mut().zip(&keys) {
            *v = fold_column(fold_column(ENTRY_INIT, k), *v);
        }
        let mut rest = entries.as_mut_slice();
        for (row, dst) in group.windows(2).zip(&mut out) {
            let (entries, after) = rest.split_at_mut_checked(span(row).1).unwrap_or_default();
            rest = after;
            entries.sort_unstable();
            *dst = entries
                .iter()
                .fold(fold_column(MAP_INIT, len_hash(entries.len())), |h, &e| {
                    fold_column(h, e)
                });
        }
        offsets = offsets.get(rows..).unwrap_or_default();
    }
    Ok(())
}
