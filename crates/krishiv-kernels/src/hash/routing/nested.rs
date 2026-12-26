// SPDX-License-Identifier: Apache-2.0
//! Version 2 of the routing hash `H_kg`: the hashes of array, struct and map values, built from the hashes of
//! their elements (0.4 gap 5). The definition is in the [module docs](super).

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait, StructArray};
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

/// The hashes of the `len` values of `child` from `start`.
fn child_hashes(child: &dyn Array, start: usize, len: usize) -> Result<Vec<u64>, KernelError> {
    let mut hashes = vec![0; len];
    column_hashes(child.slice(start, len).as_ref(), &mut hashes)?;
    Ok(hashes)
}

/// The element ranges of `offsets`' rows, counted from the first row's start.
fn ranges<O: OffsetSizeTrait>(offsets: &[O]) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
    let base = offsets.first().map_or(0, |o| o.as_usize());
    offsets.windows(2).map(move |w| match w {
        [from, to] => from.as_usize().saturating_sub(base)..to.as_usize().saturating_sub(base),
        _ => 0..0,
    })
}

/// The start and length of the elements `offsets` spans.
fn span<O: OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    let first = offsets.first().map_or(0, |o| o.as_usize());
    let last = offsets.last().map_or(0, |o| o.as_usize());
    (first, last.saturating_sub(first))
}

fn list_hash(elements: &[u64]) -> u64 {
    elements
        .iter()
        .fold(fold_column(LIST_INIT, len_hash(elements.len())), |h, &e| {
            fold_column(h, e)
        })
}

/// Each row's hash of a `List` or `LargeList`. A NULL row's slot is the caller's to overwrite.
pub(super) fn list_hashes<O: OffsetSizeTrait>(
    a: &dyn Array,
    out: &mut [u64],
) -> Result<(), KernelError> {
    let list = a.as_list::<O>();
    let (start, len) = span(list.value_offsets());
    let elements = child_hashes(list.values().as_ref(), start, len)?;
    for (dst, row) in out.iter_mut().zip(ranges(list.value_offsets())) {
        *dst = list_hash(elements.get(row).unwrap_or_default());
    }
    Ok(())
}

/// Each row's hash of a `FixedSizeList`: the hash of the list of the same elements.
pub(super) fn fixed_list_hashes(a: &dyn Array, out: &mut [u64]) -> Result<(), KernelError> {
    let list = a.as_fixed_size_list();
    let size = usize::try_from(list.value_length()).unwrap_or(0);
    let elements = child_hashes(list.values().as_ref(), 0, size.saturating_mul(list.len()))?;
    if size == 0 {
        out.fill(list_hash(&[]));
        return Ok(());
    }
    for (dst, row) in out.iter_mut().zip(elements.chunks_exact(size)) {
        *dst = list_hash(row);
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
    let (start, len) = span(map.value_offsets());
    let keys = child_hashes(map.keys().as_ref(), start, len)?;
    let mut entries = child_hashes(map.values().as_ref(), start, len)?;
    for (v, &k) in entries.iter_mut().zip(&keys) {
        *v = fold_column(fold_column(ENTRY_INIT, k), *v);
    }
    for (dst, row) in out.iter_mut().zip(ranges(map.value_offsets())) {
        // The rows' ranges do not overlap, so each is sorted in place.
        let row = entries.get_mut(row).unwrap_or_default();
        row.sort_unstable();
        *dst = row
            .iter()
            .fold(fold_column(MAP_INIT, len_hash(row.len())), |h, &e| {
                fold_column(h, e)
            });
    }
    Ok(())
}
