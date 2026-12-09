// SPDX-License-Identifier: Apache-2.0
//! How a hash aggregate's table is cut for disk: groups per spilled batch,
//! per output frame, and chunks that stay within one radix partition.

use krishiv_memory::SpillWriter;

use super::{CHUNK, HEADROOM, RowTable, Table};

/// Groups per spilled batch, so that encoding one fits [`HEADROOM`]: a
/// table's bytes per group bound its state's.
pub(super) fn spill_chunk(memory: usize, groups: usize) -> usize {
    let per_group = memory / groups.max(1);
    (SPILL_FRAME / per_group.max(1)).clamp(16, CHUNK)
}

/// Bytes of a spilled batch whose write scratch fits [`HEADROOM`]: a write
/// of `f` bytes reserves [`SpillWriter::scratch_bound`]`(f)`, its value at
/// 0 plus at most `4f + f/64 + 2`.
pub(super) const SPILL_FRAME: usize = (HEADROOM - SpillWriter::scratch_bound(0) - 2) * 64 / 257;
const _: () = assert!(SpillWriter::scratch_bound(SPILL_FRAME) <= HEADROOM);

/// Group ids of `table` in chunks of at most `size`; a row table's chunks
/// stay within one radix partition, whose states are one partition's
/// arrays (no concatenation).
pub(super) fn chunks<'a>(
    ids: &'a [u32],
    size: usize,
    table: &'a Table,
) -> Box<dyn Iterator<Item = &'a [u32]> + 'a> {
    match table {
        Table::Rows(t) => Box::new(row_chunks(ids, size, t)),
        Table::Keys(_) => Box::new(ids.chunks(size.max(1))),
    }
}

/// Row references of `table` in chunks of at most `size`, each within one
/// radix partition.
pub(super) fn row_chunks<'a>(
    ids: &'a [u32],
    size: usize,
    table: &'a RowTable,
) -> impl Iterator<Item = &'a [u32]> {
    ids.chunk_by(move |a, b| table.same_part(*a, *b))
        .flat_map(move |run| run.chunks(size.max(1)))
}

/// Bytes an output frame aims at: reading the output back reserves its
/// largest frame (encoded and decoded), so frames stay well under small
/// memory limits.
const OUT_FRAME: usize = 256 << 10;

/// Groups per output batch written to disk: the batch size, or fewer when
/// a table's bytes per group say a batch would pass [`OUT_FRAME`].
pub(super) fn out_chunk(memory: usize, groups: usize, batch_size: usize) -> usize {
    let per_group = memory / groups.max(1);
    (OUT_FRAME / per_group.max(1)).clamp(16, batch_size.max(16))
}
