// SPDX-License-Identifier: Apache-2.0
//! Which partitions a build that ran short of memory keeps in memory.
//!
//! Tables kept through the probe cannot spill once a driver reads them, so
//! they may not fill the budget: the probe's spill writers and the grace
//! phase, which loads one spilled partition per driver, need room too. The
//! rest of the build is kept, so its probe rows are neither written nor read
//! back.

use super::grace::{SPILL_MIN, SPILL_SCRATCH};

/// Kept tables take at most this part of the query's effective limit.
const KEEP_SHARE: usize = 2;
/// At least this part of the limit stays free next to the kept tables.
const FREE_SHARE: usize = 4;
/// The least that stays free: a few partitions' spill writes. A limit too
/// small for it keeps nothing.
const MIN_FREE: usize = 4 * SPILL_MIN;

/// What a build holds when it decides, in bytes and rows.
#[derive(Clone, Copy, Debug)]
pub(super) struct Held {
    /// Reserved by the chunks of the partitions still in memory.
    pub(super) chunks: usize,
    /// What indexing them reserves on top, not reserved yet.
    pub(super) index: usize,
    /// Rows of the partitions still in memory.
    pub(super) rows: usize,
    /// Rows of the largest spilled partition.
    pub(super) spilled_rows: usize,
}

/// The chunk bytes of partitions still to spill so that the rest can stay in
/// memory through the probe; 0 when all of them can. Only chunks are counted,
/// as the caller chooses partitions by them: each takes its index along. `limit` is the query's
/// effective memory limit and `available` what is free under it now (`None`:
/// no limit).
pub(super) fn excess(held: Held, limit: Option<usize>, available: Option<usize>) -> usize {
    let (Some(limit), Some(available)) = (limit, available) else {
        return 0;
    };
    let own = held.chunks.saturating_add(held.index);
    if own == 0 {
        return 0;
    }
    // The largest spilled partition must load without being repartitioned:
    // its table takes about what the kept rows take, row for row.
    let per_row = own.div_ceil(held.rows.max(1));
    let largest = per_row
        .saturating_mul(held.spilled_rows)
        .saturating_add(SPILL_SCRATCH);
    let free = largest.max(limit / FREE_SHARE).max(MIN_FREE);
    let over_share = own.saturating_sub(limit / KEEP_SHARE);
    let over_free = free
        .saturating_add(held.index)
        .saturating_sub(available)
        .min(own);
    let over = over_share.max(over_free) as u128;
    let chunks = (over * held.chunks as u128).div_ceil(own as u128);
    usize::try_from(chunks).unwrap_or(held.chunks)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    fn held(chunks: usize, index: usize) -> Held {
        Held {
            chunks,
            index,
            rows: 1000,
            spilled_rows: 100,
        }
    }

    #[test]
    fn a_build_within_its_share_and_with_room_left_keeps_all() {
        let h = held(30 * MIB, 10 * MIB);
        assert_eq!(excess(h, Some(100 * MIB), Some(60 * MIB)), 0);
        assert_eq!(excess(h, None, None), 0);
    }

    #[test]
    fn kept_tables_take_at_most_half_the_limit() {
        let h = held(60 * MIB, 10 * MIB);
        assert_eq!(
            excess(h, Some(100 * MIB), Some(40 * MIB)),
            120 * MIB / 7 + 1
        );
    }

    #[test]
    fn memory_others_hold_counts_against_the_free_part() {
        let h = held(20 * MIB, 5 * MIB);
        // A quarter (25 MiB) and the index have to fit in what is free.
        // 6 of the 25 MiB go: as chunks, 6 * 20 / 25.
        let over = excess(h, Some(100 * MIB), Some(24 * MIB));
        assert_eq!(over, (6 * MIB * 20).div_ceil(25));
        assert_eq!(excess(h, Some(100 * MIB), Some(0)), 20 * MIB);
    }

    /// The index is no chunk byte: with it in the result, a build whose
    /// index is as large as its chunks spilled every partition.
    #[test]
    fn a_large_index_does_not_spill_every_chunk() {
        let h = held(9 * MIB, 8 * MIB);
        let over = excess(h, Some(16 * MIB), Some(6 * MIB));
        assert!((4 * MIB..6 * MIB).contains(&over), "{over}");
    }

    #[test]
    fn room_stays_for_the_largest_spilled_partition() {
        let h = Held {
            spilled_rows: 2000,
            ..held(20 * MIB, 0)
        };
        // Twice the kept rows: 40 MiB and the scratch stay free.
        let over = excess(h, Some(100 * MIB), Some(35 * MIB));
        assert!((5 * MIB..6 * MIB).contains(&over), "{over}");
    }

    #[test]
    fn a_tiny_limit_keeps_nothing_and_an_empty_build_ends_the_loop() {
        assert_eq!(
            excess(held(MIB, 0), Some(MIB + MIB / 2), Some(MIB / 2)),
            MIB
        );
        assert_eq!(excess(held(0, 0), Some(MIB), Some(0)), 0);
    }
}
