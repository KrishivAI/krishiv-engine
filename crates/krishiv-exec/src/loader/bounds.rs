// SPDX-License-Identifier: Apache-2.0
//! What a rank holds in memory at most, computed from the plan before a run.
//!
//! ```text
//! (C / N) × 2 × largest window            two windows of every lane it serves
//! + decode threads × largest unit         units being decoded, before the filter
//! + (prefetched batches + 1) × batch     one more: the tensor copy of the batch
//!                                       being handed out
//! + G / N × 16 bytes                     the places of the one batch being
//!                                       gathered: a window and a row each
//! ```
//!
//! A window is its rows' bytes and, when shuffled, 4 bytes a row for their
//! order.
//!
//! The largest window any epoch can build is the larger of its `window_units`
//! largest units together and `G/C` rows with one more unit, plus `G/C` rows
//! for a short last window that joined it.
//!
//! What `n` rows take is not `n` times the widest row: a unit of few rows holds
//! more than its rows, once. So a unit is taken as a part of its own and its
//! rows, and the smallest sum over some sizes of that part is the bound
//! ([`Sizes::spread`]).

use krishiv_common::error::{KrishivMlLoaderMemory, KrishivMlLoaderRanksNotDividingLanes};

use super::defaults::{FIRST_BATCH_BYTES, WindowCap};
use super::gather::PLACE_BYTES;
use super::{EpochEnd, OrderSettings, UnitSize};
use crate::error::Result;

/// The rank side of a loader: everything the bound needs that is not in the
/// plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RankShape {
    /// Number of ranks (`N`); divides the lanes.
    pub ranks: u32,
    /// Units decoded at the same time.
    pub decode_threads: u32,
    /// Finished batches kept ready.
    pub prefetch_batches: u32,
}

/// The parts of a rank's memory bound, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBound {
    /// Two windows of every lane the rank serves.
    pub windows: u64,
    /// Units being decoded.
    pub decode: u64,
    /// Batches kept ready.
    pub prefetch: u64,
    /// Where the rows of the batch being gathered are.
    pub places: u64,
    /// Decoded bytes read before the first batch: one window per lane.
    pub first_batch: u64,
}

impl MemoryBound {
    /// The bound of one rank.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.RANKS_NOT_DIVIDING_LANES`; `.INVALID_ARGUMENT` for
    /// settings no order exists for.
    pub fn new(units: &[UnitSize], settings: &OrderSettings, rank: &RankShape) -> Result<Self> {
        settings.check()?;
        let lanes = lanes_per_rank(settings.lanes, rank.ranks)?;
        Ok(Sizes::new(units, settings).bound(settings.window_units, lanes, rank))
    }

    /// The whole bound.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.windows
            .saturating_add(self.decode)
            .saturating_add(self.prefetch)
            .saturating_add(self.places)
    }

    /// The most decode threads, up to `rank.decode_threads`, with which the
    /// rank stays within `limit` bytes, and the bound with them. The window
    /// is never made smaller: that would change the order.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.MEMORY` when one thread is too many, naming the
    /// largest `window_units` that fits; and as [`Self::new`].
    pub fn fit(
        units: &[UnitSize],
        settings: &OrderSettings,
        rank: &RankShape,
        limit: u64,
    ) -> Result<(u32, Self)> {
        settings.check()?;
        let lanes = lanes_per_rank(settings.lanes, rank.ranks)?;
        let sizes = Sizes::new(units, settings);
        let one = RankShape {
            decode_threads: 1,
            ..*rank
        };
        let least = sizes.bound(settings.window_units, lanes, &one);
        if least.total() > limit {
            let fits = largest(settings.window_units, |w| {
                sizes.bound(w, lanes, &one).total() <= limit
            });
            return Err(KrishivMlLoaderMemory {
                needed: least.total().to_string(),
                limit: limit.to_string(),
                window_units: settings.window_units.to_string(),
                hint: match fits {
                    Some(w) => format!("make a plan with window_units={w} or less"),
                    None => "no window_units fits; use more ranks, a smaller batch size or \
                             smaller row groups"
                        .to_owned(),
                },
            }
            .into());
        }
        let spare = limit - (least.total() - least.decode);
        let threads = spare
            .checked_div(sizes.largest_decoded)
            .map_or(rank.decode_threads, |t| {
                u32::try_from(t)
                    .unwrap_or(u32::MAX)
                    .min(rank.decode_threads)
            })
            .max(1);
        let rank = RankShape {
            decode_threads: threads,
            ..*rank
        };
        Ok((threads, sizes.bound(settings.window_units, lanes, &rank)))
    }

    /// The largest window the defaults may choose: two windows per lane
    /// within a quarter of `limit`, one window per lane within
    /// [`FIRST_BATCH_BYTES`]. At least 1.
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn window_cap(
        units: &[UnitSize],
        settings: &OrderSettings,
        rank: &RankShape,
        limit: u64,
    ) -> Result<(u32, WindowCap)> {
        settings.check()?;
        let lanes = lanes_per_rank(settings.lanes, rank.ranks)?;
        let sizes = Sizes::new(units, settings);
        let most = u32::try_from(units.len()).unwrap_or(u32::MAX);
        let within = |ok: &dyn Fn(MemoryBound) -> bool| {
            largest(most, |w| ok(sizes.bound(w, lanes, rank))).unwrap_or(1)
        };
        let memory = within(&|b| b.windows <= limit / 4);
        let first = within(&|b| b.first_batch <= FIRST_BATCH_BYTES);
        Ok(if memory <= first {
            (memory, WindowCap::Memory)
        } else {
            (first, WindowCap::FirstBatch)
        })
    }
}

/// Lanes each rank serves.
fn lanes_per_rank(lanes: u32, ranks: u32) -> Result<u64> {
    if ranks == 0 || !lanes.is_multiple_of(ranks) {
        let working: Vec<String> = (1..=lanes)
            .filter(|n| lanes.is_multiple_of(*n))
            .map(|n| n.to_string())
            .collect();
        return Err(KrishivMlLoaderRanksNotDividingLanes {
            ranks: ranks.to_string(),
            lanes: lanes.to_string(),
            working: working.join(", "),
        }
        .into());
    }
    Ok(u64::from(lanes / ranks))
}

/// The largest `w` in `1..=most` that `ok` accepts; `ok` accepts every value
/// below one it accepts.
fn largest(most: u32, ok: impl Fn(u32) -> bool) -> Option<u32> {
    let (mut low, mut high) = (0, most);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if ok(mid) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    (low > 0).then_some(low)
}

/// Running sums over the units, so one bound costs O(1).
struct Sizes {
    /// `kept[w]`: bytes of the `w` largest units after the filter.
    kept: Vec<u64>,
    /// `decoded[w]`: the same before the filter.
    decoded: Vec<u64>,
    largest_decoded: u64,
    /// `rows[w]`: rows of the `w` longest units.
    rows: Vec<u64>,
    /// The units, fewest rows first, it takes to give `G/C` rows.
    fill_units: usize,
    /// `G/C`.
    lane_rows: u64,
    shuffle: bool,
    /// The most bytes of the units that give `G/C` rows.
    share_bytes: u64,
    global_batch: u64,
    /// A part each unit has once, and the widest row of any unit without it.
    widths: Vec<(u64, u64)>,
    /// No batch has a row twice.
    no_repeats: bool,
}

/// The parts of a unit that do not grow with its rows, as tried by
/// [`Sizes::spread`]. Each gives a bound; 0 is a unit of rows alone.
const UNIT_PARTS: [u64; 8] = [
    0,
    1 << 10,
    4 << 10,
    16 << 10,
    64 << 10,
    256 << 10,
    1 << 20,
    4 << 20,
];

impl Sizes {
    fn new(units: &[UnitSize], settings: &OrderSettings) -> Self {
        let sums = |bytes: &dyn Fn(&UnitSize) -> u64| {
            let mut all: Vec<u64> = units.iter().filter(|u| u.rows > 0).map(bytes).collect();
            all.sort_unstable_by(|a, b| b.cmp(a));
            let mut sum = 0_u64;
            let mut out = vec![0];
            for b in all {
                sum = sum.saturating_add(b);
                out.push(sum);
            }
            out
        };
        let decoded = sums(&|u| u.decoded_bytes);
        let widths = UNIT_PARTS
            .iter()
            .map(|&part| {
                let row = units
                    .iter()
                    .filter(|u| u.rows > 0)
                    .map(|u| u.bytes.saturating_sub(part).div_ceil(u.rows))
                    .max();
                (part, row.unwrap_or(0))
            })
            .collect();
        let rows = sums(&|u| u.rows);
        let n = rows.len() - 1;
        let total = top(&rows, n);
        let fill_units = (1..=n)
            .find(|k| total - rows[n - k] >= settings.lane_rows())
            .unwrap_or(n);
        // Dealing gives the lane with the fewest rows the next unit, so no lane has fewer than
        // another by more than a unit. A lane that fills a batch repeats no row in it.
        let all_fill = settings
            .global_batch
            .saturating_add(u64::from(settings.lanes - 1).saturating_mul(top(&rows, 1)));
        let no_repeats = settings.epoch_end == EpochEnd::Drop || total >= all_fill;
        let mut sizes = Self {
            kept: sums(&|u| u.bytes),
            largest_decoded: top(&decoded, 1),
            decoded,
            rows,
            fill_units,
            lane_rows: settings.lane_rows(),
            shuffle: settings.shuffle,
            share_bytes: 0,
            global_batch: settings.global_batch,
            widths,
            no_repeats,
        };
        sizes.share_bytes = sizes.spread(fill_units, settings.lane_rows());
        sizes
    }

    /// The most bytes `rows` rows take that are in at most `units` units.
    fn spread(&self, units: usize, rows: u64) -> u64 {
        self.widths
            .iter()
            .map(|(part, row)| {
                part.saturating_mul(units as u64)
                    .saturating_add(row.saturating_mul(rows))
            })
            .min()
            .unwrap_or(0)
    }

    fn bound(&self, window_units: u32, lanes: u64, rank: &RankShape) -> MemoryBound {
        let largest_window = |sums: &[u64], share: u64| {
            top(sums, window_units as usize)
                .max(share.saturating_add(top(sums, 1)))
                .saturating_add(share)
        };
        let window = |sums: &[u64]| largest_window(sums, self.share_bytes);
        // The permutation of a shuffled window: a u32 a row.
        let order = if self.shuffle {
            largest_window(&self.rows, self.lane_rows).saturating_mul(4)
        } else {
            0
        };
        let batch_rows = self.global_batch / u64::from(rank.ranks.max(1));
        // A window also stays open until it has `G/C` rows: after a filter that can take many
        // more units than `window_units`, and a short rest of the lane joins it.
        let units = (window_units as usize)
            .max(self.fill_units)
            .saturating_add(self.fill_units.saturating_sub(1));
        // A batch has `G/C` rows of each lane, at the mean row of their window. Where a batch
        // repeats rows, they can all be of one small unit.
        let batch = if self.no_repeats {
            self.spread(units, self.lane_rows)
        } else {
            self.spread(usize::MAX, self.lane_rows)
        }
        .saturating_mul(lanes);
        MemoryBound {
            windows: window(&self.kept)
                .saturating_add(order)
                .saturating_mul(2)
                .saturating_mul(lanes),
            decode: self
                .largest_decoded
                .saturating_mul(u64::from(rank.decode_threads)),
            prefetch: batch.saturating_mul(u64::from(rank.prefetch_batches).saturating_add(1)),
            places: batch_rows.saturating_mul(PLACE_BYTES),
            first_batch: window(&self.decoded)
                .max(top(&self.decoded, units))
                .saturating_mul(lanes),
        }
    }
}

/// The sum of the `n` largest, from the running sums.
fn top(sums: &[u64], n: usize) -> u64 {
    sums.get(n).or(sums.last()).copied().unwrap_or(0)
}
