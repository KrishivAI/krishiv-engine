// SPDX-License-Identifier: Apache-2.0
//! [`EpochOrder`]: order version 1, for one epoch.
//!
//! 1. The units with rows, in plan order, are permuted by the generator of
//!    (seed, epoch). Units without rows are never read.
//! 2. They are dealt in that order, each to the lane with the fewest rows so
//!    far; the lowest lane wins a tie.
//! 3. In each lane, consecutive units join to windows. A window ends at the
//!    first unit border where it has at least `window_units` units **and** at
//!    least `G/C` rows. A last window with fewer than `G/C` rows joins the
//!    one before it. So the rows a lane gives to one step lie in at most two
//!    windows.
//! 4. The rows of a window are permuted by the generator of (seed, epoch,
//!    lane, window).
//! 5. Step `s` is the rows `s·G/C .. (s+1)·G/C` of every lane, lane 0 first.
//!
//! Without shuffle, steps 1 and 4 keep the order they are given.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;

use krishiv_common::error::{KrishivMlLoaderInvalidArgument, KrishivMlLoaderTooFewUnits};

use super::rng::{Domain, Rng};
use super::{EpochEnd, OrderSettings};
use crate::error::{Result, internal};

/// A run of units of one lane whose rows are shuffled together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Window {
    /// The units, as positions in the plan's unit list, in lane order.
    pub units: Vec<u32>,
    /// Position in the lane of the window's first row.
    pub first_row: u64,
    /// Rows of all its units.
    pub rows: u32,
}

/// Rows of one window that a step takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowSlice {
    /// The window, as a position in its lane.
    pub window: usize,
    /// Places in the window's row order ([`EpochOrder::row_order`]).
    pub places: Range<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Lane {
    windows: Vec<Window>,
    rows: u64,
}

/// The order of one epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochOrder {
    settings: OrderSettings,
    epoch: u64,
    lanes: Vec<Lane>,
    rows: u64,
    steps: u64,
}

impl EpochOrder {
    /// The order of `epoch` over units with `unit_rows` rows each, in plan
    /// order (path, then row group).
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_ARGUMENT` for settings no order exists for
    /// and for a window of 2^32 rows or more; `.TOO_FEW_UNITS` when fewer
    /// units have rows than there are lanes.
    pub fn new(unit_rows: &[u64], settings: &OrderSettings, epoch: u64) -> Result<Self> {
        settings.check()?;
        let dealt = deal(unit_rows, settings, epoch)?;
        let share = settings.lane_rows();
        let lanes = dealt
            .into_iter()
            .map(|units| windows(&units, unit_rows, settings.window_units, share))
            .collect::<Result<Vec<_>>>()?;
        let rows = lanes.iter().map(|l| l.rows).sum();
        let steps = steps_of(lanes.iter().map(|l| l.rows), settings);
        Ok(Self {
            settings: *settings,
            epoch,
            lanes,
            rows,
            steps,
        })
    }

    /// The epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Steps of the epoch, the same on every rank.
    #[must_use]
    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// Whether each window has a row order of its own, 4 bytes a row.
    pub(super) fn shuffled(&self) -> bool {
        self.settings.shuffle
    }

    /// Rows of the table no step holds (`EpochEnd::Drop`).
    #[must_use]
    pub fn dropped_rows(&self) -> u64 {
        self.rows
            .saturating_sub(self.steps * self.settings.global_batch)
    }

    /// Rows the epoch gives a second time (`EpochEnd::Pad`).
    #[must_use]
    pub fn repeated_rows(&self) -> u64 {
        (self.steps * self.settings.global_batch).saturating_sub(self.rows)
    }

    /// The windows of `lane`, in the order they are read; empty for a lane
    /// the order does not have.
    #[must_use]
    pub fn windows(&self, lane: u32) -> &[Window] {
        self.lanes
            .get(lane as usize)
            .map_or(&[], |l| l.windows.as_slice())
    }

    /// The rows `lane` gives to `step`, in batch order. Empty from
    /// [`Self::steps`] on.
    ///
    /// The slices lie in at most two windows, except in the padded end of an
    /// epoch, where a lane starts again at its first window.
    #[must_use]
    pub fn lane_step(&self, lane: u32, step: u64) -> Vec<RowSlice> {
        let mut out = Vec::new();
        let Some(l) = self.lanes.get(lane as usize) else {
            return out;
        };
        if step >= self.steps || l.rows == 0 {
            return out;
        }
        let mut left = self.settings.lane_rows();
        // Only a padded epoch has positions past the lane's end.
        let mut at = (step * left) % l.rows;
        while left > 0 {
            let window = l.windows.partition_point(|w| w.first_row <= at) - 1;
            let w = &l.windows[window];
            // Below `w.rows`, so both fit in a u32.
            let from = u32::try_from(at - w.first_row).unwrap_or(u32::MAX);
            let take = u32::try_from(left).unwrap_or(u32::MAX).min(w.rows - from);
            out.push(RowSlice {
                window,
                places: from..from + take,
            });
            left -= u64::from(take);
            at = (at + u64::from(take)) % l.rows;
        }
        out
    }

    /// The row order of a window: place `i` of the window holds row
    /// `row_order[i]` of its units' rows, laid end to end in the order of
    /// [`Window::units`]. `None` for the identity (no shuffle).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a window the order does not have.
    pub fn row_order(&self, lane: u32, window: usize) -> Result<Option<Vec<u32>>> {
        let w = self
            .windows(lane)
            .get(window)
            .ok_or_else(|| internal(format!("ML loader: no window {window} in lane {lane}")))?;
        Ok(self.settings.shuffle.then(|| {
            let key = [
                self.settings.seed,
                self.epoch,
                u64::from(lane),
                window as u64,
            ];
            Rng::keyed(Domain::Rows, &key).permutation(w.rows)
        }))
    }
}

/// Steps of an epoch whose lanes have `lane_rows` rows.
fn steps_of(lane_rows: impl Iterator<Item = u64>, settings: &OrderSettings) -> u64 {
    let share = settings.lane_rows().max(1);
    match settings.epoch_end {
        EpochEnd::Drop => lane_rows.min().unwrap_or(0) / share,
        EpochEnd::Pad => lane_rows.max().unwrap_or(0).div_ceil(share),
    }
}

/// Rows the epoch does not give, without building its windows: what the
/// default number of lanes is chosen by.
pub(super) fn dropped_rows(unit_rows: &[u64], settings: &OrderSettings, epoch: u64) -> Result<u64> {
    let lanes = deal(unit_rows, settings, epoch)?;
    let rows_of = |units: &Vec<u32>| units.iter().map(|u| unit_rows[*u as usize]).sum::<u64>();
    let steps = steps_of(lanes.iter().map(rows_of), settings);
    let total: u64 = unit_rows.iter().sum();
    Ok(total.saturating_sub(steps * settings.global_batch))
}

/// The units of each lane (steps 1 and 2 of the rule).
fn deal(unit_rows: &[u64], settings: &OrderSettings, epoch: u64) -> Result<Vec<Vec<u32>>> {
    let mut units = Vec::with_capacity(unit_rows.len());
    for (i, rows) in unit_rows.iter().enumerate() {
        if *rows > 0 {
            units.push(u32::try_from(i).map_err(|_| too_many("units"))?);
        }
    }
    let lanes = settings.lanes as usize;
    if units.len() < lanes {
        return Err(KrishivMlLoaderTooFewUnits {
            units: units.len().to_string(),
            lanes: lanes.to_string(),
            largest: largest_lanes(settings.global_batch, units.len()).to_string(),
        }
        .into());
    }
    if settings.shuffle {
        let n = u32::try_from(units.len()).map_err(|_| too_many("units"))?;
        let order = Rng::keyed(Domain::Units, &[settings.seed, epoch]).permutation(n);
        units = order.into_iter().map(|i| units[i as usize]).collect();
    }
    let mut out = vec![Vec::with_capacity(units.len() / lanes + 1); lanes];
    let mut heap: BinaryHeap<Reverse<(u64, usize)>> = (0..lanes).map(|l| Reverse((0, l))).collect();
    for unit in units {
        // The heap always holds every lane.
        if let Some(Reverse((rows, lane))) = heap.pop() {
            out[lane].push(unit);
            heap.push(Reverse((
                rows.saturating_add(unit_rows[unit as usize]),
                lane,
            )));
        }
    }
    Ok(out)
}

/// The largest number of lanes that divides `global_batch` and that `units`
/// units can fill; 0 without units.
fn largest_lanes(global_batch: u64, units: usize) -> u64 {
    (1..=units as u64)
        .rev()
        .find(|c| global_batch.is_multiple_of(*c))
        .unwrap_or(0)
}

/// The windows of one lane (step 3 of the rule).
fn windows(units: &[u32], unit_rows: &[u64], window_units: u32, share: u64) -> Result<Lane> {
    let mut out: Vec<(Vec<u32>, u64)> = Vec::new();
    let mut open: (Vec<u32>, u64) = (Vec::new(), 0);
    for unit in units {
        open.0.push(*unit);
        open.1 = open.1.saturating_add(unit_rows[*unit as usize]);
        if open.0.len() >= window_units as usize && open.1 >= share {
            out.push(std::mem::take(&mut open));
        }
    }
    if !open.0.is_empty() {
        match out.last_mut() {
            Some(last) if open.1 < share => {
                last.0.append(&mut open.0);
                last.1 = last.1.saturating_add(open.1);
            }
            _ => out.push(open),
        }
    }
    let mut lane = Lane::default();
    for (units, rows) in out {
        lane.windows.push(Window {
            units,
            first_row: lane.rows,
            rows: u32::try_from(rows).map_err(|_| too_many("rows in a window"))?,
        });
        lane.rows += rows;
    }
    Ok(lane)
}

fn too_many(what: &str) -> krishiv_common::error::KrishivError {
    KrishivMlLoaderInvalidArgument {
        argument: "window_units".to_owned(),
        reason: format!("the plan has 4294967296 or more {what}; set a smaller window_units"),
    }
    .into()
}
