// SPDX-License-Identifier: Apache-2.0
//! Defaults of the order settings: how many lanes, how many units a window
//! holds, and how even the resulting batches are expected to be.

use krishiv_common::error::{
    KrishivMlLoaderBatchNotDivisible, KrishivMlLoaderInvalidArgument, KrishivMlLoaderTooFewUnits,
};

use super::order::dropped_rows;
use super::{EpochEnd, OrderSettings};
use crate::error::Result;

/// Share of the rows an epoch may lose on average before the default number
/// of lanes goes down, or a warning is given.
pub const MAX_ROW_LOSS: f64 = 0.01;

/// The spread the default window aims at.
pub const DEFAULT_SPREAD: f64 = 1.5;

/// Decoded bytes a rank may read before its first batch by default.
pub const FIRST_BATCH_BYTES: u64 = 8 << 30;

/// Epochs the row loss is averaged over.
const LOSS_EPOCHS: u32 = 8;

/// The default number of lanes for a plan.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LaneChoice {
    /// The lanes.
    pub lanes: u32,
    /// Share of the rows an epoch loses, on average over epochs 0 to 7.
    pub row_loss: f64,
}

impl LaneChoice {
    /// Whether the loss is above [`MAX_ROW_LOSS`], so the user is warned.
    #[must_use]
    pub fn loses_too_much(&self) -> bool {
        self.row_loss > MAX_ROW_LOSS
    }
}

/// The default number of lanes: the largest of lcm(N, 8), lcm(N, 4),
/// lcm(N, 2) and N that divides the batch size, has a unit for every lane and
/// loses at most [`MAX_ROW_LOSS`] of the rows; without one, the smallest that
/// meets the first two.
///
/// # Errors
/// `KRISHIV_ML_LOADER.BATCH_NOT_DIVISIBLE` when the batch does not divide
/// over the ranks; `.TOO_FEW_UNITS` with fewer units than ranks.
pub fn default_lanes(
    unit_rows: &[u64],
    global_batch: u64,
    ranks: u32,
    seed: u64,
    shuffle: bool,
) -> Result<LaneChoice> {
    let ranks = ranks.max(1);
    let n = u64::from(ranks);
    if global_batch == 0 || !global_batch.is_multiple_of(n) {
        let below = global_batch / n * n;
        let above = below.saturating_add(n);
        return Err(KrishivMlLoaderBatchNotDivisible {
            batch_size: global_batch.to_string(),
            ranks: ranks.to_string(),
            nearest: if below == 0 {
                above.to_string()
            } else {
                format!("{below} or {above}")
            },
        }
        .into());
    }
    let units = unit_rows.iter().filter(|r| **r > 0).count() as u64;
    if units < n {
        return Err(KrishivMlLoaderTooFewUnits {
            units: units.to_string(),
            lanes: ranks.to_string(),
            largest: units.to_string(),
        }
        .into());
    }
    let mut choice = None;
    for k in [8, 4, 2, 1] {
        let Some(lanes) = lcm(ranks, k) else { continue };
        let c = u64::from(lanes);
        if c > units || !global_batch.is_multiple_of(c) {
            continue;
        }
        let settings = OrderSettings {
            global_batch,
            lanes,
            window_units: 1,
            seed,
            shuffle,
            epoch_end: EpochEnd::Drop,
        };
        let this = LaneChoice {
            lanes,
            row_loss: row_loss(unit_rows, &settings)?,
        };
        choice = Some(this);
        if !this.loses_too_much() {
            break;
        }
    }
    // `k = 1` always passes both tests, so there is a choice.
    Ok(choice.unwrap_or(LaneChoice {
        lanes: ranks,
        row_loss: 1.0,
    }))
}

/// Share of the rows an epoch loses under `EpochEnd::Drop`, on average over
/// epochs 0 to 7.
///
/// # Errors
/// As [`super::EpochOrder::new`].
#[expect(
    clippy::cast_precision_loss,
    reason = "a share of rows, shown to two digits"
)]
pub fn row_loss(unit_rows: &[u64], settings: &OrderSettings) -> Result<f64> {
    settings.check()?;
    let settings = OrderSettings {
        epoch_end: EpochEnd::Drop,
        ..*settings
    };
    let total = unit_rows
        .iter()
        .try_fold(0_u64, |sum, rows| sum.checked_add(*rows))
        .ok_or_else(|| KrishivMlLoaderInvalidArgument {
            argument: "dataframe".to_owned(),
            reason: "the row count of its units does not fit 64 bits".to_owned(),
        })?;
    if total == 0 {
        return Ok(0.0);
    }
    // Without shuffle every epoch is the same.
    let epochs = if settings.shuffle { LOSS_EPOCHS } else { 1 };
    let mut dropped = 0.0;
    for epoch in 0..epochs {
        dropped += dropped_rows(unit_rows, &settings, u64::from(epoch))? as f64;
    }
    Ok(dropped / total as f64 / f64::from(epochs))
}

/// Least common multiple; `None` past `u32`.
fn lcm(a: u32, b: u32) -> Option<u32> {
    let gcd = |mut a: u32, mut b: u32| {
        while b != 0 {
            (a, b) = (b, a % b);
        }
        a
    };
    (a / gcd(a, b)).checked_mul(b)
}

/// How uneven batches are, against batches drawn from the whole table: the
/// expected factor on the standard deviation of a batch's share of any one
/// unit's rows. 1 is a full shuffle.
///
/// A batch draws from `K` units of `U`, `K` being the units in one window of
/// every lane, so its variance grows by `1 + G/K · (1 − K/U)`; the value is
/// the root of the mean over the windows of an epoch, the short last one
/// included. Units are taken as equally large.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "an estimate, shown to two digits"
)]
pub fn expected_spread(units: u64, global_batch: u64, lanes: u32, window_units: u32) -> f64 {
    let lanes = u64::from(lanes.max(1));
    let lane_units = (units / lanes).max(1);
    let window = u64::from(window_units.max(1)).min(lane_units);
    let variance = |w: u64| {
        let drawn = (lanes * w) as f64;
        let rest = (1.0 - drawn / units.max(1) as f64).max(0.0);
        w as f64 * (1.0 + global_batch as f64 / drawn * rest)
    };
    let last = lane_units % window;
    let mut sum = (lane_units / window) as f64 * variance(window);
    if last > 0 {
        sum += variance(last);
    }
    (sum / lane_units as f64).sqrt()
}

/// What held the default window below the one [`DEFAULT_SPREAD`] asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowCap {
    /// Two windows per lane take a quarter of the rank's memory limit.
    Memory,
    /// One window per lane reaches [`FIRST_BATCH_BYTES`] before the first
    /// batch.
    FirstBatch,
}

/// The default window of a plan.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowChoice {
    /// Units per window.
    pub window_units: u32,
    /// The [`expected_spread`] with them.
    pub spread: f64,
    /// The window that would reach [`DEFAULT_SPREAD`], and what capped it.
    pub capped: Option<(u32, WindowCap)>,
}

/// The smallest window with a spread of at most [`DEFAULT_SPREAD`], or a
/// lane's every unit when none has; never more than `cap` allows, and at
/// least 1.
#[must_use]
pub fn default_window_units(
    units: u64,
    global_batch: u64,
    lanes: u32,
    cap: Option<(u32, WindowCap)>,
) -> WindowChoice {
    let lane_units = u32::try_from(units / u64::from(lanes.max(1)))
        .unwrap_or(u32::MAX)
        .max(1);
    let wanted = (1..=lane_units)
        .find(|w| expected_spread(units, global_batch, lanes, *w) <= DEFAULT_SPREAD)
        .unwrap_or(lane_units);
    let capped = cap.filter(|(most, _)| *most < wanted);
    let window_units = capped.map_or(wanted, |(most, _)| most.max(1));
    WindowChoice {
        window_units,
        spread: expected_spread(units, global_batch, lanes, window_units),
        capped: capped.map(|(_, why)| (wanted, why)),
    }
}
