// SPDX-License-Identifier: Apache-2.0
//! What bounds the state of each side of a stream-stream join (S13 D4), as plan data.
//!
//! A side's bound is the range of its event times a row of the other side can match. The lower end alone decides
//! when a stored row is of no more use: every later row of the other side is past the watermark, so it reads only
//! above `watermark + lower`.

use serde::{Deserialize, Serialize};

use super::layout::NULL_TIME;

/// One side of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JoinSide {
    /// The left input (input 0).
    Left,
    /// The right input (input 1).
    Right,
}

impl JoinSide {
    /// The operator input this side is read from.
    #[must_use]
    pub const fn input(self) -> u32 {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }

    /// The opposite side.
    #[must_use]
    pub const fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

/// One end of a time range: an offset from the other side's event time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeEnd {
    /// The offset in microseconds.
    pub offset_us: i64,
    /// Whether the end itself is outside the range (`<`, `>`).
    pub strict: bool,
}

impl TimeEnd {
    /// An end the range includes (`<=`, `>=`, `BETWEEN`).
    #[must_use]
    pub const fn inclusive(offset_us: i64) -> Self {
        Self {
            offset_us,
            strict: false,
        }
    }

    /// An end the range excludes (`<`, `>`).
    #[must_use]
    pub const fn strict(offset_us: i64) -> Self {
        Self {
            offset_us,
            strict: true,
        }
    }
}

/// The rows of one side a probe from the other side reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SideBound {
    /// The join key at `ordinal` carries the watermark (a window end or a raw event time). Set on both sides, also
    /// when only one of them has a watermark.
    KeyWatermark {
        /// The position of the key among the join keys.
        ordinal: u32,
    },
    /// Both ends are bounded.
    Interval {
        /// The earliest event time that matches.
        lower: TimeEnd,
        /// The latest event time that matches.
        upper: TimeEnd,
    },
    /// Only the lower end is bounded: the side's state expires.
    LowerOnly {
        /// The earliest event time that matches.
        lower: TimeEnd,
    },
    /// Only the upper end is bounded: the side's state never expires.
    UpperOnly {
        /// The latest event time that matches.
        upper: TimeEnd,
    },
    /// No time condition: the side's state never expires.
    None,
}

/// The bounds of a join's two sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinStateBounds {
    /// The left side's.
    pub left: SideBound,
    /// The right side's.
    pub right: SideBound,
}

impl JoinStateBounds {
    /// The bound of `side`.
    #[must_use]
    pub const fn side(&self, side: JoinSide) -> SideBound {
        match side {
            JoinSide::Left => self.left,
            JoinSide::Right => self.right,
        }
    }
}

/// Spark compares event times in milliseconds: an inclusive lower end keeps the rows of its own millisecond.
const MILLISECOND_US: i128 = 1_000;

/// The time up to which (inclusive) `side`'s stored rows are expired at the eviction watermark `watermark_us`, or
/// `None` for a side with no expired row: its state never expires, or the time is before the first one there is.
///
/// A time past the last one stops before [`NULL_TIME`], so a row without a time never expires by its time.
#[must_use]
pub fn state_watermark(bounds: &JoinStateBounds, side: JoinSide, watermark_us: i64) -> Option<i64> {
    match bounds.side(side) {
        SideBound::KeyWatermark { .. } => Some(watermark_us),
        SideBound::Interval { lower, .. } | SideBound::LowerOnly { lower } => {
            let at = i128::from(watermark_us) + i128::from(lower.offset_us);
            let at = if lower.strict {
                at
            } else {
                at - MILLISECOND_US
            };
            i64::try_from(at.min(i128::from(NULL_TIME - 1))).ok()
        }
        SideBound::UpperOnly { .. } | SideBound::None => None,
    }
}

/// How the rows of a join's two sides, left then right, expire in the key-first layout, or `None` for a join whose
/// state is laid out by time buckets.
///
/// Buckets need a probe that ends at both sides and a watermark that expires both: a key that is the event time, or a
/// time interval when both sides have a watermark (`both_late`). Any other join reads whole keys. There a row expires
/// once its event time plus the offset, in microseconds, is at or below the eviction watermark, as in
/// [`state_watermark`]; a side without an offset is kept for ever. As in Spark, a time condition expires nothing unless
/// both sides have a watermark.
#[must_use]
pub(crate) fn key_first_expiry(
    bounds: &JoinStateBounds,
    both_late: bool,
) -> Option<[Option<i64>; 2]> {
    let by_key = |bound| matches!(bound, SideBound::KeyWatermark { .. });
    let interval = |bound| matches!(bound, SideBound::Interval { .. });
    if by_key(bounds.left) && by_key(bounds.right)
        || both_late && interval(bounds.left) && interval(bounds.right)
    {
        return None;
    }
    let offset = |bound| match bound {
        SideBound::Interval { lower, .. } | SideBound::LowerOnly { lower } if both_late => {
            let past = if lower.strict { 0 } else { MILLISECOND_US };
            let offset = past - i128::from(lower.offset_us);
            // Saturates only for an offset of `i64::MIN`, which then expires a microsecond early at most.
            Some(i64::try_from(offset).unwrap_or(i64::MAX))
        }
        _ => None,
    };
    Some([offset(bounds.left), offset(bounds.right)])
}

impl SideBound {
    /// The inclusive range of this side's event times that a row of the other side at `event_us` can match, or `None`
    /// when it is empty. An open end is the end of the type; a key bound does not restrict the time.
    #[must_use]
    pub fn probe_range(self, event_us: i64) -> Option<(i64, i64)> {
        let (lower, upper) = match self {
            Self::KeyWatermark { .. } | Self::None => (None, None),
            Self::Interval { lower, upper } => (Some(lower), Some(upper)),
            Self::LowerOnly { lower } => (Some(lower), None),
            Self::UpperOnly { upper } => (None, Some(upper)),
        };
        let at = |end: TimeEnd| i128::from(event_us) + i128::from(end.offset_us);
        let from = lower.map_or(i128::from(i64::MIN), |e| at(e) + i128::from(e.strict));
        let to = upper.map_or(i128::from(i64::MAX), |e| at(e) - i128::from(e.strict));
        let from = from.max(i128::from(i64::MIN));
        let to = to.min(i128::from(i64::MAX));
        if from > to {
            return None;
        }
        Some((i64::try_from(from).ok()?, i64::try_from(to).ok()?))
    }
}

#[cfg(test)]
mod tests;
