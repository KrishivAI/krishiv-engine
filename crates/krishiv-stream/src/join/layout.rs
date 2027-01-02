// SPDX-License-Identifier: Apache-2.0
//! The bytes of a stream-stream join's state (S13 D2, D8): bucket-first row keys, matched markers and the
//! per-key-group meta record.
//!
//! ```text
//! row     (key group u16 BE) (slot u16 BE) (bucket end i64) (join key, norm v1) (event time i64) (epoch u64 BE)
//!         (counter u32 BE)
//! marker  row key ++ 0x01, with an empty value
//! meta    (key group u16 BE) (slot u16 BE) (side u8) -> 0x01 (bucket width i64 BE) (evicted up to i64 BE)
//!         (matched rows u8) (gone count u32 BE) { (gone before epoch u64 BE) (gone up to i64 BE) }*
//!         or 0x02 (expires u8) (expiry offset i64 BE) (matched rows u8), key first
//! ```
//!
//! Each side's rows and the meta records have a slot of their own ([`crate::state_layout`]). `i64` fields of a key are
//! stored sign-flipped, so bytes sort as the numbers do. A row value starts with its format byte and the id of the
//! side's schema, so it is never empty and a marker's value always is. The join key's bytes are prefix-free, so a
//! marker sorts right after its row and equals no other row's key.

use bytes::Bytes;
use krishiv_state::key::{
    KEY_HEAD_BYTES, decode_ordered_i64, encode_key, encode_window_key, ordered_i64,
};
use krishiv_state::{KeyGroup, StateSlot};

use super::bounds::JoinSide;

/// The bucket and event time of a row whose event time is NULL: never probed by time and never evicted.
pub const NULL_TIME: i64 = i64::MAX;

/// The bytes of a row key after its join key: event time, epoch and counter.
pub const ROW_SUFFIX_LEN: usize = 20;

/// The bytes of a row key before its join key: key group, slot and bucket.
pub const ROW_PREFIX_LEN: usize = KEY_HEAD_BYTES + 8;

/// The last byte of a matched marker's key.
pub const MARKER: u8 = 0x01;

const META_V1: u8 = 0x01;
const KEY_FIRST_META_V1: u8 = 0x02;

/// The smallest default bucket.
const MIN_BUCKET_US: i64 = 1_000_000;

/// How a side's rows are cut into buckets by time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Buckets {
    /// The time is a window end, which is the bucket itself.
    WindowEnd,
    /// Buckets of this many microseconds (at least 1); a bucket holds the times in `(end - width, end]`.
    Width(i64),
}

impl Buckets {
    /// The default for a side probed over `interval_us`: a quarter of it, at least one second.
    #[must_use]
    pub fn for_interval(interval_us: i64) -> Self {
        Self::Width((interval_us / 4).max(MIN_BUCKET_US))
    }

    /// The end of the bucket that holds `time_us`.
    #[must_use]
    pub fn end_of(self, time_us: i64) -> i64 {
        match self {
            Self::WindowEnd => time_us.min(NULL_TIME - 1),
            Self::Width(width) => {
                let (time, width) = (i128::from(time_us), i128::from(width.max(1)));
                let end = -((-time).div_euclid(width)) * width;
                // The bucket of NULL times stays apart from the last real one.
                i64::try_from(end).unwrap_or(NULL_TIME).min(NULL_TIME - 1)
            }
        }
    }

    /// The ends of the buckets that hold the times `from..=to`, in order. A window end names one bucket, so a range
    /// over window ends is its two ends' buckets only when they are equal; ask for one time there.
    pub fn ends_of(self, from: i64, to: i64) -> impl Iterator<Item = i64> {
        let last = self.end_of(to);
        let step = match self {
            Self::WindowEnd => 1,
            Self::Width(width) => width.max(1),
        };
        // The last bucket there is ends before `NULL_TIME`, which need not be a whole step after the one before it.
        std::iter::successors(Some(self.end_of(from)), move |end| {
            (*end < last).then(|| end.saturating_add(step).min(last))
        })
        .take_while(move |end| *end <= last)
    }
}

/// The place of one stored row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowKey<'a> {
    /// The key group of the join key.
    pub group: KeyGroup,
    /// The slot of the side's rows.
    pub slot: StateSlot,
    /// The bucket's end.
    pub bucket_end_us: i64,
    /// The join key, `norm v1`.
    pub join_key: &'a [u8],
    /// The row's time ([`NULL_TIME`] for NULL).
    pub event_us: i64,
    /// The epoch the row arrived in.
    pub epoch: u64,
    /// The row's number among the rows its key group stored in that epoch.
    pub counter: u32,
}

impl<'a> RowKey<'a> {
    /// The key's bytes.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut user = Vec::with_capacity(self.join_key.len() + ROW_SUFFIX_LEN);
        user.extend_from_slice(self.join_key);
        user.extend_from_slice(&ordered_i64(self.event_us));
        user.extend_from_slice(&self.epoch.to_be_bytes());
        user.extend_from_slice(&self.counter.to_be_bytes());
        encode_window_key(self.group, self.slot, self.bucket_end_us, &user)
    }

    /// Reads a row key (not a marker's) back; `None` when the bytes are not one.
    #[must_use]
    pub fn decode(key: &'a [u8]) -> Option<Self> {
        let (group, rest) = key.split_first_chunk::<2>()?;
        let (slot, rest) = rest.split_first_chunk::<2>()?;
        let (bucket, rest) = rest.split_first_chunk::<8>()?;
        let (rest, counter) = rest.split_last_chunk::<4>()?;
        let (rest, epoch) = rest.split_last_chunk::<8>()?;
        let (join_key, event) = rest.split_last_chunk::<8>()?;
        Some(Self {
            group: KeyGroup::new(u32::from(u16::from_be_bytes(*group)))?,
            slot: StateSlot(u16::from_be_bytes(*slot)),
            bucket_end_us: decode_ordered_i64(*bucket),
            join_key,
            event_us: decode_ordered_i64(*event),
            epoch: u64::from_be_bytes(*epoch),
            counter: u32::from_be_bytes(*counter),
        })
    }
}

/// The key of the matched marker of the row stored at `row_key`.
#[must_use]
pub fn marker_key(row_key: &[u8]) -> Bytes {
    let mut key = Vec::with_capacity(row_key.len() + 1);
    key.extend_from_slice(row_key);
    key.push(MARKER);
    Bytes::from(key)
}

/// The half-open key range of the rows (and their markers) of `join_key` in one bucket with a time in
/// `from_us..=to_us`.
#[must_use]
pub fn probe_scan(
    group: KeyGroup,
    slot: StateSlot,
    bucket_end_us: i64,
    join_key: &[u8],
    from_us: i64,
    to_us: i64,
) -> (Bytes, Bytes) {
    let at = |time: i64, past: bool| {
        let mut user = Vec::with_capacity(join_key.len() + ROW_SUFFIX_LEN + 2);
        user.extend_from_slice(join_key);
        user.extend_from_slice(&ordered_i64(time));
        if past {
            // Above every epoch and counter, and above the marker of the last of them.
            user.extend_from_slice(&[0xff; ROW_SUFFIX_LEN - 8 + 2]);
        }
        encode_window_key(group, slot, bucket_end_us, &user)
    };
    (at(from_us, false), at(to_us, true))
}

/// What a side's state says about its rows that found a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchedRows {
    /// Nothing: a matched row looks like any other.
    Unmarked,
    /// Each has a marker next to it, so that the side's rows without a match can be told apart.
    Marked,
    /// They are not kept.
    Dropped,
}

impl MatchedRows {
    /// Whether a join that keeps matched rows as `self` can go on from state that keeps them as `stored`. Without
    /// markers, a matched row would be returned again as one without a match.
    #[must_use]
    pub fn goes_on_from(self, stored: Self) -> bool {
        self == stored || (self, stored) == (Self::Unmarked, Self::Marked)
    }

    const fn byte(self) -> u8 {
        match self {
            Self::Unmarked => 0,
            Self::Marked => 1,
            Self::Dropped => 2,
        }
    }

    /// The end of a record.
    const fn read(rest: &[u8]) -> Option<Self> {
        match rest {
            [0] => Some(Self::Unmarked),
            [1] => Some(Self::Marked),
            [2] => Some(Self::Dropped),
            _ => None,
        }
    }
}

/// Rows that an earlier run evicted and that the state may still hold: those stored before an epoch, up to a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gone {
    /// The first epoch of the run after it, whose own rows are not meant.
    pub before_epoch: u64,
    /// The last event time that was evicted.
    pub up_to_us: i64,
}

/// What a key group's state was written with, per side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinMeta {
    /// The buckets of the side's keys, fixed when the query first started.
    pub buckets: Buckets,
    /// The state watermark up to which rows were evicted: the state's rows at or below it are gone, though the bucket
    /// it falls into can still hold them. A later run that keeps rows longer stores its own lower one, and the old one
    /// in [`Self::gone`].
    pub evicted_us: i64,
    /// How the side's matched rows are kept.
    pub matched: MatchedRows,
    /// What earlier runs evicted above `evicted_us`, by rising epoch and falling time. Empty but after a restart that
    /// keeps rows longer, until `evicted_us` has caught up.
    pub gone: Vec<Gone>,
}

impl JoinMeta {
    /// Whether an earlier run evicted `row`, which the state still holds.
    #[must_use]
    pub fn is_gone(&self, row: &RowKey<'_>) -> bool {
        row.event_us != NULL_TIME
            && (self.gone.iter())
                .any(|gone| row.epoch < gone.before_epoch && row.event_us <= gone.up_to_us)
    }

    /// Goes on in a new run whose first epoch is `epoch` and whose own bound is `bound_us`: what was evicted so far
    /// stays gone, and rows from `epoch` on follow the new bound. Returns whether the record changed by more than what
    /// its `evicted_us` says already.
    pub fn restart(&mut self, epoch: u64, bound_us: i64) -> bool {
        let up_to_us = self.evicted_us;
        if up_to_us == i64::MIN {
            return false;
        }
        self.gone.retain(|gone| gone.up_to_us > up_to_us);
        self.gone.push(Gone {
            before_epoch: epoch,
            up_to_us,
        });
        self.evicted_us = up_to_us.min(bound_us);
        self.evicted_us < up_to_us
    }

    /// Raises the bound to `bound_us`; whether it moved.
    pub fn evict(&mut self, bound_us: i64) -> bool {
        let moved = bound_us > self.evicted_us;
        if moved {
            self.evicted_us = bound_us;
            self.gone.retain(|gone| gone.up_to_us > bound_us);
        }
        moved
    }

    /// The record's key.
    #[must_use]
    pub fn key(group: KeyGroup, slot: StateSlot, side: JoinSide) -> Bytes {
        encode_key(
            group,
            slot,
            &[match side {
                JoinSide::Left => 0,
                JoinSide::Right => 1,
            }],
        )
    }

    /// The record's value; a width of 0 stands for window ends.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let width = match self.buckets {
            Buckets::WindowEnd => 0,
            Buckets::Width(width) => width,
        };
        let mut value = Vec::with_capacity(22 + 16 * self.gone.len());
        value.push(META_V1);
        value.extend_from_slice(&width.to_be_bytes());
        value.extend_from_slice(&self.evicted_us.to_be_bytes());
        value.push(self.matched.byte());
        // One per restart that kept rows longer: never near the limit.
        let count = u32::try_from(self.gone.len()).unwrap_or(u32::MAX);
        value.extend_from_slice(&count.to_be_bytes());
        for gone in &self.gone {
            value.extend_from_slice(&gone.before_epoch.to_be_bytes());
            value.extend_from_slice(&gone.up_to_us.to_be_bytes());
        }
        Bytes::from(value)
    }

    /// Reads a record's value back; `None` when the bytes are not one.
    #[must_use]
    pub fn decode(value: &[u8]) -> Option<Self> {
        let (&META_V1, rest) = value.split_first()? else {
            return None;
        };
        let (width, rest) = rest.split_first_chunk::<8>()?;
        let buckets = match i64::from_be_bytes(*width) {
            0 => Buckets::WindowEnd,
            width if width > 0 => Buckets::Width(width),
            _ => return None,
        };
        let (evicted_us, rest) = rest.split_first_chunk::<8>()?;
        let (matched, rest) = rest.split_first()?;
        let (count, mut rest) = rest.split_first_chunk::<4>()?;
        let mut gone = Vec::new();
        for _ in 0..u32::from_be_bytes(*count) {
            let (before_epoch, tail) = rest.split_first_chunk::<8>()?;
            let (up_to_us, tail) = tail.split_first_chunk::<8>()?;
            gone.push(Gone {
                before_epoch: u64::from_be_bytes(*before_epoch),
                up_to_us: i64::from_be_bytes(*up_to_us),
            });
            rest = tail;
        }
        if !rest.is_empty() {
            return None;
        }
        Some(Self {
            buckets,
            evicted_us: i64::from_be_bytes(*evicted_us),
            matched: MatchedRows::read(&[*matched])?,
            gone,
        })
    }
}

/// What a key group's state was written with, per side, for a join whose rows are stored key first: under the key of
/// [`JoinMeta::key`], and told from a [`JoinMeta`] by its first byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyFirstMeta {
    /// The offset from a row's event time to its expiry, which the stored rows carry; `None` when they never expire.
    pub expiry_us: Option<i64>,
    /// How the side's matched rows are kept.
    pub matched: MatchedRows,
}

impl KeyFirstMeta {
    /// The record's value.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut value = Vec::with_capacity(11);
        value.push(KEY_FIRST_META_V1);
        value.push(u8::from(self.expiry_us.is_some()));
        value.extend_from_slice(&self.expiry_us.unwrap_or(0).to_be_bytes());
        value.push(self.matched.byte());
        Bytes::from(value)
    }

    /// Reads a record's value back; `None` when the bytes are not one.
    #[must_use]
    pub fn decode(value: &[u8]) -> Option<Self> {
        let (&KEY_FIRST_META_V1, rest) = value.split_first()? else {
            return None;
        };
        let (&expires, rest) = rest.split_first()?;
        let (offset, rest) = rest.split_first_chunk::<8>()?;
        Some(Self {
            expiry_us: match (expires, i64::from_be_bytes(*offset)) {
                (0, 0) => None,
                (1, offset) => Some(offset),
                _ => return None,
            },
            matched: MatchedRows::read(rest)?,
        })
    }
}

#[cfg(test)]
mod tests;
