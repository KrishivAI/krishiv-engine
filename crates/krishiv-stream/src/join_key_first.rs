// SPDX-License-Identifier: Apache-2.0
//! One side of a stream join whose probes have no finite time range (design 0.4-S8, D7): a one-sided time bound,
//! or none at all.
//!
//! Such a probe reads a whole key, so the side is stored key first, on [`WideKeyState`]: a small key keeps its rows
//! in its header, a wide one gets a row per entry, ordered by event time. Probes and evictions read a wide key in
//! chunks, so the memory in use does not grow with the key.
//!
//! A side that can expire also keeps an [`ExpiryIndex`] with one entry per key, at the expiry of the key's first
//! row. A row expires once `time + offset <= watermark`.
//!
//! The rows and the index are two states of the operator, in its one handle: the task owns the handle, passes it to
//! every call, and commits it once at the barrier.
//!
//! A row without an event time is stored at [`NULL_TIME`], after every other row of its key, and never expires. It
//! meets no time bound, so a probe with one ends below [`NULL_TIME`].
//!
//! A failed call can leave the index and the rows apart, so the query must restart from its last checkpoint.

use std::collections::VecDeque;
use std::ops::Range;

use bytes::Bytes;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_state::wide::encode::sort_i64;
use krishiv_state::wide::{
    BarrierReport, Expired, ExpiryIndex, OverlaySpill, Row, RowValue, WideKeyLimits, WideKeyState,
};
use krishiv_state::{KeyGroup, StateHandle, StateSlot};

use crate::join::layout::NULL_TIME;

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// How the rows of a side expire.
#[derive(Debug, Clone)]
pub struct KeyFirstExpiry {
    /// The slot of the expiry index; it must not be the slot of the rows.
    pub slot: StateSlot,
    /// The key groups this task owns.
    pub groups: Range<u32>,
    /// A row expires once its event time plus this offset, in microseconds, is at or below the watermark.
    pub offset: i64,
}

/// What one step of an eviction did. One key can take several steps.
#[derive(Debug, Clone)]
pub struct Evicted {
    /// The key group.
    pub group: KeyGroup,
    /// The join key.
    pub key: Bytes,
    /// The unmatched rows of a preserved side, in event time order; empty when the step found none.
    pub rows: Vec<Row>,
    /// How many stored rows the step read to find them.
    pub scanned: u64,
    /// How many rows the step removed.
    pub removed: u64,
}

/// An eviction that has started and not finished.
#[derive(Debug)]
struct Eviction {
    watermark: i64,
    /// Rows with a sort below this have expired.
    bound: Vec<u8>,
    keys: VecDeque<Expired>,
    /// Where to go on reading the first of `keys`.
    cursor: Option<Bytes>,
}

#[derive(Debug)]
struct Expiry {
    index: ExpiryIndex,
    offset: i64,
}

/// The stored rows of one side of a key-first stream join.
#[derive(Debug)]
pub struct KeyFirstSide {
    rows: WideKeyState,
    expiry: Option<Expiry>,
    preserved: bool,
    eviction: Option<Eviction>,
}

impl KeyFirstSide {
    /// A side whose rows are in `slot`. `preserved` is true when the join emits this side's unmatched rows with nulls.
    /// Without an `expiry`, rows are kept for ever.
    #[must_use]
    pub fn new(
        slot: StateSlot,
        expiry: Option<KeyFirstExpiry>,
        preserved: bool,
        limits: WideKeyLimits,
        spill: Option<OverlaySpill>,
    ) -> Self {
        Self {
            expiry: expiry.map(|e| Expiry {
                index: ExpiryIndex::with_spill(e.slot, e.groups, spill.clone()),
                offset: e.offset,
            }),
            rows: WideKeyState::with_spill(slot, limits, spill),
            preserved,
            eviction: None,
        }
    }

    /// Loads the headers of `keys`. Every key must be loaded, once per epoch, before another call names it.
    pub async fn load(
        &mut self,
        handle: &dyn StateHandle,
        keys: &[(KeyGroup, &[u8])],
    ) -> Result<()> {
        self.rows.load_headers(handle, keys).await
    }

    /// The `seq` the next stored row of a loaded key gets: every row stored so far has a lower one.
    pub fn next_seq(&self, group: KeyGroup, key: &[u8]) -> Result<u64> {
        Ok(self.rows.header(group, key)?.next_seq)
    }

    /// Stores a row with event time `time` in microseconds, [`NULL_TIME`] for none. `matched` says that the row has
    /// found a match already; only a preserved side records it.
    pub fn store(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        time: i64,
        payload: Bytes,
        matched: bool,
    ) -> Result<()> {
        self.check_no_eviction()?;
        let before = self.first_expiry(group, key)?;
        let value = RowValue {
            expiry: self.expiry.as_ref().map(|e| match time {
                NULL_TIME => i64::MAX,
                time => time.saturating_add(e.offset),
            }),
            matched: matched && self.preserved,
            ..RowValue::new(payload)
        };
        self.rows
            .append(handle, group, key, &sort_i64(time), value)?;
        self.move_entry(handle, group, key, before)
    }

    /// Reads the rows of a key with event times in `from..=to`, about `budget` bytes at a time. Pass the returned
    /// cursor to read on; the read is over when there is none. A chunk can be empty and still have a cursor.
    pub async fn probe(
        &self,
        handle: &dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        (from, to): (Option<i64>, Option<i64>),
        cursor: Option<Bytes>,
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        let from = from.map(sort_i64);
        let (mut rows, next) = self
            .rows
            .rows(handle, group, key, from.as_deref(), cursor, budget)
            .await?;
        let past_end = to.is_some_and(|to| {
            let to = sort_i64(to);
            truncate_from(&mut rows, |row| row.full_sort() > to.as_slice())
        });
        Ok((rows, if past_end { None } else { next }))
    }

    /// Records that a stored row found a match, so that it is not emitted with nulls when it expires.
    pub fn mark_matched(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) -> Result<()> {
        if !self.preserved || row.value.matched {
            return Ok(());
        }
        self.rows.set_matched(handle, group, key, row)
    }

    /// Removes a stored row, for example one that a left semi join has emitted.
    pub fn delete(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) -> Result<()> {
        self.check_no_eviction()?;
        let before = self.first_expiry(group, key)?;
        self.rows.delete(handle, group, key, row)?;
        self.move_entry(handle, group, key, before)
    }

    /// Goes on removing the rows that expired at `watermark`: one step, on one key. Returns what the step did, or
    /// `None` once every expired row is gone. Call it until it returns `None`, with the same watermark: the side
    /// takes no new rows and no barrier in between.
    ///
    /// `limit` is the number of keys taken from the index at a time, `budget` the bytes read at a time.
    pub async fn evict_step(
        &mut self,
        handle: &mut dyn StateHandle,
        watermark: i64,
        limit: usize,
        budget: usize,
    ) -> Result<Option<Evicted>> {
        let Some(expiry) = &mut self.expiry else {
            return Ok(None);
        };
        // An expiry of `i64::MAX` means never, also at the last watermark.
        let last = watermark.min(i64::MAX - 1);
        let mut eviction = match self.eviction.take() {
            Some(e) if e.watermark == watermark => e,
            Some(_) => {
                return Err(internal(
                    "the watermark moved during a stream join eviction",
                ));
            }
            None => {
                let time = i128::from(last) - i128::from(expiry.offset);
                if time < i128::from(i64::MIN) {
                    return Ok(None);
                }
                // Above every row of that time, below the next time: a row's key goes on with its
                // `seq`, big-endian, whose first byte is below 0xFF.
                let time = i64::try_from(time).unwrap_or(NULL_TIME);
                let mut bound = sort_i64(time.min(NULL_TIME - 1));
                bound.push(0xFF);
                Eviction {
                    watermark,
                    bound,
                    keys: VecDeque::new(),
                    cursor: None,
                }
            }
        };
        loop {
            let Some(Expired { group, rest, .. }) = eviction.keys.front() else {
                let taken = expiry
                    .index
                    .take_expired(handle, last, limit.max(1))
                    .await?;
                if taken.is_empty() {
                    return Ok(None);
                }
                let keys: Vec<_> = taken.iter().map(|e| (e.group, e.rest.as_ref())).collect();
                self.rows.load_headers(handle, &keys).await?;
                eviction.keys = taken.into();
                continue;
            };
            let (group, key) = (*group, rest.clone());
            let mut step = Evicted {
                group,
                key: key.clone(),
                rows: Vec::new(),
                scanned: 0,
                removed: 0,
            };
            if self.preserved {
                let cursor = eviction.cursor.take();
                let (mut rows, next) = self
                    .rows
                    .rows(handle, group, &key, None, cursor, budget)
                    .await?;
                step.scanned = rows.len() as u64;
                let past_end = truncate_from(&mut rows, |row| {
                    row.full_sort() >= eviction.bound.as_slice()
                });
                rows.retain(|row| !row.value.matched);
                step.rows = rows;
                eviction.cursor = if past_end { None } else { next };
            }
            if eviction.cursor.is_none() {
                step.removed = self
                    .rows
                    .evict_below(handle, group, &key, &eviction.bound)
                    .await?;
                let header = self.rows.header(group, &key)?;
                if header.rows > 0 {
                    let next = header
                        .expiry
                        .filter(|next| *next > last)
                        .ok_or_else(|| internal("an expired stream join row was not evicted"))?;
                    expiry.index.put(handle, group, next, &key);
                }
                eviction.keys.pop_front();
            }
            self.eviction = Some(eviction);
            return Ok(Some(step));
        }
    }

    /// The bytes held in memory.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        let index = self.expiry.as_ref().map_or(0, |e| e.index.memory_bytes());
        self.rows.memory_bytes() + index
    }

    /// Forgets the loaded headers after writing the changed ones, as [`WideKeyState::unload_headers`] does.
    pub fn unload_headers(&mut self, handle: &mut dyn StateHandle) {
        self.rows.unload_headers(handle);
    }

    /// With an [`OverlaySpill`], moves the epoch's writes to disk and forgets the loaded headers: a key must be loaded
    /// again before another call names it, except for the keys of an eviction under way. Call it, and flush the handle,
    /// when the task is over its budget.
    pub async fn spill(&mut self, handle: &mut dyn StateHandle) -> Result<()> {
        self.unload_headers(handle);
        self.rows.spill().await?;
        if let Some(e) = &mut self.expiry {
            e.index.spill().await?;
        }
        if let Some(eviction) = &self.eviction {
            // The next step goes on with these keys.
            let keys: Vec<_> = (eviction.keys.iter())
                .map(|e| (e.group, e.rest.as_ref()))
                .collect();
            self.rows.load_headers(handle, &keys).await?;
        }
        Ok(())
    }

    /// Writes what the epoch still holds to `handle`, which the task then commits; [`Self::committed`] comes after
    /// that. Keys must be loaded again afterwards. The report has the wide and hot keys seen in the epoch.
    pub async fn barrier(&mut self, handle: &mut dyn StateHandle) -> Result<BarrierReport> {
        self.check_no_eviction()?;
        self.rows.barrier(handle).await
    }

    /// Forgets the epoch's writes once the handle has committed them.
    pub fn committed(&mut self) {
        self.rows.committed();
        if let Some(e) = &mut self.expiry {
            e.index.committed();
        }
    }

    /// Between two eviction steps some keys have no index entry, so nothing may change or be committed.
    fn check_no_eviction(&self) -> Result<()> {
        if self.eviction.is_some() {
            return Err(internal("a stream join eviction is not finished"));
        }
        Ok(())
    }

    /// The expiry the index has for a key: none for a key without rows.
    fn first_expiry(&self, group: KeyGroup, key: &[u8]) -> Result<Option<i64>> {
        let header = self.rows.header(group, key)?;
        Ok(header.expiry.filter(|_| header.rows > 0))
    }

    /// Moves the index entry of a key from `before` to the key's expiry now.
    fn move_entry(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        before: Option<i64>,
    ) -> Result<()> {
        let after = self.first_expiry(group, key)?;
        if let Some(e) = &mut self.expiry
            && before != after
        {
            if let Some(before) = before {
                e.index.delete(handle, group, before, key);
            }
            if let Some(after) = after {
                e.index.put(handle, group, after, key);
            }
        }
        Ok(())
    }
}

/// Cuts `rows`, which are in sort order, at the first one that is `beyond`; true when there was one.
fn truncate_from(rows: &mut Vec<Row>, beyond: impl Fn(&Row) -> bool) -> bool {
    let keep = rows.partition_point(|row| !beyond(row));
    let cut = keep < rows.len();
    rows.truncate(keep);
    cut
}

#[cfg(test)]
mod tests;
