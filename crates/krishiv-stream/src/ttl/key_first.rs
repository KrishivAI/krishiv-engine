// SPDX-License-Identifier: Apache-2.0
//! State TTL for a join side stored key first ([`KeyFirstSide`](crate::join_key_first::KeyFirstSide)) that no
//! watermark bounds.
//!
//! Each row has its own expiry, in [`RowValue::expiry`], and the byte before its payload says which clock the expiry is
//! of. An [`ExpiryIndex`] in a slot of its own has one entry per row: `rest` = the escaped join key, the row's `sort`
//! (its event time) and its `seq`. The rows keep the order and the keys they have without a TTL, and a side that never
//! had one is byte for byte what it was.
//!
//! The rule everything here keeps: the index has an entry exactly for each row stamped by the clock in force. A row
//! stamped by another clock, from before the TTL was turned off and on, counts as a row without a stamp and never
//! expires.
//!
//! The index is a state that the operator lists only while the TTL is on. Turning the TTL off so drops it with its
//! slot, and the stamps left in the rows mean nothing; turning it on again reads the whole side once to write it back.

use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;

use bytes::{BufMut as _, Bytes, BytesMut};
use krishiv_common::error::KrishivError;
use krishiv_state::key::{KEY_HEAD_BYTES, slot_end, slot_start};
use krishiv_state::wide::encode::{HEADER_TAG, ROW_TAG, key_prefix, row_key, take_escaped};
use krishiv_state::wide::{
    Expired, ExpiryIndex, Form, Header, OverlaySpill, Row, RowValue, WideKeyState,
};
use krishiv_state::{KeyGroup, StateHandle, StateSlot};
use krishiv_types::stream::{EpochContext, EpochId};

use super::buffered::TtlStart;
use super::{CHUNK, StateTtl, TtlClock, after, corrupt, internal, read_chunk};
use crate::join_key_first::Evicted;

/// Bytes of a row's `sort` (an `i64`) and of its `seq` at the end of an index entry.
const WORD: usize = 8;

/// Writes waiting in the state handle before they are written out ahead of the commit.
const FLUSH_BYTES: usize = 8 << 20;

/// The TTL of a key-first join side.
#[derive(Debug, Clone)]
pub struct KeyFirstTtl {
    /// The slot of the expiry index; it must not be the slot of the rows.
    pub slot: StateSlot,
    /// The key groups this task owns.
    pub groups: Range<u32>,
    /// The TTL of this start and the one before.
    pub start: TtlStart,
}

/// The expired rows of one key that an eviction has still to remove.
#[derive(Debug)]
struct ExpiredRows {
    group: KeyGroup,
    key: Vec<u8>,
    /// `sort` and `seq` of each, in that order.
    rows: VecDeque<(Bytes, u64)>,
    /// Where to go on reading, when the last chunk ended before the first of `rows`.
    cursor: Option<Bytes>,
}

/// The TTL in force on a side.
#[derive(Debug)]
pub(crate) struct SideTtl {
    index: ExpiryIndex,
    ttl: StateTtl,
    /// The slot of the rows.
    rows: StateSlot,
    /// The clock's time in the epoch; `None` before the first one.
    now_us: Option<i64>,
    /// An eviction that has started and not finished.
    eviction: Option<VecDeque<ExpiredRows>>,
    removed: u64,
}

impl SideTtl {
    /// The TTL of the side with its rows in `rows`; `None` when `start` has none.
    ///
    /// # Errors
    /// `KRISHIV_STATE_TTL_CLOCK_CHANGED` when both TTLs are set with different clocks; what reads of the handle return.
    pub(crate) async fn open(
        handle: &mut dyn StateHandle,
        rows: StateSlot,
        start: KeyFirstTtl,
        spill: Option<OverlaySpill>,
    ) -> Result<Option<Self>, KrishivError> {
        start.start.check_clock()?;
        let Some(ttl) = start.start.ttl else {
            return Ok(None);
        };
        let mut side = Self {
            index: ExpiryIndex::with_spill(start.slot, start.groups.clone(), spill),
            ttl,
            rows,
            now_us: None,
            eviction: None,
            removed: 0,
        };
        if start.start.previous.is_none() {
            for group in start.groups {
                let group = KeyGroup::new(group)
                    .ok_or_else(|| internal(format!("{group} is not a key group")))?;
                side.index_stamps(handle, group).await?;
            }
        }
        Ok(Some(side))
    }

    /// Writes the index entries of the rows of `group` that an earlier TTL with the same clock stamped.
    async fn index_stamps(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
    ) -> Result<(), KrishivError> {
        let to = slot_end(group, self.rows);
        let mut from = slot_start(group, self.rows);
        loop {
            let chunk = read_chunk(handle, &from, &to, EpochId(u64::MAX)).await?;
            let full = chunk.len() == CHUNK;
            if let Some((last, _)) = chunk.last() {
                from = after(last);
            }
            for (entry, value) in chunk {
                let user = entry.get(KEY_HEAD_BYTES..).unwrap_or_default();
                let (_, used) =
                    take_escaped(user).ok_or_else(|| corrupt("a join row has no join key"))?;
                let (key, rest) = user.split_at(used);
                match rest.split_first() {
                    Some((&HEADER_TAG, _)) => {
                        if let Form::Inline(rows) = Header::decode(&value)?.form {
                            for row in rows {
                                if let Some(at_us) = self.expiry(&row.value)? {
                                    let rest = index_rest(key, &row);
                                    self.index.put(handle, group, at_us, &rest);
                                }
                            }
                        }
                    }
                    // An entry without a value marks the row before it as matched.
                    Some((&ROW_TAG, _)) if value.is_empty() => {}
                    Some((&ROW_TAG, row)) => {
                        if let Some(at_us) = self.expiry(&RowValue::decode(&value)?)? {
                            self.index.put(handle, group, at_us, &[key, row].concat());
                        }
                    }
                    _ => return Err(corrupt("a join state key has an unknown tag")),
                }
            }
            if !full {
                return Ok(());
            }
            self.index.spill().await?;
            if handle.buffered_bytes() >= FLUSH_BYTES {
                handle.flush().await?;
            }
        }
    }

    /// Starts an epoch: it decides what has expired for every call until the next one.
    pub(crate) fn start_epoch(&mut self, epoch: &EpochContext) {
        self.now_us = Some(self.ttl.clock.now_us(epoch));
    }

    fn now(&self) -> Result<i64, KrishivError> {
        self.now_us
            .ok_or_else(|| internal("a join side with a TTL was used before its epoch".to_owned()))
    }

    /// The value of a row with event time `time_us` and `payload`.
    ///
    /// A row that has expired as it arrives still joins the rows of its epoch, whichever side came first, so it stays
    /// until the clock moves on.
    pub(crate) fn value(&self, time_us: i64, payload: &[u8]) -> Result<RowValue, KrishivError> {
        let now_us = self.now()?;
        let base_us = match self.ttl.clock {
            TtlClock::Event => time_us,
            TtlClock::Processing => now_us,
        };
        let at_us = self.ttl.expires_at(base_us).max(now_us.saturating_add(1));
        Ok(RowValue {
            expiry: Some(at_us),
            ..RowValue::new(with_clock(self.ttl.clock, payload))
        })
    }

    /// The expiry of a stored row, if the clock in force stamped it.
    fn expiry(&self, value: &RowValue) -> Result<Option<i64>, KrishivError> {
        let Some(at_us) = value.expiry else {
            return Ok(None);
        };
        Ok((clock_of(value)? == self.ttl.clock).then_some(at_us))
    }

    /// Drops the stored rows that have expired.
    pub(crate) fn retain_live(&self, rows: &mut Vec<Row>) -> Result<(), KrishivError> {
        let now_us = self.now()?;
        let mut live = Vec::with_capacity(rows.len());
        for row in rows.drain(..) {
            if self.expiry(&row.value)?.is_none_or(|at_us| at_us > now_us) {
                live.push(row);
            }
        }
        *rows = live;
        Ok(())
    }

    /// Adds the index entry of a row that was stored with `seq`.
    pub(crate) fn stored(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) {
        if let Some(at_us) = row.value.expiry {
            let rest = index_rest(&escaped(group, self.rows, key), row);
            self.index.put(handle, group, at_us, &rest);
        }
    }

    /// Removes the index entry of a row that was deleted. A row of another clock has none, which does no harm.
    pub(crate) fn deleted(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) {
        if let Some(at_us) = row.value.expiry {
            let rest = index_rest(&escaped(group, self.rows, key), row);
            self.index.delete(handle, group, at_us, &rest);
        }
    }

    /// Goes on removing the rows that have expired in the epoch, as
    /// [`KeyFirstSide::evict_step`](crate::join_key_first::KeyFirstSide::evict_step) says. `limit` is the number of rows
    /// taken from the index at a time.
    pub(crate) async fn evict_step(
        &mut self,
        state: &mut WideKeyState,
        handle: &mut dyn StateHandle,
        preserved: bool,
        limit: usize,
        budget: usize,
    ) -> Result<Option<Evicted>, KrishivError> {
        let now_us = self.now()?;
        let mut keys = self.eviction.take().unwrap_or_default();
        loop {
            let Some(expired) = keys.front_mut() else {
                let index = &mut self.index;
                let taken = index.take_expired(handle, now_us, limit.max(1)).await?;
                if taken.is_empty() {
                    return Ok(None);
                }
                keys = by_key(&taken)?;
                let load: Vec<_> = keys.iter().map(|k| (k.group, k.key.as_slice())).collect();
                state.load_headers(handle, &load).await?;
                continue;
            };
            let removed = expired
                .remove_chunk(state, handle, self.rows, budget)
                .await?;
            self.removed += removed.len() as u64;
            let (group, key) = (expired.group, Bytes::copy_from_slice(&expired.key));
            if expired.rows.is_empty() {
                keys.pop_front();
            }
            let mut rows = removed;
            rows.retain(|row| preserved && !row.value.matched);
            if !rows.is_empty() {
                self.eviction = Some(keys);
                return Ok(Some(Evicted { group, key, rows }));
            }
        }
    }

    /// Whether an eviction has started and not finished.
    pub(crate) fn evicting(&self) -> bool {
        self.eviction.is_some()
    }

    /// The rows removed since the last call, for the operator's metric.
    pub(crate) fn take_removed(&mut self) -> u64 {
        std::mem::take(&mut self.removed)
    }

    /// The bytes held in memory.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.index.memory_bytes()
    }

    /// Moves the epoch's writes to disk.
    pub(crate) async fn spill(&mut self) -> Result<(), KrishivError> {
        self.index.spill().await
    }

    /// The handle committed the epoch.
    pub(crate) fn committed(&mut self) {
        self.index.committed();
    }
}

impl ExpiredRows {
    /// Reads about `budget` bytes of the key from its first expired row on, and removes and returns the expired rows
    /// among them. Rows between two expired ones may still live: a later call starts at the next expired row.
    async fn remove_chunk(
        &mut self,
        state: &mut WideKeyState,
        handle: &mut dyn StateHandle,
        slot: StateSlot,
        budget: usize,
    ) -> Result<Vec<Row>, KrishivError> {
        let Some((sort, seq)) = self.rows.front() else {
            return Ok(Vec::new());
        };
        // A key with its rows in the header returns them all, and none to a cursor.
        let inline = matches!(state.header(self.group, &self.key)?.form, Form::Inline(_));
        let at = self.cursor.take().or_else(|| {
            (!inline).then(|| row_key(&key_prefix(self.group, slot, &self.key), sort, *seq))
        });
        let (found, next) = state
            .rows(handle, self.group, &self.key, None, at, budget)
            .await?;
        let mut removed = Vec::new();
        for row in found {
            let Some((sort, seq)) = self.rows.front() else {
                break;
            };
            match (&row.sort, row.seq).cmp(&(sort, *seq)) {
                Ordering::Less => {}
                Ordering::Equal => {
                    state.delete(handle, self.group, &self.key, &row)?;
                    self.rows.pop_front();
                    // The next read starts at a row, so it may skip what is left of this one.
                    self.cursor = None;
                    removed.push(row);
                }
                Ordering::Greater => return Err(no_row()),
            }
        }
        if !self.rows.is_empty() {
            if next.is_none() {
                return Err(no_row());
            }
            if removed.is_empty() {
                self.cursor = next;
            }
        }
        Ok(removed)
    }
}

fn no_row() -> KrishivError {
    internal("the TTL index of a join side names a row that is not stored".to_owned())
}

/// The join key as row keys have it.
fn escaped(group: KeyGroup, slot: StateSlot, key: &[u8]) -> Vec<u8> {
    key_prefix(group, slot, key).split_off(KEY_HEAD_BYTES)
}

/// What an index entry says of `row`: the key, as row keys have it, `sort` and `seq`.
fn index_rest(escaped_key: &[u8], row: &Row) -> Vec<u8> {
    [escaped_key, &row.sort, &row.seq.to_be_bytes()].concat()
}

/// The rows of one join key that index entries name: its group, and the `sort` and `seq` of each row.
type NamedRows = (KeyGroup, Vec<(Bytes, u64)>);

/// The rows that index entries name, by key and in the order the key has them.
fn by_key(taken: &[Expired]) -> Result<VecDeque<ExpiredRows>, KrishivError> {
    let mut keys: BTreeMap<(u32, Vec<u8>), NamedRows> = BTreeMap::new();
    for Expired { group, rest, .. } in taken {
        let bad = || corrupt("a TTL index entry of a join side is cut");
        let (key, used) = take_escaped(rest).ok_or_else(bad)?;
        let seq = used + WORD;
        if rest.len() != seq + WORD {
            return Err(bad());
        }
        let mut word = [0; WORD];
        word.copy_from_slice(rest.get(seq..).ok_or_else(bad)?);
        let row = (rest.slice(used..seq), u64::from_be_bytes(word));
        keys.entry((u32::from(group.get()), key))
            .or_insert_with(|| (*group, Vec::new()))
            .1
            .push(row);
    }
    Ok(keys
        .into_iter()
        .map(|((_, key), (group, mut rows))| {
            rows.sort_unstable();
            ExpiredRows {
                group,
                key,
                rows: rows.into(),
                cursor: None,
            }
        })
        .collect())
}

/// The payload of a stamped row as it is stored.
fn with_clock(clock: TtlClock, payload: &[u8]) -> Bytes {
    let mut stored = BytesMut::with_capacity(1 + payload.len());
    stored.put_u8(clock.tag());
    stored.put_slice(payload);
    stored.freeze()
}

fn clock_of(value: &RowValue) -> Result<TtlClock, KrishivError> {
    let tag = value.payload.first();
    tag.and_then(|&tag| TtlClock::from_tag(tag))
        .ok_or_else(|| corrupt("a stamped join row names an unknown clock"))
}

/// Takes the clock off the payloads of the stamped rows, which an operator never sees. A side without a TTL may have
/// such rows from before.
pub(crate) fn take_clocks(rows: &mut [Row]) -> Result<(), KrishivError> {
    for row in rows {
        if row.value.expiry.is_some() {
            clock_of(&row.value)?;
            row.value.payload = row.value.payload.slice(1..);
        }
    }
    Ok(())
}

/// The row as it is stored, of one that [`take_clocks`] changed. Only its length counts, so the clock is any.
pub(crate) fn stored_row(row: &Row) -> Row {
    let mut row = row.clone();
    if row.value.expiry.is_some() {
        row.value.payload = with_clock(TtlClock::Event, &row.value.payload);
    }
    row
}
