// SPDX-License-Identifier: Apache-2.0
//! State TTL for the SQL operators (`krishiv.stream.stateTtl`), which hold their writes in an [`Overlay`] until a
//! checkpoint barrier and keep the keys they have without a TTL.
//!
//! Keys, all in the slot of the state the TTL is for:
//!
//! - entry: `(group, slot, user)`, as the operator writes it without a TTL. `user` is empty or starts with a byte that
//!   [`is_ttl_key`] tells from the two below: 0 or 1 (`norm v1` bytes), or `0xFF` (an entry without a time);
//! - expiry index: `(group, slot, 0x02, expires_at_us, user)` -> empty;
//! - group note: `(group, slot, 0x03)` -> the clock of a TTL that was turned off.
//!
//! An entry's value starts as [`StatePlace::start_value`] writes it, or with `0x01` and its expiry before the schema id.
//! So the state of a query that never had a TTL is byte for byte what it was.
//!
//! The rule everything here keeps: over the committed state with the overlay on top, an index key
//! `(expires_at_us, user)` exists exactly when the entry of `user` is stamped with `expires_at_us`. A write that moves a
//! stamp therefore deletes the old index key. The rule is suspended between a start that turned the TTL on again and the
//! commit of the index it rebuilt ([`BufferedTtl::committed`]).
//!
//! Expiry is decided by the epoch's own `now` alone, on every read, and never by an earlier one: a replay that starts
//! from a checkpoint does not know what the epochs before it saw. The sweep only removes what reads hide already, so it
//! runs at the checkpoint barriers, where the removals are written.

use std::ops::Range;

use bytes::{BufMut as _, Bytes, BytesMut};
use krishiv_common::error::{KrishivError, KrishivStateTtlClockChanged};
use krishiv_state::key::{
    KEY_HEAD_BYTES, decode_ordered_i64, encode_key, ordered_i64, slot_end, slot_start,
};
use krishiv_state::{
    KeyGroup, KeyRef, SCHEMA_ID_BYTES, StateHandle, StateSlot, put_schema_id, take_schema_id,
};
use krishiv_types::stream::{EpochContext, EpochId, NoDataEpoch};

use super::{
    CHUNK, NEVER, STAMPED, StateTtl, TtlClock, UNSTAMPED, after, corrupt, internal, plain_i64,
    read_chunk,
};
use crate::join::overlay::{Overlay, Span};
use crate::state_layout::StatePlace;

/// The first user byte of an index key.
const INDEX: u8 = 2;

/// The first user byte of a group note.
const NOTE: u8 = 3;

/// Bytes of an index key before the user key: key group, slot, tag, expiry.
const INDEX_PREFIX: usize = KEY_HEAD_BYTES + 9;

/// Reads see the last committed state.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The index bytes one step of a sweep reads before it deletes the entries.
const SWEEP_BYTES: usize = 1 << 20;

/// Deletes waiting in the state handle before they are written out ahead of the commit.
const FLUSH_BYTES: usize = 8 << 20;

/// What a TTL adds to the longest key of a state: [`check_state_key_len`] must see it.
///
/// [`check_state_key_len`]: krishiv_exec::rows::norm_key::check_state_key_len
pub(crate) const INDEX_KEY_BYTES: usize = INDEX_PREFIX - KEY_HEAD_BYTES;

/// The TTL of this start, and the one the operator's checkpoint was written with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TtlStart {
    /// The TTL in force; `None` keeps state as Spark does.
    pub ttl: Option<StateTtl>,
    /// The manifest's TTL of the operator; `None` for a new query too.
    pub previous: Option<StateTtl>,
}

impl TtlStart {
    /// Refuses another clock: the stamps of the two cannot be compared.
    pub(crate) fn check_clock(&self) -> Result<(), KrishivError> {
        if let (Some(new), Some(old)) = (self.ttl, self.previous)
            && new.clock != old.clock
        {
            return Err(KrishivStateTtlClockChanged {
                previous: old.clock.name().to_owned(),
                current: new.clock.name().to_owned(),
            }
            .into());
        }
        Ok(())
    }
}

/// Whether `key` is an index key or a note of this module, and no entry of the operator.
pub(crate) fn is_ttl_key(key: &[u8]) -> bool {
    matches!(key.get(KEY_HEAD_BYTES), Some(&(INDEX | NOTE)))
}

/// The end of the entries of a state whose user keys all sort before this module's (`norm v1` bytes do).
pub(crate) fn entries_end(group: KeyGroup, slot: StateSlot) -> Bytes {
    encode_key(group, slot, &[INDEX])
}

/// An entry's value as read, expired or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry<'a> {
    /// When it expires; `None` for one that never does.
    pub expires_at_us: Option<i64>,
    /// What the operator stored.
    pub payload: &'a [u8],
}

/// How long a write is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Keep {
    /// Without a TTL.
    Always,
    /// Until this time.
    Until(i64),
    /// Not at all: it has expired as it is written.
    Not,
}

/// The changes of one write, made before the operator takes them so that it can ask for their memory first.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Write {
    key: Bytes,
    /// `None` deletes the entry.
    value: Option<Bytes>,
    new_index: Option<Bytes>,
    old_index: Option<Bytes>,
}

impl Write {
    /// The entry it writes.
    pub(crate) fn key(&self) -> &Bytes {
        &self.key
    }

    /// The most this write adds to [`Overlay::held_bytes`].
    pub(crate) fn bytes(&self) -> usize {
        let none = Bytes::new();
        let value = self.value.as_ref().unwrap_or(&none);
        let index = [&self.new_index, &self.old_index].into_iter().flatten();
        Overlay::entry_bytes(&self.key, value)
            + index
                .map(|key| Overlay::entry_bytes(key, &none))
                .sum::<usize>()
    }

    /// Puts the write into `overlay`.
    pub(crate) fn apply(self, overlay: &mut Overlay) {
        if let Some(key) = self.old_index {
            overlay.delete(key);
        }
        if let Some(key) = self.new_index {
            overlay.put(key, Bytes::new());
        }
        match self.value {
            Some(value) => overlay.put(self.key, value),
            None => overlay.delete(self.key),
        }
    }
}

/// What a start changed in the handle that is not committed yet, so that reads do not show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Uncommitted {
    Nothing,
    /// The index of the committed stamps, written again.
    Index,
    /// Committed stamps of another clock, taken off.
    Stamps,
}

/// The TTL of one state of an operator that writes through an [`Overlay`].
#[derive(Debug)]
pub(crate) struct BufferedTtl {
    place: StatePlace,
    ttl: Option<StateTtl>,
    /// The committed index holds no key up to this time; only sweeps of this run count.
    swept_us: i64,
    uncommitted: Uncommitted,
}

impl BufferedTtl {
    /// The TTL of the state at `place` in `handle`, which owns `groups`.
    ///
    /// Turning the TTL off drops the index and leaves the stamps, which then mean nothing. Turning it on again with the
    /// same clock writes the index of the stamped entries back; with the other clock it takes the stamps off, and those
    /// entries expire only once written again. What it writes is committed with the operator's next checkpoint.
    ///
    /// # Errors
    /// `KRISHIV_STATE_TTL_CLOCK_CHANGED` when both TTLs are set with different clocks; what reads of the handle return.
    pub(crate) async fn open(
        handle: &mut dyn StateHandle,
        place: StatePlace,
        groups: &Range<u32>,
        start: TtlStart,
    ) -> Result<Self, KrishivError> {
        start.check_clock()?;
        let mut state = Self {
            place,
            ttl: start.ttl,
            swept_us: NEVER,
            uncommitted: Uncommitted::Nothing,
        };
        match (start.ttl, start.previous) {
            (None, Some(old)) => {
                for group in key_groups(groups) {
                    let group = group?;
                    let note = encode_key(group, place.slot, &[NOTE]);
                    let index = encode_key(group, place.slot, &[INDEX]);
                    handle.delete_range(KeyRef(&index), KeyRef(&note));
                    handle.put(note, Bytes::copy_from_slice(&[old.clock.tag()]));
                }
            }
            (Some(new), None) => state.turn_on(handle, groups, new.clock).await?,
            _ => {}
        }
        Ok(state)
    }

    /// The TTL is on and was not at the last checkpoint: deals with the stamps of an earlier TTL.
    async fn turn_on(
        &mut self,
        handle: &mut dyn StateHandle,
        groups: &Range<u32>,
        clock: TtlClock,
    ) -> Result<(), KrishivError> {
        let owned = key_groups(groups).collect::<Result<Vec<_>, _>>()?;
        let keys: Vec<Bytes> = owned
            .iter()
            .map(|&group| encode_key(group, self.place.slot, &[NOTE]))
            .collect();
        let refs: Vec<KeyRef<'_>> = keys.iter().map(|key| KeyRef(key)).collect();
        let read = handle.multi_get(&refs, LAST_COMMIT);
        let notes = read.await?;
        // All groups have a note or none has: a start turns the TTL of the whole operator off.
        for ((group, key), note) in owned.into_iter().zip(keys).zip(notes) {
            let Some(note) = note else { continue };
            let stamped = match note[..] {
                [tag] => TtlClock::from_tag(tag),
                _ => None,
            };
            let stamped = stamped.ok_or_else(|| corrupt("a TTL note names an unknown clock"))?;
            let keep = stamped == clock;
            self.uncommitted = if keep {
                Uncommitted::Index
            } else {
                Uncommitted::Stamps
            };
            self.restamp(handle, group, keep).await?;
            handle.delete(key);
        }
        Ok(())
    }

    /// Writes the index keys of the committed stamps of `group` (`keep`), or takes the stamps off.
    async fn restamp(
        &self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        keep: bool,
    ) -> Result<(), KrishivError> {
        let slot = self.place.slot;
        let to = slot_end(group, slot);
        let mut from = slot_start(group, slot);
        loop {
            let chunk = read_chunk(handle, &from, &to, LAST_COMMIT).await?;
            let full = chunk.len() == CHUNK;
            if let Some((last, _)) = chunk.last() {
                from = after(last);
            }
            for (key, value) in chunk {
                if is_ttl_key(&key) {
                    continue;
                }
                let entry = self.read(&value)?;
                let Some(at_us) = entry.expires_at_us else {
                    continue;
                };
                if keep {
                    handle.put(index_key(&key, at_us), Bytes::new());
                } else {
                    let mut value = self.start_value(Keep::Always, entry.payload.len());
                    value.put_slice(entry.payload);
                    handle.put(key, value.freeze());
                }
            }
            if !full {
                return Ok(());
            }
            if handle.buffered_bytes() >= FLUSH_BYTES {
                handle.flush().await?;
            }
        }
    }

    /// Which epochs without rows an operator with a TTL of `clock` needs, so that its state expires in an idle stream.
    pub(crate) const fn no_data_epoch(clock: Option<TtlClock>) -> NoDataEpoch {
        match clock {
            Some(TtlClock::Processing) => NoDataEpoch::Always,
            Some(TtlClock::Event) => NoDataEpoch::OnWatermarkAdvance,
            None => NoDataEpoch::Never,
        }
    }

    /// The clock's time in the epoch; without a TTL nothing reads it.
    pub(crate) const fn now_us(&self, epoch: &EpochContext) -> i64 {
        match self.ttl {
            Some(ttl) => ttl.clock.now_us(epoch),
            None => NEVER,
        }
    }

    /// Where the age of a write counts from: the newest event time of its rows, or the epoch's timestamp. Rows that
    /// have no event time count from the watermark, the only time of theirs that a replay knows.
    pub(crate) fn base_us(&self, newest_event_us: Option<i64>, now_us: i64) -> i64 {
        match self.ttl.map(|ttl| ttl.clock) {
            Some(TtlClock::Event) => newest_event_us.unwrap_or(now_us),
            _ => now_us,
        }
    }

    fn read<'a>(&self, value: &'a [u8]) -> Result<Entry<'a>, KrishivError> {
        let (expires_at_us, rest) = match value.first() {
            Some(&UNSTAMPED) => (None, value.get(1..)),
            Some(&STAMPED) => (Some(plain_i64(value, 1)?), value.get(9..)),
            _ => return Err(corrupt("a state value has an unknown TTL header")),
        };
        let rest = rest.unwrap_or_default();
        take_schema_id(rest, &[self.place.value_schema])?;
        Ok(Entry {
            expires_at_us,
            payload: rest.get(SCHEMA_ID_BYTES..).unwrap_or_default(),
        })
    }

    /// Reads a value that waits in the overlay.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` for a value this build does not write.
    pub(crate) fn waiting<'a>(&self, value: &'a [u8]) -> Result<Entry<'a>, KrishivError> {
        self.read(value)
    }

    /// Reads a value that the handle returned.
    ///
    /// # Errors
    /// As [`waiting`](Self::waiting).
    pub(crate) fn stored<'a>(&self, value: &'a [u8]) -> Result<Entry<'a>, KrishivError> {
        let entry = self.read(value)?;
        Ok(if self.uncommitted == Uncommitted::Stamps {
            Entry {
                expires_at_us: None,
                ..entry
            }
        } else {
            entry
        })
    }

    /// Whether `entry` may be used at `now_us`.
    pub(crate) fn live(&self, entry: &Entry<'_>, now_us: i64) -> bool {
        self.ttl.is_none() || entry.expires_at_us.is_none_or(|at_us| at_us > now_us)
    }

    /// How long a write is kept whose age counts from `base_us`. `old` is the expiry of the entry it replaces: an event
    /// time's expiry is the latest over the writes of a live entry.
    pub(crate) fn keep(&self, base_us: i64, old: Option<i64>, now_us: i64) -> Keep {
        match self.stamp(base_us, old, now_us) {
            Keep::Until(at_us) if at_us <= now_us => Keep::Not,
            keep => keep,
        }
    }

    /// As [`keep`](Self::keep), for an operator that needs the entry until the epoch's barrier: an entry that has
    /// expired already is written with its stamp, and the next sweep removes it. Never [`Keep::Not`].
    pub(crate) fn stamp(&self, base_us: i64, old: Option<i64>, now_us: i64) -> Keep {
        let Some(ttl) = self.ttl else {
            return Keep::Always;
        };
        let mut at_us = ttl.expires_at(base_us);
        if ttl.clock == TtlClock::Event
            && let Some(old) = old.filter(|&old| old > now_us)
        {
            at_us = at_us.max(old);
        }
        Keep::Until(at_us)
    }

    /// The start of a value of `payload` bytes, for the caller to append them to.
    pub(crate) fn start_value(&self, keep: Keep, payload: usize) -> BytesMut {
        let Keep::Until(at_us) = keep else {
            return self.place.start_value(payload);
        };
        let mut value = BytesMut::with_capacity(9 + SCHEMA_ID_BYTES + payload);
        value.put_u8(STAMPED);
        value.put_i64(at_us);
        put_schema_id(self.place.value_schema, &mut value);
        value
    }

    /// The write of `value`, which [`start_value`](Self::start_value) began with `keep`, at the entry `key`. `old` is
    /// the expiry of the entry there, live or not. [`Keep::Not`] deletes the entry.
    pub(crate) fn write(&self, key: Bytes, value: Bytes, keep: Keep, old: Option<i64>) -> Write {
        let old = old.filter(|_| self.ttl.is_some());
        let new = match keep {
            Keep::Until(at_us) => Some(at_us),
            Keep::Always | Keep::Not => None,
        };
        let moved = old != new;
        Write {
            new_index: new.filter(|_| moved).map(|at_us| index_key(&key, at_us)),
            old_index: old.filter(|_| moved).map(|at_us| index_key(&key, at_us)),
            value: (keep != Keep::Not).then_some(value),
            key,
        }
    }

    /// Puts `write` into `overlay`.
    ///
    /// # Errors
    /// None for a write that [`write`](Self::write) made.
    pub(crate) fn apply(
        &mut self,
        write: Write,
        overlay: &mut Overlay,
    ) -> Result<(), KrishivError> {
        if let Some(index) = &write.new_index {
            // The next sweep must meet the index key. Only when the clock stepped back can it lie at or below the last.
            self.swept_us = self.swept_us.min(expiry_of(index)?.saturating_sub(1));
        }
        write.apply(overlay);
        Ok(())
    }

    /// Deletes every entry that has expired at `now_us`, committed or waiting, with its index key, and returns how many
    /// there were (`numValuesRemovedDueToTTLExpiry`). Runs at a checkpoint barrier before the overlay is drained into
    /// `handle`: an entry written again after it expired is the later write and stays.
    ///
    /// # Errors
    /// What reads and flushes of the handle return.
    pub(crate) async fn sweep(
        &mut self,
        handle: &mut dyn StateHandle,
        overlay: &mut Overlay,
        groups: &Range<u32>,
        now_us: i64,
    ) -> Result<u64, KrishivError> {
        if self.ttl.is_none() || now_us <= self.swept_us {
            return Ok(0);
        }
        let slot = self.place.slot;
        let mut removed = 0;
        for group in key_groups(groups) {
            let group = group?;
            let mut from = index_bound(group, slot, self.swept_us.saturating_add(1));
            let to = match now_us.checked_add(1) {
                Some(end) => index_bound(group, slot, end),
                None => encode_key(group, slot, &[NOTE]),
            };
            loop {
                let span = Span {
                    from: &from,
                    to: &to,
                    committed_from: &from,
                };
                let read = overlay.read(&*handle, LAST_COMMIT, span, SWEEP_BYTES);
                let chunk = read.await?;
                for (index, _) in chunk.entries {
                    let entry = entry_key(&index)?;
                    // The write that waits there, if any, is the one that expired.
                    overlay.forget(&entry);
                    overlay.forget(&index);
                    handle.delete(entry);
                    handle.delete(index);
                    removed += 1;
                }
                if handle.buffered_bytes() >= FLUSH_BYTES {
                    handle.flush().await?;
                }
                match chunk.next {
                    Some(next) => from = next,
                    None => break,
                }
            }
        }
        // The index a start wrote back is not readable yet: the next sweep looks there again.
        if self.uncommitted != Uncommitted::Index {
            self.swept_us = now_us;
        }
        Ok(removed)
    }

    /// The operator's writes, and those of [`open`](Self::open), are committed.
    pub(crate) fn committed(&mut self) {
        self.uncommitted = Uncommitted::Nothing;
    }
}

fn key_groups(groups: &Range<u32>) -> impl Iterator<Item = Result<KeyGroup, KrishivError>> {
    groups.clone().map(|group| {
        KeyGroup::new(group).ok_or_else(|| internal(format!("{group} is not a key group")))
    })
}

/// The index key of the entry `key` that expires at `at_us`.
fn index_key(key: &[u8], at_us: i64) -> Bytes {
    let (head, user) = key.split_at(KEY_HEAD_BYTES.min(key.len()));
    let mut index = BytesMut::with_capacity(INDEX_PREFIX + user.len());
    index.put_slice(head);
    index.put_u8(INDEX);
    index.put_slice(&ordered_i64(at_us));
    index.put_slice(user);
    index.freeze()
}

/// The smallest index key of `group` that expires at `at_us`.
fn index_bound(group: KeyGroup, slot: StateSlot, at_us: i64) -> Bytes {
    index_key(&slot_start(group, slot), at_us)
}

/// The entry of an index key.
fn entry_key(index: &[u8]) -> Result<Bytes, KrishivError> {
    let (Some(head), Some(user)) = (index.get(..KEY_HEAD_BYTES), index.get(INDEX_PREFIX..)) else {
        return Err(corrupt("a TTL index key is too short"));
    };
    Ok([head, user].concat().into())
}

/// The expiry in an index key.
fn expiry_of(index: &[u8]) -> Result<i64, KrishivError> {
    index
        .get(KEY_HEAD_BYTES + 1..)
        .and_then(|rest| rest.first_chunk::<8>())
        .map(|at_us| decode_ordered_i64(*at_us))
        .ok_or_else(|| corrupt("a TTL index key is too short"))
}

#[cfg(test)]
mod tests;
