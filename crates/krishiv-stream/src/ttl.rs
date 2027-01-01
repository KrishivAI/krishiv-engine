// SPDX-License-Identifier: Apache-2.0
//! State TTL (S14): the expiry stamp of a state value, the expiry index over it, the read filter
//! and the sweep, over any [`StateHandle`].
//!
//! Keys of a state that can have a TTL carry a tag after the key group and the slot, TTL on or off:
//!
//! - element: `(group, slot, 0x00, user key)` -> header, schema id and payload;
//! - expiry index: `(group, slot, 0x01, index_at_us, user key)` -> empty;
//! - group note: `(group, slot, 0x02)` -> the swept bound, or the clock of a TTL that was turned off.
//!
//! The value header is a flag byte: `0x00` (no stamp), `0x01` and the expiry, or `0x03`, the expiry
//! and the index position when the two differ. Everything here is decided by the `now` the caller
//! passes (the epoch's recorded batch timestamp or its eviction watermark), so a replayed epoch
//! expires the same entries.

pub(crate) mod buffered;
mod check;
pub(crate) mod key_first;
mod plan;

use std::ops::Range;

use bytes::{BufMut as _, Bytes, BytesMut};
use futures::stream::StreamExt as _;
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivStateTtlClockChanged,
};
use krishiv_state::key::{KEY_HEAD_BYTES, encode_key, ordered_i64};
use krishiv_state::{
    KeyGroup, KeyRef, SCHEMA_ID_BYTES, StateHandle, StateSlot, put_schema_id, take_schema_id,
};
use krishiv_types::stream::{EpochContext, EpochId};

pub use buffered::TtlStart;
pub use check::TtlQuery;
pub use key_first::KeyFirstTtl;
pub use plan::{QueryTtl, StateBound, TtlOperator, add_ttl_feature};

use crate::state_layout::StatePlace;

const ELEMENT: u8 = 0;
const INDEX: u8 = 1;
const NOTE: u8 = 2;

const UNSTAMPED: u8 = 0;
const STAMPED: u8 = 1;
const STAMPED_MOVED: u8 = 3;

const NOTE_SWEPT: u8 = 1;
const NOTE_OFF: u8 = 2;

/// Bytes of an index key before the user key: key group, slot, tag, position.
const INDEX_PREFIX: usize = KEY_HEAD_BYTES + 9;

/// Bytes of an element key before the user key: key group, slot, tag.
const ELEMENT_PREFIX: usize = KEY_HEAD_BYTES + 1;

/// No sweep has run (or none is known of) in a key group.
const NEVER: i64 = i64::MIN;

/// Entries read before they are changed: the committed view cannot be read and written at once.
const CHUNK: usize = 4096;

/// What a TTL is measured with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TtlClock {
    /// Event time: `now` is the eviction watermark, a value's age counts from the newest event time
    /// of the rows that wrote its key.
    Event,
    /// Processing time: `now` and the age both count from the epoch's recorded batch timestamp.
    Processing,
}

impl TtlClock {
    /// The clock's name, as `krishiv.stream.stateTtl.clock` and the manifest spell it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Event => "event",
            Self::Processing => "processing",
        }
    }

    /// The clock of a name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::Event, Self::Processing]
            .into_iter()
            .find(|c| c.name() == name)
    }

    const fn tag(self) -> u8 {
        match self {
            Self::Event => 0,
            Self::Processing => 1,
        }
    }

    const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Event),
            1 => Some(Self::Processing),
            _ => None,
        }
    }

    /// The clock's `now` in an epoch.
    #[must_use]
    pub const fn now_us(self, epoch: &EpochContext) -> i64 {
        match self {
            Self::Event => epoch.watermark.for_eviction_us,
            Self::Processing => epoch.batch_timestamp_us,
        }
    }
}

/// How long an operator keeps a state value after it was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StateTtl {
    /// The age at which a value expires, in microseconds; above zero. Applied in whole
    /// milliseconds, as Spark's TTL.
    pub duration_us: i64,
    /// The clock the age is measured with.
    pub clock: TtlClock,
}

impl StateTtl {
    /// When a value whose age counts from `base_us` expires.
    const fn expires_at(self, base_us: i64) -> i64 {
        base_us.saturating_add(self.duration_us - self.duration_us % 1000)
    }
}

/// A value's expiry and where its index key is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    expires_at_us: i64,
    index_at_us: i64,
}

/// A state value as read, expired or not. [`TtlState::live`] gives the payload the operator may
/// use; [`TtlState::write`] and [`TtlState::remove`] need the whole entry, to drop its index key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredValue {
    stamp: Option<Stamp>,
    payload: Bytes,
}

impl StoredValue {
    /// Reads the bytes of an element entry of the state at `place`.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` when the header is not one this build writes, or the
    /// schema id is not the state's.
    pub fn decode(place: StatePlace, bytes: &Bytes) -> Result<Self, KrishivError> {
        let stamp = match bytes.first() {
            Some(&UNSTAMPED) => None,
            Some(&STAMPED) => {
                let at = plain_i64(bytes, 1)?;
                Some(Stamp {
                    expires_at_us: at,
                    index_at_us: at,
                })
            }
            Some(&STAMPED_MOVED) => Some(Stamp {
                expires_at_us: plain_i64(bytes, 1)?,
                index_at_us: plain_i64(bytes, 9)?,
            }),
            _ => return Err(corrupt("a state value has an unknown TTL header")),
        };
        let header = match bytes.first() {
            Some(&STAMPED) => 9,
            Some(&STAMPED_MOVED) => 17,
            _ => 1,
        };
        take_schema_id(
            bytes.get(header..).unwrap_or_default(),
            &[place.value_schema],
        )?;
        Ok(Self {
            stamp,
            payload: bytes.slice(header + SCHEMA_ID_BYTES..),
        })
    }
}

/// The TTL of one operator's state over the key groups of its handle.
///
/// The handle's reads show committed epochs only, so within an epoch [`TtlState::sweep`] runs
/// before the operator writes the epoch's changed entries: a rewrite of an entry the sweep removed
/// is then the later write and stays.
///
/// It belongs to the handle it was opened on. [`TtlState::sweep`] moves its bound before the epoch
/// commits, so once an epoch's writes are dropped, or a sweep failed, open it again: the committed
/// notes give the bound back. Kept in use, it would skip the entries that sweep was to remove; they
/// still read as expired, but stay in the store until the next start.
#[derive(Debug)]
pub struct TtlState {
    place: StatePlace,
    ttl: Option<StateTtl>,
    groups: Range<u32>,
    /// Per key group, the time through which its index is swept. The stored value may be older (an
    /// epoch that removes nothing writes nothing): that only widens the next scan.
    swept: Vec<i64>,
    /// The committed epoch [`TtlState::open`] rebuilt the index at. The rebuilt keys are not
    /// readable until a later epoch commits, so no sweep moves its bound past them before that.
    reindexed_at: Option<EpochId>,
}

impl TtlState {
    /// The TTL of the state at `place` in the operator's `handle`, which owns `groups`, with the TTL of this start and the
    /// one the checkpoint was written with (`previous`; `None` for a new query or no TTL). `at` is
    /// the last committed epoch.
    ///
    /// Turning the TTL off drops the expiry index and leaves the values, which then never expire.
    /// Turning it on again rebuilds the index of the values still stamped by the same clock; stamps
    /// of the other clock are taken off, and those values expire only once written again.
    ///
    /// # Errors
    /// `KRISHIV_STATE_TTL_CLOCK_CHANGED` when both TTLs are set with different clocks, otherwise
    /// what the handle's reads return.
    pub async fn open(
        handle: &mut dyn StateHandle,
        place: StatePlace,
        groups: Range<u32>,
        ttl: Option<StateTtl>,
        previous: Option<StateTtl>,
        at: EpochId,
    ) -> Result<Self, KrishivError> {
        if let (Some(new), Some(old)) = (ttl, previous)
            && new.clock != old.clock
        {
            return Err(KrishivStateTtlClockChanged {
                previous: old.clock.name().to_owned(),
                current: new.clock.name().to_owned(),
            }
            .into());
        }
        let slot = place.slot;
        let mut state = Self {
            place,
            ttl,
            swept: vec![NEVER; groups.len()],
            groups,
            reindexed_at: None,
        };
        let owned = state.key_groups()?;
        let keys: Vec<Bytes> = owned
            .iter()
            .map(|&g| encode_key(g, slot, &[NOTE]))
            .collect();
        let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
        let notes = handle.multi_get(&refs, at).await?;
        for (i, (&group, note)) in owned.iter().zip(&notes).enumerate() {
            match note.as_deref() {
                None => {}
                Some([NOTE_SWEPT, bound @ ..]) => {
                    let bound = <[u8; 8]>::try_from(bound)
                        .map_err(|_| corrupt("a TTL note has a wrong length"))?;
                    if let Some(swept) = state.swept.get_mut(i) {
                        *swept = i64::from_be_bytes(bound);
                    }
                }
                Some(&[NOTE_OFF, tag]) => {
                    let clock = TtlClock::from_tag(tag)
                        .ok_or_else(|| corrupt("a TTL note names an unknown clock"))?;
                    if let Some(new) = ttl {
                        reindex(handle, place, group, new.clock == clock, at).await?;
                        handle.delete(encode_key(group, slot, &[NOTE]));
                        state.reindexed_at = Some(at);
                    }
                }
                Some(_) => return Err(corrupt("a TTL note has an unknown kind")),
            }
            if let (None, Some(old)) = (ttl, previous) {
                handle.delete_range(
                    KeyRef(&encode_key(group, slot, &[INDEX])),
                    KeyRef(&encode_key(group, slot, &[NOTE])),
                );
                handle.put(
                    encode_key(group, slot, &[NOTE]),
                    Bytes::copy_from_slice(&[NOTE_OFF, old.clock.tag()]),
                );
            }
        }
        Ok(state)
    }

    /// The TTL in force.
    #[must_use]
    pub const fn ttl(&self) -> Option<StateTtl> {
        self.ttl
    }

    /// The state key of `user` in `group`.
    #[must_use]
    pub fn key(&self, group: KeyGroup, user: &[u8]) -> Bytes {
        element_key(group, self.place.slot, user)
    }

    /// The payload of `stored`, unless it has expired at `now_us`.
    #[must_use]
    pub fn live<'a>(&self, stored: &'a StoredValue, now_us: i64) -> Option<&'a Bytes> {
        match (self.ttl, stored.stamp) {
            (Some(_), Some(stamp)) if stamp.expires_at_us <= now_us => None,
            _ => Some(&stored.payload),
        }
    }

    /// Writes `payload` for `user`, replacing `old` (the entry as read, expired or not), and
    /// returns whether it is kept: a value already expired at `now_us` is not stored, and what it
    /// would have replaced is removed. `base_us` is where the value's age counts from: the newest
    /// event time of the rows written, or the batch timestamp. An event-time expiry never moves
    /// back while the old value is live.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `group` is not one of this state's.
    #[expect(
        clippy::too_many_arguments,
        reason = "the entry (group, key, old, new) and the two times are all distinct inputs"
    )]
    pub fn write(
        &self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        user: &[u8],
        old: Option<&StoredValue>,
        payload: &[u8],
        base_us: i64,
        now_us: i64,
    ) -> Result<bool, KrishivError> {
        let index = self.group_index(group)?;
        let slot = self.place.slot;
        let Some(ttl) = self.ttl else {
            handle.put(
                self.key(group, user),
                encode_value(self.place, None, payload),
            );
            return Ok(true);
        };
        let mut expires_at_us = ttl.expires_at(base_us);
        if ttl.clock == TtlClock::Event
            && let Some(stamp) = old.and_then(|o| o.stamp)
            && stamp.expires_at_us > now_us
        {
            expires_at_us = expires_at_us.max(stamp.expires_at_us);
        }
        if expires_at_us <= now_us {
            if old.is_some() {
                self.remove(handle, group, user, old);
            }
            return Ok(false);
        }
        // The sweep never looks at or below its bound again, so an entry that expires there (its
        // clock stepped back) is indexed just above it.
        let swept = self.swept.get(index).copied().unwrap_or(NEVER);
        let stamp = Stamp {
            expires_at_us,
            index_at_us: expires_at_us.max(swept.saturating_add(1)),
        };
        let old_at = old.and_then(|o| o.stamp).map(|s| s.index_at_us);
        if old_at != Some(stamp.index_at_us) {
            if let Some(at) = old_at {
                handle.delete(index_key(group, slot, at, user));
            }
            handle.put(
                index_key(group, slot, stamp.index_at_us, user),
                Bytes::new(),
            );
        }
        handle.put(
            self.key(group, user),
            encode_value(self.place, Some(stamp), payload),
        );
        Ok(true)
    }

    /// Removes `user`, whose entry as read is `old`.
    pub fn remove(
        &self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        user: &[u8],
        old: Option<&StoredValue>,
    ) {
        handle.delete(self.key(group, user));
        if self.ttl.is_some()
            && let Some(stamp) = old.and_then(|o| o.stamp)
        {
            handle.delete(index_key(group, self.place.slot, stamp.index_at_us, user));
        }
    }

    /// Removes every committed entry that has expired at `now_us` and returns how many
    /// (`numValuesRemovedDueToTTLExpiry`). Runs at the epoch's barrier, before the epoch's writes.
    /// `at` is the last committed epoch. After a start that rebuilt the index it removes nothing
    /// until the rebuilt index is committed; the read filter hides the expired values meanwhile.
    ///
    /// # Errors
    /// What the handle's reads and flushes return, or `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` for
    /// an index key this build does not write.
    pub async fn sweep(
        &mut self,
        handle: &mut dyn StateHandle,
        now_us: i64,
        at: EpochId,
    ) -> Result<u64, KrishivError> {
        if self.ttl.is_none() || self.reindexed_at == Some(at) {
            return Ok(0);
        }
        let slot = self.place.slot;
        let mut removed = 0;
        for (i, group) in self.key_groups()?.into_iter().enumerate() {
            let Some(swept) = self.swept.get_mut(i) else {
                continue;
            };
            if now_us <= *swept {
                continue;
            }
            let from = index_key(group, slot, swept.saturating_add(1), &[]);
            let to = match now_us.checked_add(1) {
                Some(end) => index_key(group, slot, end, &[]),
                None => encode_key(group, slot, &[NOTE]),
            };
            let in_group = sweep_group(handle, slot, group, from, &to, at).await?;
            *swept = now_us;
            if in_group > 0 {
                let mut note = BytesMut::with_capacity(9);
                note.put_u8(NOTE_SWEPT);
                note.put_i64(now_us);
                handle.put(encode_key(group, slot, &[NOTE]), note.freeze());
                removed += in_group;
            }
        }
        Ok(removed)
    }

    fn key_groups(&self) -> Result<Vec<KeyGroup>, KrishivError> {
        self.groups
            .clone()
            .map(|g| KeyGroup::new(g).ok_or_else(|| internal(format!("{g} is not a key group"))))
            .collect()
    }

    fn group_index(&self, group: KeyGroup) -> Result<usize, KrishivError> {
        let g = u32::from(group.get());
        if self.groups.contains(&g) {
            Ok((g - self.groups.start) as usize)
        } else {
            Err(internal(format!(
                "state TTL write to key group {g}, outside {:?}",
                self.groups
            )))
        }
    }
}

/// Deletes the entries of the index keys in `[from, to)` of `group`, and the index keys.
async fn sweep_group(
    handle: &mut dyn StateHandle,
    slot: StateSlot,
    group: KeyGroup,
    mut from: Bytes,
    to: &Bytes,
    at: EpochId,
) -> Result<u64, KrishivError> {
    let mut removed = 0;
    loop {
        let chunk = read_chunk(handle, &from, to, at).await?;
        let full = chunk.len() == CHUNK;
        if let Some((last, _)) = chunk.last() {
            from = after(last);
        }
        for (key, _) in chunk {
            let user = key
                .get(INDEX_PREFIX..)
                .ok_or_else(|| corrupt("a TTL index key is too short"))?;
            handle.delete(element_key(group, slot, user));
            handle.delete(key);
            removed += 1;
        }
        if !full {
            return Ok(removed);
        }
        handle.flush().await?;
    }
}

/// The TTL is on again after an off period, which left stamped values without index keys: writes
/// the keys back (`keep`, same clock) or takes the stamps off (the other clock).
async fn reindex(
    handle: &mut dyn StateHandle,
    place: StatePlace,
    group: KeyGroup,
    keep: bool,
    at: EpochId,
) -> Result<(), KrishivError> {
    let slot = place.slot;
    let mut from = encode_key(group, slot, &[ELEMENT]);
    let to = encode_key(group, slot, &[INDEX]);
    loop {
        let chunk = read_chunk(handle, &from, &to, at).await?;
        let full = chunk.len() == CHUNK;
        if let Some((last, _)) = chunk.last() {
            from = after(last);
        }
        for (key, value) in chunk {
            let stored = StoredValue::decode(place, &value)?;
            let Some(stamp) = stored.stamp else {
                continue;
            };
            if keep {
                let user = key.get(ELEMENT_PREFIX..).unwrap_or_default();
                handle.put(
                    index_key(group, slot, stamp.index_at_us, user),
                    Bytes::new(),
                );
            } else {
                handle.put(key, encode_value(place, None, &stored.payload));
            }
        }
        if !full {
            return Ok(());
        }
        handle.flush().await?;
    }
}

/// The first [`CHUNK`] committed entries of `[from, to)`. `handle` is `&mut` only so that the
/// future is `Send`: a handle is not `Sync`.
async fn read_chunk(
    handle: &mut dyn StateHandle,
    from: &Bytes,
    to: &Bytes,
    at: EpochId,
) -> Result<Vec<(Bytes, Bytes)>, KrishivError> {
    let mut entries = handle.scan_range(KeyRef(from), KeyRef(to), at).take(CHUNK);
    let mut chunk = Vec::new();
    while let Some(entry) = entries.next().await {
        chunk.push(entry?);
    }
    Ok(chunk)
}

/// The smallest key above `key`.
fn after(key: &[u8]) -> Bytes {
    let mut next = BytesMut::with_capacity(key.len() + 1);
    next.put_slice(key);
    next.put_u8(0);
    next.freeze()
}

fn element_key(group: KeyGroup, slot: StateSlot, user: &[u8]) -> Bytes {
    let mut key = BytesMut::with_capacity(ELEMENT_PREFIX + user.len());
    key.put_u16(group.get());
    key.put_u16(slot.0);
    key.put_u8(ELEMENT);
    key.put_slice(user);
    key.freeze()
}

fn index_key(group: KeyGroup, slot: StateSlot, at_us: i64, user: &[u8]) -> Bytes {
    let mut key = BytesMut::with_capacity(INDEX_PREFIX + user.len());
    key.put_u16(group.get());
    key.put_u16(slot.0);
    key.put_u8(INDEX);
    key.put_slice(&ordered_i64(at_us));
    key.put_slice(user);
    key.freeze()
}

fn encode_value(place: StatePlace, stamp: Option<Stamp>, payload: &[u8]) -> Bytes {
    let mut value = BytesMut::with_capacity(17 + SCHEMA_ID_BYTES + payload.len());
    match stamp {
        None => value.put_u8(UNSTAMPED),
        Some(s) if s.expires_at_us == s.index_at_us => {
            value.put_u8(STAMPED);
            value.put_i64(s.expires_at_us);
        }
        Some(s) => {
            value.put_u8(STAMPED_MOVED);
            value.put_i64(s.expires_at_us);
            value.put_i64(s.index_at_us);
        }
    }
    put_schema_id(place.value_schema, &mut value);
    value.put_slice(payload);
    value.freeze()
}

fn plain_i64(bytes: &[u8], from: usize) -> Result<i64, KrishivError> {
    bytes
        .get(from..)
        .and_then(|b| b.first_chunk::<8>())
        .map(|b| i64::from_be_bytes(*b))
        .ok_or_else(|| corrupt("a state value's TTL header is cut short"))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn corrupt(why: &str) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(why.to_owned()))
}

#[cfg(test)]
mod tests;
