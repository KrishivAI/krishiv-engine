// SPDX-License-Identifier: Apache-2.0
//! The byte layout of a stateful processor's state (T033 note §4).
//!
//! Every key is `[key group, u16 BE][slot, u16 BE][tag, u8]` and then, by tag:
//!
//! | Tag | Rest of the key | Value |
//! |---|---|---|
//! | `0x01` value | `[name][user key]` | flag, value |
//! | `0x02` list item | `[name][user key][index, u64 BE]` | flag, value |
//! | `0x03` list length | `[name][user key]` | length, u64 BE |
//! | `0x04` map entry | `[name][user key][map key]` | flag, value |
//! | `0x05` timer by key | `[user key][kind][ms, i64 LE]` | `0x00` |
//! | `0x06` timer by time | `[kind][ordered ms][user key]` | the encoded key row |
//! | `0x07` group state | `[user key]` | see [`GroupStateValue`] |
//! | `0x08` group timeout | `[ordered ms][user key]` | the encoded key row |
//! | `0x09` definition | the name of a state variable | see [`super::definitions`] |
//! | `0x0a` expiry | `[ordered ms][tag and rest of the key of a value, list item or map entry]` | `0x00` |
//! | `0x0b` modes | nothing | see [`super::definitions`] |
//!
//! `[name]` is `[length, u16 BE][bytes]` of the state variable. A name and not an assigned number, because two
//! tasks may define their variables in another order and a rescale puts their state together; and in front of the
//! user key, so that all of a variable's entries of a key group are one range. The user key is the
//! order-preserving key encoding, which is prefix-free for one list of key types.
//!
//! A timer by key has its time in little-endian bytes because only `listTimers` reads this index, and Spark lists
//! timers in that order: the byte order of the `UnsafeRow` its state store has as the key. Development builds before
//! 0.4.0 had big-endian bytes here; their checkpoints have no modes entry and are refused ([`super::definitions`]).
//!
//! The flag of a value is `0x00`, or `0x01` when it expires: `[expiry time in milliseconds, i64 BE]` then comes before
//! the value, and the expiry index has an entry at that time. In event time a value that was written before the first
//! watermark has the flag `0x04` and, in place of the expiry time, its time to live in milliseconds; its index entry is
//! at the lowest time, `i64::MIN`.
//!
//! No value carries a schema id ([`krishiv_state::ValueSchemaId`]): a variable has the schema its processor declares,
//! not the state's value schema, and every value starts with a flag or version byte of its own.

use bytes::Bytes;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_exec::rows::norm_key::{check_state_key_len, prefix_successor};
use krishiv_state::key::{KEY_HEAD_BYTES, decode_ordered_i64, encode_key, ordered_i64};
use krishiv_state::{KeyGroup, StateOperatorId, StateSlot};

use super::StateKey;

/// The name of the operator's state, before the key format suffix.
pub(super) const STATE_NAME: &str = "stateful-processor";

pub(super) const TAG_VALUE: u8 = 0x01;
pub(super) const TAG_LIST: u8 = 0x02;
pub(super) const TAG_LIST_LEN: u8 = 0x03;
pub(super) const TAG_MAP: u8 = 0x04;
const TAG_TIMER_BY_KEY: u8 = 0x05;
const TAG_TIMER_BY_TIME: u8 = 0x06;
const TAG_GROUP_STATE: u8 = 0x07;
const TAG_GROUP_TIMEOUT: u8 = 0x08;
const TAG_DEFINITION: u8 = 0x09;
const TAG_EXPIRY: u8 = 0x0a;
const TAG_MODES: u8 = 0x0b;

/// The first byte of a value without a time to live.
const FLAG_PLAIN: u8 = 0x00;
/// The first byte of a value with an expiry time.
const FLAG_EXPIRES: u8 = 0x01;
/// The first byte of a value whose time to live has not begun.
const FLAG_PENDING: u8 = 0x04;
/// The version of a group state value.
const GROUP_STATE_V1: u8 = 0x01;
/// "No timeout", as Spark's `GroupStateImpl.NO_TIMESTAMP`.
pub(super) const NO_TIMEOUT: i64 = -1;

/// An internal error.
pub(super) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// State that cannot be read back.
pub(super) fn corrupt(message: impl Into<String>) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

/// The key `[group][slot][tag][parts...]`, refused when it is longer than a state key may be.
fn key(layout: Layout, group: KeyGroup, tag: u8, parts: &[&[u8]]) -> Result<Bytes> {
    let mut user = Vec::with_capacity(1 + parts.iter().map(|part| part.len()).sum::<usize>());
    user.push(tag);
    for part in parts {
        user.extend_from_slice(part);
    }
    let key = encode_key(group, layout.slot, &user);
    check_state_key_len(key.len(), layout.operator.0, STATE_NAME)?;
    Ok(key)
}

/// The end (exclusive) of the keys that start with `prefix`.
pub(super) fn prefix_end(prefix: &[u8]) -> Result<Bytes> {
    prefix_successor(prefix)
        .map(Bytes::from)
        .ok_or_else(|| internal("a state key prefix has no successor"))
}

fn name_len(name: &str) -> Result<[u8; 2]> {
    u16::try_from(name.len())
        .map(u16::to_be_bytes)
        .map_err(|_| internal("the name of a state variable is longer than 65535 bytes"))
}

/// The keys of the operator's state.
#[derive(Debug, Clone, Copy)]
pub(super) struct Layout {
    pub(super) operator: StateOperatorId,
    pub(super) slot: StateSlot,
}

impl Layout {
    /// The key of a variable's entry; `suffix` is the list index or the map key.
    pub(super) fn variable(
        self,
        tag: u8,
        name: &str,
        key_of: &StateKey,
        suffix: &[u8],
    ) -> Result<Bytes> {
        key(
            self,
            key_of.group,
            tag,
            &[&name_len(name)?, name.as_bytes(), &key_of.user, suffix],
        )
    }

    /// The prefix of all entries of a variable in `group`.
    pub(super) fn variable_prefix(self, tag: u8, name: &str, group: KeyGroup) -> Result<Bytes> {
        key(self, group, tag, &[&name_len(name)?, name.as_bytes()])
    }

    /// The prefix of the definitions of the state variables in `group`.
    pub(super) fn definitions(self, group: KeyGroup) -> Result<Bytes> {
        self.definition(group, "")
    }

    /// The key of the definition of the state variable `name` in `group`.
    pub(super) fn definition(self, group: KeyGroup, name: &str) -> Result<Bytes> {
        key(self, group, TAG_DEFINITION, &[name.as_bytes()])
    }

    /// The key of the modes the state was written with, in `group`.
    pub(super) fn modes(self, group: KeyGroup) -> Result<Bytes> {
        key(self, group, TAG_MODES, &[])
    }

    /// The prefix of a key's timers.
    pub(super) fn timers_of_key(self, key_of: &StateKey, kind: u8) -> Result<Bytes> {
        key(
            self,
            key_of.group,
            TAG_TIMER_BY_KEY,
            &[&key_of.user, &[kind]],
        )
    }

    /// The key of a timer in the index by key.
    pub(super) fn timer_by_key(self, key_of: &StateKey, kind: u8, ms: i64) -> Result<Bytes> {
        key(
            self,
            key_of.group,
            TAG_TIMER_BY_KEY,
            &[&key_of.user, &[kind], &ms.to_le_bytes()],
        )
    }

    /// The key of a key's group state.
    pub(super) fn group_state(self, key_of: &StateKey) -> Result<Bytes> {
        key(self, key_of.group, TAG_GROUP_STATE, &[&key_of.user])
    }

    /// The key in `group` whose bytes after the key head are `rest`.
    pub(super) fn with_head(self, group: KeyGroup, rest: &[u8]) -> Bytes {
        encode_key(group, self.slot, rest)
    }

    /// The prefix of a time index in `group`.
    pub(super) fn time_prefix(self, index: TimeIndex, group: KeyGroup) -> Result<Bytes> {
        match index {
            TimeIndex::Timers(kind) => key(self, group, TAG_TIMER_BY_TIME, &[&[kind]]),
            TimeIndex::Timeouts => key(self, group, TAG_GROUP_TIMEOUT, &[]),
            TimeIndex::Expiries => key(self, group, TAG_EXPIRY, &[]),
        }
    }

    /// The first key of a time index in `group` at `ms`.
    pub(super) fn time_start(self, index: TimeIndex, group: KeyGroup, ms: i64) -> Result<Bytes> {
        self.time_entry(index, group, ms, &[])
    }

    /// The key of an entry of a time index.
    pub(super) fn time_entry(
        self,
        index: TimeIndex,
        group: KeyGroup,
        ms: i64,
        user: &[u8],
    ) -> Result<Bytes> {
        let ms = ordered_i64(ms);
        match index {
            TimeIndex::Timers(kind) => key(self, group, TAG_TIMER_BY_TIME, &[&[kind], &ms, user]),
            TimeIndex::Timeouts => key(self, group, TAG_GROUP_TIMEOUT, &[&ms, user]),
            TimeIndex::Expiries => key(self, group, TAG_EXPIRY, &[&ms, user]),
        }
    }
}

/// An index of the state by time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimeIndex {
    /// The timers of one time domain.
    Timers(u8),
    /// The timeouts of the group states.
    Timeouts,
    /// The expiry times of values. Their "user key" is the key of the value after its key head.
    Expiries,
}

impl TimeIndex {
    /// Splits a key of this index into its time and its user key.
    pub(super) fn split(self, key: &Bytes) -> Result<(i64, Bytes)> {
        let start = KEY_HEAD_BYTES + 1 + usize::from(matches!(self, Self::Timers(_)));
        let ms = fixed::<8>(key, start)?;
        Ok((decode_ordered_i64(ms), key.slice(start + 8..)))
    }
}

/// The `N` bytes of `bytes` at `start`.
fn fixed<const N: usize>(bytes: &[u8], start: usize) -> Result<[u8; N]> {
    bytes
        .get(start..start + N)
        .and_then(|part| part.try_into().ok())
        .ok_or_else(|| corrupt("a stateful processor's state entry is too short"))
}

/// The time at the end of a key of the timers by key.
pub(super) fn timer_ms(key: &[u8]) -> Result<i64> {
    let start = key
        .len()
        .checked_sub(8)
        .ok_or_else(|| corrupt("a timer's state key is too short"))?;
    fixed::<8>(key, start).map(i64::from_le_bytes)
}

/// When a stored value expires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Expiry {
    /// At this time in milliseconds.
    At(i64),
    /// So many milliseconds after the first watermark, which the query did not have when it wrote the value.
    Pending(i64),
}

impl Expiry {
    /// The time of the value's entry in the expiry index.
    pub(super) fn index_ms(self) -> i64 {
        match self {
            Self::At(ms) => ms,
            Self::Pending(_) => i64::MIN,
        }
    }
}

/// A stored value of a variable: the flag byte, the expiry when it has one, then the value.
pub(super) fn encode_value(value: &[u8], expiry: Option<Expiry>) -> Bytes {
    let mut out = Vec::with_capacity(1 + 8 + value.len());
    let (flag, ms) = match expiry {
        None => (FLAG_PLAIN, None),
        Some(Expiry::At(ms)) => (FLAG_EXPIRES, Some(ms)),
        Some(Expiry::Pending(ttl_ms)) => (FLAG_PENDING, Some(ttl_ms)),
    };
    out.push(flag);
    if let Some(ms) = ms {
        out.extend_from_slice(&ms.to_be_bytes());
    }
    out.extend_from_slice(value);
    out.into()
}

/// The value and the expiry of [`encode_value`].
pub(super) fn decode_value(stored: &Bytes) -> Result<(Bytes, Option<Expiry>)> {
    match stored.first() {
        Some(&FLAG_PLAIN) => Ok((stored.slice(1..), None)),
        Some(&flag @ (FLAG_EXPIRES | FLAG_PENDING)) => {
            let ms = i64::from_be_bytes(fixed::<8>(stored, 1)?);
            let expiry = if flag == FLAG_EXPIRES {
                Expiry::At(ms)
            } else {
                Expiry::Pending(ms)
            };
            Ok((stored.slice(9..), Some(expiry)))
        }
        Some(flag) => Err(corrupt(format!(
            "a state variable's value has the unknown flag {flag}"
        ))),
        None => Err(corrupt("a state variable's value is empty")),
    }
}

pub(super) fn decode_u64(stored: &[u8]) -> Result<u64> {
    if stored.len() == 8 {
        fixed::<8>(stored, 0).map(u64::from_be_bytes)
    } else {
        Err(corrupt("a list state's length is not 8 bytes"))
    }
}

/// The stored state of a group: `[version][timeout ms, i64 BE][has value][value]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GroupStateValue {
    pub(super) value: Option<Bytes>,
    pub(super) timeout_ms: i64,
}

impl GroupStateValue {
    pub(super) fn encode(&self) -> Bytes {
        let mut out = Vec::with_capacity(10 + self.value.as_ref().map_or(0, Bytes::len));
        out.push(GROUP_STATE_V1);
        out.extend_from_slice(&self.timeout_ms.to_be_bytes());
        out.push(u8::from(self.value.is_some()));
        if let Some(value) = &self.value {
            out.extend_from_slice(value);
        }
        out.into()
    }

    pub(super) fn decode(stored: &Bytes) -> Result<Self> {
        if stored.first() != Some(&GROUP_STATE_V1) {
            return Err(corrupt("a group state has an unknown version"));
        }
        let timeout_ms = i64::from_be_bytes(fixed::<8>(stored, 1)?);
        let value = match (stored.get(9), stored.len()) {
            (Some(0), 10) => None,
            (Some(1), _) => Some(stored.slice(10..)),
            _ => return Err(corrupt("a group state has an unknown layout")),
        };
        Ok(Self { value, timeout_ms })
    }
}
