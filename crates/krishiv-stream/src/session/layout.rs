// SPDX-License-Identifier: Apache-2.0
//! The stored form of a session, format version 1, and the window column it comes from.
//!
//! | state | key | value |
//! |---|---|---|
//! | `session` | key group (u16 BE), slot (u16 BE), `norm v1` of the other grouping keys, start (`ordered_i64`) | no TTL (`0x00`), value schema id (u16 BE), format version (`0x01`), end (i64 BE), the aggregate's state row (`encode_row`) |
//! | `session_expiry_index` | key group (u16 BE), slot (u16 BE), end (`ordered_i64`), `norm v1`, start (`ordered_i64`) | no TTL (`0x00`), size class (u8) |
//!
//! Both states are in the one instance of the operator, each in its own slot. The index depends on no schema and has
//! no schema id. The keys of one group sort by start, so one scan of the prefix reads its sessions in order. `norm v1` keys are
//! prefix-free: no key of another group is inside that scan. The end is in front of the state row, so two sessions
//! can be compared without decoding it. The index sorts by end: what a watermark closes is one range a key group.
//! The size class `c` says that the session's value has at most `2^c` bytes, and more than half of that: a barrier
//! reserves the memory for a session before it reads it. An entry is written again when the class changes.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, PrimitiveArray, StructArray};
use arrow_schema::{DataType as ArrowType, TimeUnit};
use bytes::Bytes;
use krishiv_exec::Result;
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_state::key::{KEY_HEAD_BYTES, decode_ordered_i64, encode_key, ordered_i64};
use krishiv_state::{KeyGroup, StateSlot};

use crate::ivm_state::{arrow_error, corrupt, internal};
use crate::state_layout::StatePlace;

/// The version of a session's value.
const FORMAT: u8 = 0x01;

/// The bytes of a key group in a state key; the slot follows.
const GROUP: usize = 2;

/// The first byte of an index value: it never expires.
const INDEX_FLAG: u8 = 0x00;

/// The bytes the longer of the two keys, the index's, adds to a prefix.
pub(super) const INDEX_KEY_EXTRA: usize = 16;

/// The names of an operator's two states: the sessions, and the index of their ends. They do not depend on
/// the output mode or the watermark.
pub(crate) fn session_state_names(encoder: &NormKeyEncoder) -> [String; 2] {
    ["session", "session_expiry_index"].map(|base| encoder.state_name(base))
}

/// The range of a session in microseconds, its end excluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Bounds {
    pub(super) start: i64,
    pub(super) end: i64,
}

/// A session read from the state.
#[derive(Debug, Clone)]
pub(super) struct Stored {
    pub(super) bounds: Bounds,
    pub(super) key: Bytes,
    pub(super) value: Bytes,
}

impl Stored {
    /// The session of an entry of the sessions' state, which is at `place`.
    pub(super) fn read(place: StatePlace, key: Bytes, value: Bytes) -> Result<Self> {
        let start = (key.last_chunk::<8>())
            .filter(|_| key.len() >= KEY_HEAD_BYTES + 8)
            .ok_or_else(|| corrupt(format!("a session key of {} bytes", key.len())))?;
        let bounds = Bounds {
            start: decode_ordered_i64(*start),
            end: parts_of(place, &value)?.0,
        };
        if bounds.end <= bounds.start {
            return Err(corrupt("a stored session ends before it starts"));
        }
        Ok(Self { bounds, key, value })
    }
}

/// The end and the state row in a session's value.
fn parts_of(place: StatePlace, value: &[u8]) -> Result<(i64, &[u8])> {
    match place.read_value(value)? {
        [FORMAT, rest @ ..] => rest.split_first_chunk::<8>(),
        _ => None,
    }
    .map(|(end, row)| (i64::from_be_bytes(*end), row))
    .ok_or_else(|| corrupt("a session has an unknown header"))
}

/// The state row in a session's value.
pub(super) fn state_row(place: StatePlace, value: &[u8]) -> Result<&[u8]> {
    Ok(parts_of(place, value)?.1)
}

/// The value of a session that ends at `end`, for the state row to follow.
pub(super) fn value_header(place: StatePlace, end: i64) -> Vec<u8> {
    let mut value = Vec::from(place.start_value(9 + 32));
    value.push(FORMAT);
    value.extend(end.to_be_bytes());
    value
}

/// The key of the session that starts at `start`; `prefix` is the key group, the sessions' slot and the grouping
/// keys.
pub(super) fn session_key(prefix: &[u8], start: i64) -> Bytes {
    [prefix, &ordered_i64(start)].concat().into()
}

/// The key of a session in the index, whose slot is `index`; `prefix` is that of [`session_key`].
pub(super) fn index_key(index: StateSlot, prefix: &[u8], bounds: Bounds) -> Bytes {
    let (head, norm) = prefix.split_at(KEY_HEAD_BYTES.min(prefix.len()));
    let (group, _) = head.split_at(GROUP.min(head.len()));
    let end = ordered_i64(bounds.end);
    [
        group,
        &index.0.to_be_bytes(),
        &end,
        norm,
        &ordered_i64(bounds.start),
    ]
    .concat()
    .into()
}

/// What the index keys of `group`'s sessions that end at `end` start with. Every earlier end sorts before it.
pub(super) fn closed_prefix(group: KeyGroup, index: StateSlot, end: i64) -> Bytes {
    encode_key(group, index, &ordered_i64(end))
}

/// The largest size class, a TiB: far above any value, so that a damaged entry is not taken for a huge session.
const MAX_CLASS: u8 = 40;

/// The smallest `c` such that a value of `len` bytes has at most `2^c`.
pub(super) fn size_class(len: usize) -> u8 {
    let bits = usize::BITS - len.saturating_sub(1).leading_zeros();
    u8::try_from(bits).unwrap_or(u8::MAX)
}

/// The value of the index entry of a session whose value has `len` bytes.
pub(super) fn index_value(len: usize) -> Bytes {
    Bytes::copy_from_slice(&[INDEX_FLAG, size_class(len)])
}

/// The most bytes that the value of an index entry's session has.
pub(super) fn indexed_size(value: &[u8]) -> Result<usize> {
    match value {
        [INDEX_FLAG, class @ ..=MAX_CLASS] => 1_usize.checked_shl(u32::from(*class)),
        _ => None,
    }
    .ok_or_else(|| corrupt("a session index entry has an unknown value"))
}

/// The key, in the slot `sessions`, of the session an index key names, and the session's end.
pub(super) fn indexed_session(sessions: StateSlot, key: &[u8]) -> Result<(Bytes, i64)> {
    let parts = key
        .split_at_checked(KEY_HEAD_BYTES)
        .and_then(|(head, rest)| {
            let group = head.get(..GROUP)?;
            let (end, session) = rest.split_first_chunk::<8>()?;
            (session.len() >= 8).then_some((group, end, session))
        });
    let (group, end, session) =
        parts.ok_or_else(|| corrupt(format!("a session index key of {} bytes", key.len())))?;
    let key = [group, &sessions.0.to_be_bytes(), session].concat();
    Ok((key.into(), decode_ordered_i64(*end)))
}

/// Whether `data_type` is a window: a struct of two microsecond timestamps.
pub(super) fn is_window(data_type: &ArrowType) -> bool {
    let ArrowType::Struct(fields) = data_type else {
        return false;
    };
    fields.len() == 2
        && (fields.iter()).all(|field| {
            matches!(
                field.data_type(),
                ArrowType::Timestamp(TimeUnit::Microsecond, _)
            )
        })
}

/// The range of each row of a window column; `None` where the window or one of its ends is NULL.
pub(super) fn read_bounds(column: &ArrayRef) -> Result<Vec<Option<Bounds>>> {
    let window = (column.as_struct_opt()).ok_or_else(|| not_a_window(column.data_type()))?;
    let [start, end] = window.columns() else {
        return Err(not_a_window(column.data_type()));
    };
    let (Some(start), Some(end)) = (
        start.as_primitive_opt::<TimestampMicrosecondType>(),
        end.as_primitive_opt::<TimestampMicrosecondType>(),
    ) else {
        return Err(not_a_window(column.data_type()));
    };
    Ok(start
        .iter()
        .zip(end)
        .enumerate()
        .map(|(row, (start, end))| {
            let bounds = Bounds {
                start: start?,
                end: end?,
            };
            window.is_valid(row).then_some(bounds)
        })
        .collect())
}

/// A window column of `data_type` with the ranges `bounds`.
pub(super) fn window_column(
    data_type: &ArrowType,
    bounds: impl Iterator<Item = Bounds> + Clone,
) -> Result<ArrayRef> {
    let ArrowType::Struct(fields) = data_type else {
        return Err(not_a_window(data_type));
    };
    let starts: PrimitiveArray<TimestampMicrosecondType> =
        PrimitiveArray::from_iter_values(bounds.clone().map(|bounds| bounds.start));
    let ends = PrimitiveArray::from_iter_values(bounds.map(|bounds| bounds.end));
    let columns = fields
        .iter()
        .zip([starts, ends])
        .map(|(field, times)| match field.data_type() {
            ArrowType::Timestamp(TimeUnit::Microsecond, zone) => {
                Ok(Arc::new(times.with_timezone_opt(zone.clone())) as ArrayRef)
            }
            _ => Err(not_a_window(data_type)),
        })
        .collect::<Result<Vec<_>>>()?;
    let window = StructArray::try_new(fields.clone(), columns, None);
    Ok(Arc::new(window.map_err(|e| arrow_error(&e))?))
}

fn not_a_window(data_type: &ArrowType) -> krishiv_common::error::KrishivError {
    internal(format!(
        "the session of a stream aggregate is a {data_type}"
    ))
}
