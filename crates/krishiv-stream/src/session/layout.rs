// SPDX-License-Identifier: Apache-2.0
//! The stored form of a session, format version 1, and the window column it comes from.
//!
//! | namespace | key | value |
//! |---|---|---|
//! | `session` | key group (u16 BE), `norm v1` of the other grouping keys, start (`ordered_i64`) | no TTL (`0x00`), format version (`0x01`), end (i64 BE), the aggregate's state row (`encode_row`) |
//! | `session_expiry_index` | key group (u16 BE), end (`ordered_i64`), `norm v1`, start (`ordered_i64`) | no TTL (`0x00`), size class (u8) |
//!
//! The keys of one group sort by start, so one scan of the prefix reads its sessions in order. `norm v1` keys are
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
use krishiv_state::KeyGroup;
use krishiv_state::key::{decode_ordered_i64, encode_key, ordered_i64};

use crate::ivm_state::{NO_TTL, arrow_error, corrupt, internal};

/// The version of a session's value.
const FORMAT: u8 = 0x01;

/// The bytes in front of a session's state row.
const HEADER: usize = 10;

/// The bytes of a key group in a state key.
const GROUP: usize = 2;

/// The bytes the longer of the two keys, the index's, adds to a prefix.
pub(super) const INDEX_KEY_EXTRA: usize = 16;

/// The names of an operator's two state namespaces: the sessions, and the index of their ends. They do not depend on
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
    /// The session of a state entry.
    pub(super) fn read(key: Bytes, value: Bytes) -> Result<Self> {
        let start = (key.last_chunk::<8>())
            .filter(|_| key.len() >= GROUP + 8)
            .ok_or_else(|| corrupt(format!("a session key of {} bytes", key.len())))?;
        let bounds = Bounds {
            start: decode_ordered_i64(*start),
            end: end_of(&value)?,
        };
        if bounds.end <= bounds.start {
            return Err(corrupt("a stored session ends before it starts"));
        }
        Ok(Self { bounds, key, value })
    }
}

fn end_of(value: &[u8]) -> Result<i64> {
    match value {
        [NO_TTL, FORMAT, rest @ ..] => rest.first_chunk::<8>().map(|end| i64::from_be_bytes(*end)),
        _ => None,
    }
    .ok_or_else(|| corrupt("a session has an unknown header"))
}

/// The state row in a session's value.
pub(super) fn state_row(value: &[u8]) -> Result<&[u8]> {
    end_of(value)?;
    value
        .get(HEADER..)
        .ok_or_else(|| corrupt("a session has no state row"))
}

/// The value of a session that ends at `end`, for the state row to follow.
pub(super) fn value_header(end: i64) -> Vec<u8> {
    let mut value = Vec::with_capacity(HEADER + 32);
    value.extend([NO_TTL, FORMAT]);
    value.extend(end.to_be_bytes());
    value
}

/// The key of the session that starts at `start`; `prefix` is the key group and the grouping keys.
pub(super) fn session_key(prefix: &[u8], start: i64) -> Bytes {
    [prefix, &ordered_i64(start)].concat().into()
}

/// The index key of a session.
pub(super) fn index_key(prefix: &[u8], bounds: Bounds) -> Bytes {
    let (group, norm) = prefix.split_at(GROUP.min(prefix.len()));
    let end = ordered_i64(bounds.end);
    [group, &end, norm, &ordered_i64(bounds.start)]
        .concat()
        .into()
}

/// What the index keys of `group`'s sessions that end at `end` start with. Every earlier end sorts before it.
pub(super) fn closed_prefix(group: KeyGroup, end: i64) -> Bytes {
    encode_key(group, &ordered_i64(end))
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
    Bytes::copy_from_slice(&[NO_TTL, size_class(len)])
}

/// The most bytes that the value of an index entry's session has.
pub(super) fn indexed_size(value: &[u8]) -> Result<usize> {
    match value {
        [NO_TTL, class @ ..=MAX_CLASS] => 1_usize.checked_shl(u32::from(*class)),
        _ => None,
    }
    .ok_or_else(|| corrupt("a session index entry has an unknown value"))
}

/// The key of the session an index key names, and the session's end.
pub(super) fn indexed_session(key: &[u8]) -> Result<(Bytes, i64)> {
    let parts = key.split_at_checked(GROUP).and_then(|(group, rest)| {
        let (end, session) = rest.split_first_chunk::<8>()?;
        (session.len() >= 8).then_some((group, end, session))
    });
    let (group, end, session) =
        parts.ok_or_else(|| corrupt(format!("a session index key of {} bytes", key.len())))?;
    Ok(([group, session].concat().into(), decode_ordered_i64(*end)))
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
