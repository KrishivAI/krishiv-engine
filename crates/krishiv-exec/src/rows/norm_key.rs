// SPDX-License-Identifier: Apache-2.0
//! `norm v1`: the normalized lookup prefix of an IVM state key, and its key group (0.4 M1 design §3, r7 O1/O2).
//!
//! An IVM state key is `key_group u16 BE ‖ norm(key) ‖ …` (often followed by the exact row as
//! [`RowValue v1`](super::row_value)). Both parts are computed over the **normalized** key columns:
//!
//! 1. a string leaf becomes its collation key bytes (`UTF8_BINARY`: the bytes themselves), inside structs, arrays
//!    and maps too ([`krishiv_kernels::string::collation_key`]);
//! 2. every float, nested ones included, is normalized as Spark's `NormalizeFloatingNumbers`: `-0.0` becomes `0.0`
//!    and every NaN the canonical NaN.
//!
//! The key group is the exchange's routing function unchanged, `key_group(hash_columns(normalized columns))`
//! (`H_kg`, [`krishiv_kernels::hash::routing`]); `norm()` bytes are never hashed.
//!
//! `norm v1` is Krishiv's own persisted byte format (no arrow-row: its bytes compare only within one
//! `RowConverter` and have changed across releases). Each value is a sentinel, `0x00` NULL or `0x01` valid, then
//! for a valid value:
//!
//! ```text
//! boolean                    1 byte, 0 or 1
//! tinyint..bigint, date, timestamps, time, intervals
//!                            the value's own width, big-endian, sign bit flipped
//! decimal                    the unscaled value as i128, 16 bytes always, big-endian, sign flipped (a 256-bit
//!                            carrier is refused: Spark's precision ends at 38)
//! calendar interval          months i32, days i32, microseconds i64, each as above
//! float, double              the normalized bits, big-endian; sign bit flipped if positive, all bits if negative
//! string, binary             the bytes with each 0x00 written 0x00 0xFF, then the terminator 0x00 0x01
//! struct                     each field's encoding in order
//! array                      per element 0x01 ‖ the element's encoding, then 0x00
//! map                        per entry, sorted by the key's encoding: 0x01 ‖ key ‖ value, then 0x00
//! ```
//!
//! The struct, array, map, time and calendar interval codes hold the keys `H_kg` version 2 routes. A build that
//! knows only version 1 refuses such a view first (`unroutable_key_type`), so `norm v1` is unchanged by them.
//!
//! A key of no columns (a global aggregate's `()`) is the empty byte string, in key group
//! [`EMPTY_KEY_GROUP`] = `key_group(FOLD_INIT)` = 579 (r8 F4), where the stream exchange routes such rows.
//!
//! Every code is prefix-free, so a concatenation is too: no key's bytes are a prefix of another key's (`'a'` is
//! not a prefix of `'ab'`, `''` = `01 00 01` differs from NULL = `00`), and byte order is the ascending,
//! nulls-first order of the values. All entries of one key are the range `[norm(key), succ(norm(key)))`
//! ([`prefix_successor`]).
//!
//! **Versioning.** These bytes and the key-group function are [`KEY_FORMAT`] 1, part of the state namespace. Any
//! change to them is a new `KEY_FORMAT`: a build then finds no state under the old one and refreshes in full with
//! reason `missing_operator_state` (ADR 0026: the reader refuses, it never misreads). The exact-byte goldens in
//! `norm_key/tests.rs` are the tripwire: **a failing golden means a new `KEY_FORMAT`, never a re-blessed golden.**
//! A collated string's bytes are its collation key, from ICU data a dependency bump can change for strings no
//! golden holds, so a state whose key holds a collation other than `UTF8_BINARY` also carries [`COLLATION_DATA`]
//! in its name ([`state_name`]: `agg.k1`, `agg.k1.c1`; r8 F1, F3). A build that changes either opens other
//! names than the manifest lists, and the refresher refuses the old root before any state is opened.
//!
//! A state key is at most [`MAX_STATE_KEY_BYTES`]; [`check_state_key_len`] raises
//! `KRISHIV_IVM_STATE_KEY_TOO_LARGE` past it, never a silent drop.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, IntervalYearMonthType, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow_schema::{DataType as ArrowType, IntervalUnit, TimeUnit};
use krishiv_common::error::{KrishivError, KrishivIvmStateKeyTooLarge};
use krishiv_kernels::hash::routing::{EMPTY_KEY_GROUP, hash_columns, key_group};
use krishiv_kernels::string::collation_key;
use krishiv_types::arrow::is_calendar_struct;
use krishiv_types::{Collation, DataType};

use crate::error::{Result, internal};

/// The `key_format` of the state namespace this module writes: `norm v1` bytes with `H_kg` key groups. `H_kg`
/// v2 left it at 1: it moves no key that v1 routes, and no older state holds a key that only v2 routes.
pub const KEY_FORMAT: u8 = 1;

/// The collation data version of collated keys (design §3 r8 F3): bumped with every `icu_*` crate or ICU data
/// bump and with any change to krishiv-kernels' collation keys (a `krishiv-dependency` checklist step).
pub const COLLATION_DATA: u8 = 1;

/// The largest IVM state key, in bytes (design §3 r6 R5, r11): `norm(key) ‖ RowValue(row)` past this fails the
/// refresh. 64 KiB less 1 KiB: the S6 backend caps its whole key (key group, window prefix and this) at 65,535
/// bytes (u16 lengths in its SST rows), and the headroom covers the prefix.
pub const MAX_STATE_KEY_BYTES: usize = 63 * 1024;

/// The state name of state `base` (`agg`, `arr_0_1`, ..) whose key is written by this module:
/// `<base>.k<KEY_FORMAT>`, then `.c<COLLATION_DATA>` when the key holds a collated string (design §3 r8 F1).
#[must_use]
pub fn state_name(base: &str, collated: bool) -> String {
    if collated {
        format!("{base}.k{KEY_FORMAT}.c{COLLATION_DATA}")
    } else {
        format!("{base}.k{KEY_FORMAT}")
    }
}

/// The `base` of a [`state_name`], of any `KEY_FORMAT` and `COLLATION_DATA`; a name without them is its own base.
/// Two names with one base are the same state under keys that cannot read each other.
#[must_use]
pub fn state_base(name: &str) -> &str {
    let strip = |name: &'_ str, tag: char| -> Option<usize> {
        let (base, version) = name.rsplit_once('.')?;
        let digits = version.strip_prefix(tag)?;
        let number = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
        number.then_some(base.len())
    };
    let keyed = strip(name, 'c').map_or(name, |end| &name[..end]);
    strip(keyed, 'k').map_or(name, |end| &name[..end])
}

mod decode;

const NULL: u8 = 0x00;
const VALID: u8 = 0x01;
const ELEMENT: u8 = 0x01;
const END: u8 = 0x00;

/// Encodes key columns of fixed Spark types as key groups and `norm v1` bytes.
#[derive(Debug)]
pub struct NormKeyEncoder {
    types: Vec<DataType>,
}

impl NormKeyEncoder {
    /// An encoder for keys of `types`. The columns given to [`encode`](Self::encode) carry each type's Arrow form
    /// ([`DataType::to_arrow`]); a caller decodes dictionary and run-end arrays first.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type that is never a grouping or join key (variant, geometry, geography).
    pub fn new(types: &[DataType]) -> Result<Self> {
        if let Some(t) = types.iter().find(|t| {
            t.any_type(&|t| {
                matches!(
                    t,
                    DataType::Variant | DataType::Geometry { .. } | DataType::Geography { .. }
                )
            })
        }) {
            return Err(internal(format!("norm key of {t}: not a key type")));
        }
        Ok(Self {
            types: types.to_vec(),
        })
    }

    /// The key types.
    pub fn types(&self) -> &[DataType] {
        &self.types
    }

    /// Whether a key string has a collation other than `UTF8_BINARY`, at any depth: its state name then carries
    /// [`COLLATION_DATA`].
    #[must_use]
    pub fn collated(&self) -> bool {
        self.types.iter().any(|t| {
            t.any_type(
                &|t| matches!(t, DataType::CollatedString(c) if *c != Collation::UTF8_BINARY),
            )
        })
    }

    /// [`state_name`] of state `base` keyed by this encoder.
    #[must_use]
    pub fn state_name(&self, base: &str) -> String {
        state_name(base, self.collated())
    }

    /// The `norm v1` bytes of each of the `num_rows` rows of `columns`, one column per key type. A key of no
    /// columns gives `num_rows` empty keys.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the column count, a column's length or a column's type does not match, a collation
    /// has no key in this build, or a decimal has a 256-bit carrier.
    pub fn encode(&self, columns: &[ArrayRef], num_rows: usize) -> Result<Vec<Vec<u8>>> {
        let normalized = self.normalize(columns, num_rows)?;
        (0..num_rows)
            .map(|row| {
                let mut out = Vec::new();
                for c in &normalized {
                    encode_value(c.as_ref(), row, &mut out)?;
                }
                Ok(out)
            })
            .collect()
    }

    /// `kg(k)` of each of the `num_rows` rows of `columns`: the exchange's routing function unchanged,
    /// `key_group(hash_columns(normalized columns))` (`H_kg`, design §3 r7 O2), below
    /// [`krishiv_kernels::hash::routing::KEY_GROUPS`]. A key of no columns is in [`EMPTY_KEY_GROUP`] = 579,
    /// the fold over no columns (r8 F4).
    ///
    /// # Errors
    /// As [`encode`](Self::encode); `KRISHIV_UNSUPPORTED_FEATURE` for a key type `H_kg` does not route
    /// (variant, 256-bit decimal, calendar interval), as the exchange in front of the operator would refuse it.
    pub fn key_groups(&self, columns: &[ArrayRef], num_rows: usize) -> Result<Vec<u16>> {
        let normalized = self.normalize(columns, num_rows)?;
        if normalized.is_empty() {
            let empty = u16::try_from(EMPTY_KEY_GROUP).map_err(|e| internal(e.to_string()))?;
            return Ok(vec![empty; num_rows]);
        }
        let refs: Vec<&dyn Array> = normalized.iter().map(AsRef::as_ref).collect();
        let mut hashes = Vec::new();
        hash_columns(&refs, &mut hashes)?;
        hashes
            .iter()
            .map(|&h| u16::try_from(key_group(h)).map_err(|e| internal(e.to_string())))
            .collect()
    }

    /// The key columns with collation keys for strings and normalized floats, at every depth.
    fn normalize(&self, columns: &[ArrayRef], num_rows: usize) -> Result<Vec<ArrayRef>> {
        if columns.len() != self.types.len() {
            return Err(internal(format!(
                "norm key of {} columns for {} key types",
                columns.len(),
                self.types.len()
            )));
        }
        if let Some(c) = columns.iter().find(|c| c.len() != num_rows) {
            return Err(internal(format!(
                "norm key column of {} rows in a batch of {num_rows}",
                c.len()
            )));
        }
        self.types
            .iter()
            .zip(columns)
            .map(|(t, c)| {
                if !is_plan_carrier(c.data_type()) {
                    return Err(internal(format!(
                        "norm key of {}: decode it to its plan type first",
                        c.data_type()
                    )));
                }
                normalize_floats(&collation_key(t, c)?)
            })
            .collect()
    }
}

/// Whether `array[row]` is NULL as `norm v1` encodes it: every row of a `void` column (an Arrow `NullArray`
/// has no null buffer, so `is_null` is false there) and every row the null buffer marks. A join arrangement
/// drops NULL `=` keys by this same rule (review 0f02213b8 F1).
#[must_use]
pub fn is_null_value(array: &dyn Array, row: usize) -> bool {
    matches!(array.data_type(), ArrowType::Null) || array.is_null(row)
}

/// Appends the `norm v1` code of `array[row]` (sentinel included) to `out`.
fn encode_value(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    if is_null_value(array, row) {
        out.push(NULL);
        return Ok(());
    }
    out.push(VALID);
    encode_valid(array, row, out)
}

/// `x`'s big-endian bytes with the sign bit (the first byte's top bit) flipped.
fn signed(mut be: Vec<u8>, out: &mut Vec<u8>) {
    if let Some(b) = be.first_mut() {
        *b ^= 0x80;
    }
    out.extend_from_slice(&be);
}

macro_rules! int {
    ($array:expr, $row:expr, $out:expr, $t:ty) => {
        signed(
            $array
                .as_primitive::<$t>()
                .value($row)
                .to_be_bytes()
                .to_vec(),
            $out,
        )
    };
}

macro_rules! uint {
    ($array:expr, $row:expr, $out:expr, $t:ty) => {
        $out.extend_from_slice(&$array.as_primitive::<$t>().value($row).to_be_bytes())
    };
}

/// Appends the code of the valid value `array[row]` after its sentinel.
fn encode_valid(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    use ArrowType as A;
    match array.data_type() {
        A::Boolean => out.push(u8::from(array.as_boolean().value(row))),
        A::Int8 => int!(array, row, out, Int8Type),
        A::Int16 => int!(array, row, out, Int16Type),
        A::Int32 => int!(array, row, out, Int32Type),
        A::Int64 => int!(array, row, out, Int64Type),
        A::UInt8 => uint!(array, row, out, UInt8Type),
        A::UInt16 => uint!(array, row, out, UInt16Type),
        A::UInt32 => uint!(array, row, out, UInt32Type),
        A::UInt64 => uint!(array, row, out, UInt64Type),
        A::Date32 => int!(array, row, out, Date32Type),
        A::Date64 => int!(array, row, out, Date64Type),
        A::Timestamp(TimeUnit::Second, _) => int!(array, row, out, TimestampSecondType),
        A::Timestamp(TimeUnit::Millisecond, _) => int!(array, row, out, TimestampMillisecondType),
        A::Timestamp(TimeUnit::Microsecond, _) => int!(array, row, out, TimestampMicrosecondType),
        A::Timestamp(TimeUnit::Nanosecond, _) => int!(array, row, out, TimestampNanosecondType),
        A::Time32(TimeUnit::Second) => int!(array, row, out, Time32SecondType),
        A::Time32(TimeUnit::Millisecond) => int!(array, row, out, Time32MillisecondType),
        A::Time64(TimeUnit::Microsecond) => int!(array, row, out, Time64MicrosecondType),
        A::Time64(TimeUnit::Nanosecond) => int!(array, row, out, Time64NanosecondType),
        A::Duration(TimeUnit::Second) => int!(array, row, out, DurationSecondType),
        A::Duration(TimeUnit::Millisecond) => int!(array, row, out, DurationMillisecondType),
        A::Duration(TimeUnit::Microsecond) => int!(array, row, out, DurationMicrosecondType),
        A::Duration(TimeUnit::Nanosecond) => int!(array, row, out, DurationNanosecondType),
        A::Interval(IntervalUnit::YearMonth) => int!(array, row, out, IntervalYearMonthType),
        A::Decimal32(..) => signed(
            i128::from(array.as_primitive::<Decimal32Type>().value(row))
                .to_be_bytes()
                .to_vec(),
            out,
        ),
        A::Decimal64(..) => signed(
            i128::from(array.as_primitive::<Decimal64Type>().value(row))
                .to_be_bytes()
                .to_vec(),
            out,
        ),
        A::Decimal128(..) => int!(array, row, out, Decimal128Type),
        A::Decimal256(..) => {
            return Err(internal(
                "norm key of a 256-bit decimal: a decimal key is 16 bytes, Spark's precision ends at 38"
                    .to_owned(),
            ));
        }
        A::Float32 => {
            let bits = array.as_primitive::<Float32Type>().value(row).to_bits();
            let ordered = if bits >> 31 == 0 {
                bits ^ (1 << 31)
            } else {
                !bits
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        A::Float64 => {
            let bits = array.as_primitive::<Float64Type>().value(row).to_bits();
            let ordered = if bits >> 63 == 0 {
                bits ^ (1 << 63)
            } else {
                !bits
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        A::Utf8 => bytes(array.as_string::<i32>().value(row).as_bytes(), out),
        A::LargeUtf8 => bytes(array.as_string::<i64>().value(row).as_bytes(), out),
        A::Utf8View => bytes(array.as_string_view().value(row).as_bytes(), out),
        A::Binary => bytes(array.as_binary::<i32>().value(row), out),
        A::LargeBinary => bytes(array.as_binary::<i64>().value(row), out),
        A::BinaryView => bytes(array.as_binary_view().value(row), out),
        A::FixedSizeBinary(_) => bytes(array.as_fixed_size_binary().value(row), out),
        t @ A::Struct(_) if is_calendar_struct(t) => {
            // months, days, microseconds: non-null children, no sentinels.
            for child in array.as_struct().columns() {
                encode_valid(child.as_ref(), row, out)?;
            }
        }
        A::Struct(_) => {
            for child in array.as_struct().columns() {
                encode_value(child.as_ref(), row, out)?;
            }
        }
        A::List(_) => {
            let l = array.as_list::<i32>();
            let o = l.value_offsets();
            elements(l.values().as_ref(), range(o[row], o[row + 1])?, out)?;
        }
        A::LargeList(_) => {
            let l = array.as_list::<i64>();
            let o = l.value_offsets();
            elements(l.values().as_ref(), range(o[row], o[row + 1])?, out)?;
        }
        A::FixedSizeList(_, n) => {
            let n = usize::try_from(*n).map_err(|e| internal(e.to_string()))?;
            let start = row
                .checked_mul(n)
                .ok_or_else(|| internal("list offset".to_owned()))?;
            elements(
                array.as_fixed_size_list().values().as_ref(),
                start..start + n,
                out,
            )?;
        }
        A::Map(..) => {
            let m = array.as_map();
            let o = m.value_offsets();
            let mut entries = range(o[row], o[row + 1])?
                .map(|i| {
                    let mut key = Vec::new();
                    encode_value(m.keys().as_ref(), i, &mut key)?;
                    Ok((key, i))
                })
                .collect::<Result<Vec<_>>>()?;
            entries.sort_unstable();
            for (key, i) in entries {
                out.push(ELEMENT);
                out.extend_from_slice(&key);
                encode_value(m.values().as_ref(), i, out)?;
            }
            out.push(END);
        }
        other => {
            return Err(internal(format!(
                "norm key of {other}: decode it to its plan type first"
            )));
        }
    }
    Ok(())
}

/// The element range of a list or map value from its offsets.
fn range<O: TryInto<usize>>(start: O, end: O) -> Result<std::ops::Range<usize>> {
    let start = start
        .try_into()
        .map_err(|_| internal("negative list offset".to_owned()))?;
    let end = end
        .try_into()
        .map_err(|_| internal("negative list offset".to_owned()))?;
    Ok(start..end)
}

/// Per element `0x01` ‖ its code, then `0x00`.
fn elements(values: &dyn Array, range: std::ops::Range<usize>, out: &mut Vec<u8>) -> Result<()> {
    for i in range {
        out.push(ELEMENT);
        encode_value(values, i, out)?;
    }
    out.push(END);
    Ok(())
}

/// A string or binary value: each `0x00` written `0x00 0xFF`, then the terminator `0x00 0x01`.
fn bytes(value: &[u8], out: &mut Vec<u8>) {
    for &b in value {
        out.push(b);
        if b == 0x00 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x01]);
}

/// `succ(p)`: the shortest byte string greater than every extension of `p`, the exclusive end of a prefix scan
/// `scan_range(p, succ(p))`. The last byte below `0xFF` is incremented and the bytes after it dropped; `None` when
/// every byte is `0xFF` (or `p` is empty): the scan then runs to the end of the key group.
#[must_use]
pub fn prefix_successor(p: &[u8]) -> Option<Vec<u8>> {
    let last = p.iter().rposition(|&b| b != 0xFF)?;
    let mut out = p.get(..=last)?.to_vec();
    if let Some(b) = out.last_mut() {
        // `last` is the last byte below 0xFF, so this cannot overflow.
        *b += 1;
    }
    Some(out)
}

/// Fails with `KRISHIV_IVM_STATE_KEY_TOO_LARGE` (SQLSTATE 54000) when a state key of `len` bytes for state
/// `state_name` of operator `operator_id` exceeds [`MAX_STATE_KEY_BYTES`].
///
/// # Errors
/// `KRISHIV_IVM_STATE_KEY_TOO_LARGE` past the limit.
pub fn check_state_key_len(len: usize, operator_id: u32, state_name: &str) -> Result<()> {
    if len <= MAX_STATE_KEY_BYTES {
        return Ok(());
    }
    Err(KrishivError::from(KrishivIvmStateKeyTooLarge {
        size: len.to_string(),
        state_name: state_name.to_owned(),
        operator_id: operator_id.to_string(),
        limit: MAX_STATE_KEY_BYTES.to_string(),
    }))
}

/// Spark's `NormalizeFloatingNumbers` over a whole value: `-0.0` → `0.0` and every NaN → the canonical NaN, in
/// struct fields, list elements and map keys and values too. Other leaves pass through. A group-key
/// representative is stored so (design §3 r6 R2).
///
/// # Errors
/// A nested array that cannot be rebuilt from its normalized children.
pub fn normalize_floats(column: &ArrayRef) -> Result<ArrayRef> {
    if !has_float(column.data_type()) {
        return Ok(Arc::clone(column));
    }
    Ok(match column.data_type() {
        ArrowType::Float64 => {
            let a = column.as_primitive::<Float64Type>();
            Arc::new(a.unary::<_, Float64Type>(|v| if v.is_nan() { f64::NAN } else { v + 0.0 }))
        }
        ArrowType::Float32 => {
            let a = column.as_primitive::<Float32Type>();
            Arc::new(a.unary::<_, Float32Type>(|v| if v.is_nan() { f32::NAN } else { v + 0.0 }))
        }
        ArrowType::Struct(fields) => {
            let s = column.as_struct();
            let columns = s
                .columns()
                .iter()
                .map(normalize_floats)
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), columns, s.nulls().cloned())
                    .map_err(|e| internal(e.to_string()))?,
            )
        }
        ArrowType::List(f) => {
            let l = column.as_list::<i32>();
            Arc::new(
                ListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    normalize_floats(l.values())?,
                    l.nulls().cloned(),
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        ArrowType::LargeList(f) => {
            let l = column.as_list::<i64>();
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    normalize_floats(l.values())?,
                    l.nulls().cloned(),
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        ArrowType::FixedSizeList(f, n) => {
            let l = column.as_fixed_size_list();
            Arc::new(
                FixedSizeListArray::try_new(
                    Arc::clone(f),
                    *n,
                    normalize_floats(l.values())?,
                    l.nulls().cloned(),
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        ArrowType::Map(f, sorted) => {
            let m = column.as_map();
            let entries = normalize_floats(&(Arc::new(m.entries().clone()) as ArrayRef))?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(f),
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(|e| internal(e.to_string()))?,
            )
        }
        other => {
            return Err(internal(format!(
                "norm key of {other}: decode it to its plan type first"
            )));
        }
    })
}

/// Whether a value of `t` holds a float leaf that [`normalize_floats`] rewrites.
fn has_float(t: &ArrowType) -> bool {
    match t {
        ArrowType::Float32 | ArrowType::Float64 => true,
        ArrowType::Struct(f) => f.iter().any(|f| has_float(f.data_type())),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => has_float(f.data_type()),
        _ => false,
    }
}

/// Whether `t` is a plan type's own Arrow form at every depth: no half float, list view, dictionary or run-end
/// array, which a caller decodes first (the key bytes and the key group would differ from the decoded column's).
fn is_plan_carrier(t: &ArrowType) -> bool {
    match t {
        ArrowType::Float16
        | ArrowType::ListView(_)
        | ArrowType::LargeListView(_)
        | ArrowType::Dictionary(..)
        | ArrowType::RunEndEncoded(..) => false,
        ArrowType::Struct(f) => f.iter().all(|f| is_plan_carrier(f.data_type())),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => is_plan_carrier(f.data_type()),
        _ => true,
    }
}

#[cfg(test)]
mod tests;
