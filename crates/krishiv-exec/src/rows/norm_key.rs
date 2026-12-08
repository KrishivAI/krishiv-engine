// SPDX-License-Identifier: Apache-2.0
//! `norm()`: the normalized lookup prefix of an IVM state key (0.4 M1 design §3, r6 R5).
//!
//! An IVM state key is `key_group u16 BE ‖ norm(key) ‖ …` (often followed by the exact row as
//! [`RowValue v1`](super::row_value)). `norm(key)` is the arrow-row encoding of the normalized key columns:
//!
//! 1. a string leaf becomes its collation key bytes (`UTF8_BINARY`: the bytes themselves), inside structs, arrays
//!    and maps too ([`krishiv_kernels::string::collation_key`]);
//! 2. every float, nested ones included, is normalized as Spark's `NormalizeFloatingNumbers`: `-0.0` becomes `0.0`
//!    and every NaN the canonical NaN;
//! 3. map entries are sorted by key, then arrow-row's default ascending, nulls-first encoding.
//!
//! The encoding is **prefix-free**: arrow-row writes a null/valid sentinel per value and variable-length values in
//! blocks with a continuation byte and a final length byte, so no key's bytes are a prefix of another key's
//! (`'a'` is not a prefix of `'ab'`, `''` differs from NULL). All entries of one key are therefore the range
//! `[norm(key), succ(norm(key)))` ([`prefix_successor`]). Signed integers are big-endian with the sign bit
//! flipped, S0 §4's order-preserving form. `H_kg` hashes these bytes. The bytes are pinned by the golden in
//! `norm_key/tests.rs`: they are part of the on-disk state format.
//!
//! A state key is at most [`MAX_STATE_KEY_BYTES`]; [`check_state_key_len`] raises
//! `KRISHIV_IVM_STATE_KEY_TOO_LARGE` past it, never a silent drop.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::DataType as ArrowType;
use krishiv_common::error::{KrishivError, KrishivIvmStateKeyTooLarge};
use krishiv_kernels::string::{collation_key, collation_key_type};
use krishiv_types::DataType;

use crate::error::{Result, internal};
use crate::map_keys::sort_maps;

/// The largest IVM state key, in bytes (design §3 r6 R5): `norm(key) ‖ RowValue(row)` past this fails the refresh.
pub const MAX_STATE_KEY_BYTES: usize = 1 << 20;

/// Encodes key columns of fixed Spark types as `norm()` bytes.
#[derive(Debug)]
pub struct NormKeyEncoder {
    converter: RowConverter,
    types: Vec<DataType>,
}

impl NormKeyEncoder {
    /// An encoder for keys of `types`. The columns given to [`encode`](Self::encode) carry each type's Arrow form
    /// ([`DataType::to_arrow`]); a caller decodes dictionary and run-end arrays first.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type arrow-row cannot encode.
    pub fn new(types: &[DataType]) -> Result<Self> {
        let fields = types
            .iter()
            .map(|t| SortField::new(collation_key_type(&t.to_arrow())))
            .collect();
        let converter = RowConverter::new(fields).map_err(|e| internal(e.to_string()))?;
        Ok(Self {
            converter,
            types: types.to_vec(),
        })
    }

    /// The key types.
    pub fn types(&self) -> &[DataType] {
        &self.types
    }

    /// The `norm()` rows of `columns`, one column per key type.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the column count or a column's type does not match the key types, or a collation has
    /// no key in this build.
    pub fn encode(&self, columns: &[ArrayRef]) -> Result<Rows> {
        if columns.len() != self.types.len() {
            return Err(internal(format!(
                "norm key of {} columns for {} key types",
                columns.len(),
                self.types.len()
            )));
        }
        let normalized = self
            .types
            .iter()
            .zip(columns)
            .map(|(t, c)| sort_maps(&normalize_floats(&collation_key(t, c)?)?))
            .collect::<Result<Vec<_>>>()?;
        self.converter
            .convert_columns(&normalized)
            .map_err(|e| internal(e.to_string()))
    }
}

/// `succ(p)`: the shortest byte string greater than every extension of `p`, the exclusive end of a prefix scan
/// `scan_range(p, succ(p))`. The last byte below `0xFF` is incremented and the bytes after it dropped; `None` when
/// every byte is `0xFF` (or `p` is empty): the scan then runs to the end of the key group.
#[must_use]
pub fn prefix_successor(p: &[u8]) -> Option<Vec<u8>> {
    let last = p.iter().rposition(|&b| b != 0xFF)?;
    let mut out = p.get(..=last)?.to_vec();
    if let Some(b) = out.last_mut() {
        *b = b.saturating_add(1);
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
/// struct fields, list elements and map keys and values too. Other leaves pass through.
fn normalize_floats(column: &ArrayRef) -> Result<ArrayRef> {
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
        ArrowType::Float16 | ArrowType::Float32 | ArrowType::Float64 => true,
        ArrowType::Struct(f) => f.iter().any(|f| has_float(f.data_type())),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::ListView(f)
        | ArrowType::LargeListView(f)
        | ArrowType::Map(f, _) => has_float(f.data_type()),
        ArrowType::Dictionary(_, v) => has_float(v),
        ArrowType::RunEndEncoded(_, v) => has_float(v.data_type()),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
