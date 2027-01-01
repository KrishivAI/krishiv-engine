// SPDX-License-Identifier: Apache-2.0
//! Reading `norm v1` bytes back as key columns, for a reader of state.
//!
//! The values are the normalized ones: a float that was `-0.0` is `0.0`, every NaN is the canonical one, and the
//! entries of a map are in the order of their encoded keys. A collated string's bytes are its collation key, from
//! which the string cannot be had.
//!
//! Each key is rewritten as the body of a [`RowValue v1`](crate::rows::row_value), whose decoder builds the arrays.

use arrow_array::ArrayRef;
use arrow_schema::{DataType as ArrowType, Field, Fields, IntervalUnit};
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_types::arrow::is_calendar_struct;

use super::{ELEMENT, END, NULL, NormKeyEncoder, VALID};
use crate::error::{Result, internal};
use crate::rows::row_value::decode_row_bodies;

impl NormKeyEncoder {
    /// The key columns of `keys`, which [`encode`](Self::encode) made, one column per key type in its plan form
    /// ([`DataType::to_arrow`](krishiv_types::DataType::to_arrow)).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when a key string has a collation; `INTERNAL_ERROR` for bytes that are not a
    /// key of these types.
    pub fn decode(&self, keys: &[&[u8]]) -> Result<Vec<ArrayRef>> {
        if self.collated() {
            return Err(KrishivUnsupportedFeature {
                feature: "reading a collated string back from a state key".to_owned(),
            }
            .into());
        }
        let fields: Fields = (self.types().iter())
            .map(|t| Field::new("", t.to_arrow(), true))
            .collect();
        let rows = (keys.iter())
            .map(|key| {
                let (mut rest, mut row) = (*key, Vec::with_capacity(key.len()));
                body(&fields, &mut rest, &mut row)?;
                if rest.is_empty() {
                    Ok(row)
                } else {
                    Err(damaged("bytes after the last column"))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let rows: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
        decode_row_bodies(&fields, &rows).map_err(|e| damaged(&e.to_string()))
    }
}

fn damaged(why: &str) -> krishiv_common::error::KrishivError {
    internal(format!("a norm v1 key cannot be read: {why}"))
}

fn take<'a>(from: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (head, rest) = (from.split_at_checked(len)).ok_or_else(|| damaged("it ends early"))?;
    *from = rest;
    Ok(head)
}

/// The next byte, which is `no` (false) or `yes` (true).
fn flag(from: &mut &[u8], no: u8, yes: u8) -> Result<bool> {
    match take(from, 1)? {
        [b] if *b == no => Ok(false),
        [b] if *b == yes => Ok(true),
        _ => Err(damaged("a byte that marks neither a value nor its end")),
    }
}

/// The values of `fields` in order: their null bitmap, then the valid ones.
fn body(fields: &Fields, from: &mut &[u8], out: &mut Vec<u8>) -> Result<()> {
    let bitmap = out.len();
    out.resize(bitmap + fields.len().div_ceil(8), 0);
    for (i, field) in fields.iter().enumerate() {
        if flag(from, NULL, VALID)? {
            value(field.data_type(), from, out)?;
        } else {
            out[bitmap + i / 8] |= 1 << (i % 8);
        }
    }
    Ok(())
}

/// The elements of one list, or the keys or values of one map.
#[derive(Default)]
struct Elements {
    nulls: Vec<u8>,
    values: Vec<u8>,
    len: usize,
}

impl Elements {
    fn push(&mut self, t: &ArrowType, from: &mut &[u8]) -> Result<()> {
        if self.len.is_multiple_of(8) {
            self.nulls.push(0);
        }
        if flag(from, NULL, VALID)? {
            value(t, from, &mut self.values)?;
        } else if let Some(last) = self.nulls.last_mut() {
            *last |= 1 << (self.len % 8);
        }
        self.len += 1;
        Ok(())
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.nulls);
        out.extend_from_slice(&self.values);
    }
}

fn put_len(len: usize, out: &mut Vec<u8>) -> Result<()> {
    let len = u32::try_from(len).map_err(|_| damaged("a length over 32 bits"))?;
    out.extend_from_slice(&len.to_le_bytes());
    Ok(())
}

/// A signed big-endian number of `width` bytes with its sign bit flipped, of which the low `keep` bytes are the
/// value: little-endian.
fn signed(from: &mut &[u8], width: usize, keep: usize, out: &mut Vec<u8>) -> Result<()> {
    let mut number = take(from, width)?.to_vec();
    if let Some(first) = number.first_mut() {
        *first ^= 0x80;
    }
    number.reverse();
    let (low, high) = number.split_at(keep);
    let sign = if low.last().is_some_and(|b| b & 0x80 != 0) {
        0xFF
    } else {
        0
    };
    if high.iter().any(|b| *b != sign) {
        return Err(damaged("a decimal wider than its type"));
    }
    out.extend_from_slice(low);
    Ok(())
}

/// One valid value of type `t`, after its sentinel.
fn value(t: &ArrowType, from: &mut &[u8], out: &mut Vec<u8>) -> Result<()> {
    use ArrowType as A;
    match t {
        A::Boolean => out.push(u8::from(flag(from, 0, 1)?)),
        A::Int8
        | A::Int16
        | A::Int32
        | A::Int64
        | A::Date32
        | A::Timestamp(..)
        | A::Time64(_)
        | A::Duration(_)
        | A::Interval(IntervalUnit::YearMonth) => {
            let width = t.primitive_width().unwrap_or_default();
            signed(from, width, width, out)?;
        }
        A::Decimal64(..) => signed(from, 16, 8, out)?,
        A::Decimal128(..) => signed(from, 16, 16, out)?,
        A::Float32 | A::Float64 => {
            let mut bits = take(from, t.primitive_width().unwrap_or_default())?.to_vec();
            if bits.first().is_some_and(|b| b & 0x80 != 0) {
                bits[0] ^= 0x80;
            } else {
                bits.iter_mut().for_each(|b| *b = !*b);
            }
            out.extend(bits.iter().rev());
        }
        A::Utf8View | A::BinaryView => {
            let mut text = Vec::new();
            loop {
                match take(from, 1)? {
                    [0] => {
                        if flag(from, 0x01, 0xFF)? {
                            text.push(0);
                        } else {
                            break;
                        }
                    }
                    other => text.extend_from_slice(other),
                }
            }
            put_len(text.len(), out)?;
            out.extend_from_slice(&text);
        }
        A::Struct(fields) if is_calendar_struct(t) => {
            // No sentinels: the children are never NULL.
            out.push(0);
            for field in fields {
                value(field.data_type(), from, out)?;
            }
        }
        A::Struct(fields) => body(fields, from, out)?,
        A::List(element) => {
            let mut elements = Elements::default();
            while flag(from, END, ELEMENT)? {
                elements.push(element.data_type(), from)?;
            }
            put_len(elements.len, out)?;
            elements.write(out);
        }
        A::Map(entries, _) => {
            let A::Struct(entry) = entries.data_type() else {
                return Err(damaged("a map without entries"));
            };
            let [key, mapped] = &entry[..] else {
                return Err(damaged("a map entry that is not a key and a value"));
            };
            let (mut keys, mut values) = (Elements::default(), Elements::default());
            while flag(from, END, ELEMENT)? {
                keys.push(key.data_type(), from)?;
                values.push(mapped.data_type(), from)?;
            }
            put_len(keys.len, out)?;
            keys.write(out);
            values.write(out);
        }
        // A `void` value is always NULL, so it never gets here.
        other => return Err(damaged(&format!("a value of type {other}"))),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
