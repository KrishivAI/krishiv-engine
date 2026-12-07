// SPDX-License-Identifier: Apache-2.0
//! Variant path reads (design 0.4-VS1 §4, VS1a): a scan that carries a
//! [`VariantRequest`] returns, instead of the variant column, a struct of
//! the requested `variant_get` extractions decoded from this file's
//! shredding layout.
//!
//! Per row and field the path is walked through the decoded group: a key
//! shredded in `typed_value` follows that field's `(value, typed_value)`
//! pair, an element of a shredded array follows the element's pair, and a
//! step the layout does not shred reads the node's residual `value` (the
//! deepest shredded ancestor's, case (c); the specification forbids a key
//! both shredded and in the residual object, so it can only be there). At
//! the path's end the node is rebuilt with the reader's own
//! [`rebuild`](super::variant::rebuild) (case (b)) and cast with the
//! kernel `variant_get` uses ([`cast_values`]), so results equal
//! `variant_get` over the whole rebuilt value by construction (tested
//! below by proptest). The direct typed-leaf read (case (a)) is a later
//! step.
//!
//! A residual `value` that holds the path's shredded key is corrupt here,
//! as the whole-value rebuild finds it; unlike that rebuild, keys off the
//! path are not checked (invalid files only).
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "wired into the Parquet decoder in VS1a step 3")
)]

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, BooleanArray, StructArray, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_kernels::variant::{PathSegment, cast_values, extract, parse_path_or_raise};
use krishiv_types::variant::{VariantKind, VariantRef, VariantWriter};

use super::variant::{bytes, child, corrupt, other, rebuild, to_usize};
use crate::error::{FormatError, FormatResult};
use crate::request::{VariantFieldKind, VariantRequest};

/// The output of `req` for `rows` rows of a file that lacks its column:
/// every row a `NULL` struct, as a `NULL` variant reads.
#[must_use]
pub(crate) fn absent(req: &VariantRequest, rows: usize) -> ArrayRef {
    new_null_array(&req.output_type(), rows)
}

/// One node of the shredding layout at one row: the `(value, typed_value)`
/// pair of a group, read at index `row`.
#[derive(Clone, Copy)]
struct Node<'a> {
    value: Option<&'a ArrayRef>,
    typed: Option<&'a ArrayRef>,
    row: usize,
}

/// What a path reached in one row.
enum Found<'a> {
    /// A step missed (SQL `NULL` after `variant_get`).
    Missing,
    /// A value inside a stored residual.
    Stored(VariantRef<'a>),
    /// A rebuilt shredded subtree: index into the owned buffers.
    Rebuilt(usize),
}

/// Decodes `group` (the variant column as arrow-rs decoded it: a struct of
/// `metadata`, `value` and optionally `typed_value`) into `req`'s output
/// struct ([`VariantRequest::output_type`]).
///
/// # Errors
/// `Corrupt` for a malformed layout, `MALFORMED_VARIANT` for bad bytes,
/// `INVALID_VARIANT_GET_PATH` for a path that does not parse, and the
/// cast's errors (`INVALID_VARIANT_CAST` for a strict field).
pub(crate) fn decode(group: &ArrayRef, req: &VariantRequest) -> FormatResult<ArrayRef> {
    let s = group
        .as_struct_opt()
        .ok_or_else(|| corrupt("that is not a group"))?;
    let rows = s.len();
    let nulls = s.nulls().cloned();
    let DataType::Struct(out_fields) = req.output_type() else {
        return Err(corrupt("request whose output is not a struct"));
    };
    if req.fields.is_empty() {
        let placeholder: ArrayRef = Arc::new(BooleanArray::new_null(rows));
        return finish(out_fields, vec![placeholder], nulls);
    }
    let metadata = child(s, "metadata").ok_or_else(|| corrupt("without metadata"))?;
    let root = |row| Node {
        value: child(s, "value"),
        typed: child(s, "typed_value"),
        row,
    };
    let mut columns = Vec::with_capacity(req.fields.len());
    for field in &req.fields {
        if let VariantFieldKind::CastErrorFor(_) = field.kind {
            return Err(FormatError::Other(
                KrishivUnsupportedFeature {
                    feature: "a deferred variant cast error (Spark 4.3 deferCastError)".to_owned(),
                }
                .into(),
            ));
        }
        let path = parse_path_or_raise(&field.path, "variant_get").map_err(other)?;
        let mut owned: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut found = Vec::with_capacity(rows);
        for i in 0..rows {
            if s.is_null(i) {
                found.push(Found::Missing);
                continue;
            }
            let m = bytes(metadata, i)?.ok_or_else(|| corrupt("with a NULL metadata"))?;
            found.push(walk(m, root(i), &path, true, &mut owned)?);
        }
        let values = found
            .iter()
            .map(|f| match f {
                Found::Missing => Ok(None),
                Found::Stored(v) => Ok(Some(*v)),
                Found::Rebuilt(k) => owned
                    .get(*k)
                    .map(|(m, v)| VariantRef::new(m, v).map(Some).map_err(other))
                    .unwrap_or_else(|| Err(corrupt("rebuild index out of range"))),
            })
            .collect::<FormatResult<Vec<_>>>()?;
        let zone = resolve_zone(&field.time_zone).map_err(other)?;
        columns.push(
            cast_values(&values, &field.data_type, field.fail_on_error, &zone).map_err(other)?,
        );
    }
    finish(out_fields, columns, nulls)
}

fn finish(
    fields: arrow_schema::Fields,
    columns: Vec<ArrayRef>,
    nulls: Option<NullBuffer>,
) -> FormatResult<ArrayRef> {
    StructArray::try_new(fields, columns, nulls)
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| corrupt(&e.to_string()))
}

/// Walks `path` from `node` in a row with `metadata`. `top` marks the
/// variant's root, where a missing value is a variant null.
fn walk<'a>(
    metadata: &'a [u8],
    node: Node<'a>,
    path: &[PathSegment],
    top: bool,
    owned: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> FormatResult<Found<'a>> {
    let i = node.row;
    let residual = node.value.map(|v| bytes(v, i)).transpose()?.flatten();
    let residual = residual
        .map(|v| VariantRef::new(metadata, v))
        .transpose()
        .map_err(other)?;
    let typed = node.typed.filter(|t| t.is_valid(i));
    let Some((step, rest)) = path.split_first() else {
        // The path's end: rebuild this node.
        let mut w = VariantWriter::new();
        if !rebuild(&mut w, metadata, node.value, node.typed, i)? {
            if !top {
                return Ok(Found::Missing);
            }
            w.null();
        }
        owned.push(w.finish().map_err(other)?);
        return Ok(Found::Rebuilt(owned.len() - 1));
    };
    let Some(typed) = typed else {
        // Not shredded in this row: the rest of the path is in the residual.
        return Ok(match residual {
            Some(r) => extract(r, path)
                .map_err(other)?
                .map_or(Found::Missing, Found::Stored),
            None => Found::Missing,
        });
    };
    match (step, typed.data_type()) {
        (PathSegment::Key(k), DataType::Struct(_)) => {
            let fields = typed.as_struct();
            if let Some(pair) = fields.column_by_name(k) {
                if let Some(r) = &residual
                    && r.kind() == VariantKind::Object
                    && r.get_field(k).map_err(other)?.is_some()
                {
                    return Err(corrupt("with a field both shredded and in its value"));
                }
                let pair = pair
                    .as_struct_opt()
                    .ok_or_else(|| corrupt("with a shredded field that is not a group"))?;
                let next = Node {
                    value: child(pair, "value"),
                    typed: child(pair, "typed_value"),
                    row: i,
                };
                return walk(metadata, next, rest, false, owned);
            }
            match residual {
                None => Ok(Found::Missing),
                Some(r) if r.kind() == VariantKind::Object => Ok(extract(r, path)
                    .map_err(other)?
                    .map_or(Found::Missing, Found::Stored)),
                Some(_) => Err(corrupt("with a residual value that is not an object")),
            }
        }
        (PathSegment::Index(e), DataType::List(_) | DataType::LargeList(_)) => {
            let (values, from, to) = match typed.data_type() {
                DataType::List(_) => {
                    let l = typed.as_list::<i32>();
                    let o = l.value_offsets();
                    (l.values(), to_usize(o[i])?, to_usize(o[i + 1])?)
                }
                _ => {
                    let l = typed.as_list::<i64>();
                    let o = l.value_offsets();
                    (l.values(), to_usize(o[i])?, to_usize(o[i + 1])?)
                }
            };
            if *e >= to - from {
                return Ok(Found::Missing);
            }
            let element = values
                .as_struct_opt()
                .ok_or_else(|| corrupt("with a shredded element that is not a group"))?;
            let next = Node {
                value: child(element, "value"),
                typed: child(element, "typed_value"),
                row: from + e,
            };
            // An element with neither is a variant null, as the rebuild
            // reads it.
            walk(metadata, next, rest, true, owned)
        }
        // A step of the wrong kind for a shredded value.
        _ => Ok(Found::Missing),
    }
}

#[cfg(test)]
#[path = "variant_read_tests.rs"]
mod tests;
