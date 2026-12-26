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
//! below by proptest). Case (a), a path of shredded keys ending at a typed
//! leaf with no residual on the way, reads the leaf column directly
//! ([`typed_leaf`]); it is tested equal to the walk.
//!
//! A residual `value` that holds the path's shredded key is corrupt here,
//! as the whole-value rebuild finds it; unlike that rebuild, keys off the
//! path are not checked (invalid files only).
//!
//! The decoder reads only the leaves the fields need ([`needed_leaves`]):
//! `metadata`, the `value` of each node on a path of shredded keys, and the
//! whole node where the walk stops (the path's end, an index step). At a
//! key the layout does not shred only the node's residual is read, so a
//! `typed_value` there that should have held the row is not checked
//! (invalid files only). A `value` on the path whose column chunks are all
//! `NULL` in every row group the decoder reads (exact null counts) is not
//! read at all: an absent `value` reads as `NULL`, which is what lets
//! [`typed_leaf`] apply. When every field takes [`typed_leaf`] whatever the
//! values (the leaf's type decides, and every `value` on the way is absent
//! or all `NULL`), `metadata` is not read either.
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, Int32Array, Int64Array, StringViewArray,
    StructArray, make_array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields};
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_kernels::variant::{PathSegment, cast_values, extract, parse_path_or_raise};
use krishiv_types::DataType as SparkType;
use krishiv_types::variant::{VariantKind, VariantRef, VariantWriter};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

use super::variant::{bytes, child, corrupt, other, rebuild, to_usize};
use crate::error::{FormatError, FormatResult};
use crate::request::{VariantField, VariantFieldKind, VariantRequest};

/// An error of a pushed extraction on a value (a strict cast, a malformed
/// variant): Spark raises it from the reader, so the file scan wraps it in
/// `FAILED_READ_FILE.NO_HINT` with the file's path.
fn failed(e: krishiv_common::error::KrishivError) -> FormatError {
    FormatError::Failed(e)
}

/// The leaf indices of the file's Parquet schema that `req` needs, given
/// the row groups `row_groups` the decoder reads (module docs). `leaves`
/// holds every leaf's path, `file` the reader's Arrow fields (before engine
/// types). A column that is not a group, or a path that does not parse,
/// reads the whole column (the decode then raises).
pub(crate) fn needed_leaves(
    leaves: &[&[String]],
    file: &Fields,
    footer: &ParquetMetaData,
    row_groups: &[usize],
    req: &VariantRequest,
) -> Vec<usize> {
    let column = &req.column.0;
    let under = |prefix: &[String]| -> Vec<usize> {
        (0..leaves.len())
            .filter(|&i| leaves[i].starts_with(prefix))
            .collect()
    };
    let exact = |prefix: &[String], name: &str| -> Option<usize> {
        (0..leaves.len()).find(|&i| {
            leaves[i].len() == prefix.len() + 1
                && leaves[i].starts_with(prefix)
                && leaves[i].last().is_some_and(|l| l == name)
        })
    };
    let Some(group) = arrow_field(file, column) else {
        return under(column);
    };
    let Some(metadata) = exact(column, "metadata") else {
        return under(column);
    };
    let all_null = |leaf: usize| {
        !row_groups.is_empty()
            && row_groups.iter().all(|&rg| {
                let Some(chunk) = footer
                    .row_groups()
                    .get(rg)
                    .and_then(|g| g.columns().get(leaf))
                else {
                    return false;
                };
                let nulls = chunk.statistics().and_then(Statistics::null_count_opt);
                u64::try_from(chunk.num_values()).is_ok_and(|n| nulls == Some(n))
            })
    };
    let mut picked = Vec::new();
    let mut residuals = Vec::new();
    // Every field so far is read by `typed_leaf` (then `metadata` is not
    // needed); a request with no field reads `metadata` for nullness.
    let mut leaf_only = !req.fields.is_empty();
    for field in &req.fields {
        let Ok(path) = parse_path_or_raise(
            &field.path,
            if field.fail_on_error {
                "variant_get"
            } else {
                "try_variant_get"
            },
        ) else {
            return under(column);
        };
        let mut node = column.clone();
        let mut node_type = group;
        let mut whole = true;
        let mut keys_only = true;
        let mut path_values = Vec::new();
        for step in &path {
            let value = exact(&node, "value");
            residuals.extend(value);
            path_values.extend(value);
            let shredded = match (step, struct_child(node_type, "typed_value")) {
                (PathSegment::Key(k), Some(DataType::Struct(keys))) => keys
                    .iter()
                    .find(|f| f.name() == k)
                    .filter(|f| matches!(f.data_type(), DataType::Struct(_)))
                    .map(|f| (k, f.data_type())),
                _ => None,
            };
            match (step, shredded) {
                (_, Some((k, t))) => {
                    node.extend(["typed_value".to_owned(), k.clone()]);
                    node_type = t;
                }
                // Not shredded here: the rest of the path is in the
                // residual alone.
                (PathSegment::Key(_), None) => {
                    whole = false;
                    keys_only = false;
                    break;
                }
                // An index step: the walk reads the node's elements.
                (PathSegment::Index(_), None) => {
                    keys_only = false;
                    break;
                }
            }
        }
        if whole {
            let value = exact(&node, "value");
            residuals.extend(value);
            path_values.extend(value);
            picked.extend(under(&node).into_iter().filter(|&i| Some(i) != value));
        }
        leaf_only = leaf_only
            && keys_only
            && path_values.iter().all(|&i| all_null(i))
            && struct_child(node_type, "typed_value").is_some_and(|t| leaf_reads(t, field));
    }
    if !leaf_only {
        picked.push(metadata);
    }
    picked.extend(residuals.into_iter().filter(|&i| !all_null(i)));
    picked.sort_unstable();
    picked.dedup();
    picked
}

/// Whether [`typed_leaf`] reads `field` from a leaf of file type `leaf`
/// whatever the values (a strict `int` from a wider integer may take the
/// walk, so it does not count).
fn leaf_reads(leaf: &DataType, field: &VariantField) -> bool {
    match field.data_type {
        SparkType::String => matches!(
            leaf,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ),
        SparkType::Long => matches!(
            leaf,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        ),
        SparkType::Integer => {
            matches!(leaf, DataType::Int8 | DataType::Int16 | DataType::Int32)
                || (*leaf == DataType::Int64 && !field.fail_on_error)
        }
        _ => false,
    }
}

/// The Arrow type at `path` through structs of `fields`.
pub(super) fn arrow_field<'a>(fields: &'a Fields, path: &[String]) -> Option<&'a DataType> {
    let (first, rest) = path.split_first()?;
    let mut t = fields.iter().find(|f| f.name() == first)?.data_type();
    for name in rest {
        t = struct_child(t, name)?;
    }
    Some(t)
}

/// The type of field `name` of a struct type.
pub(super) fn struct_child<'a>(t: &'a DataType, name: &str) -> Option<&'a DataType> {
    match t {
        DataType::Struct(fields) => fields
            .iter()
            .find(|f| f.name() == name)
            .map(|f| f.data_type()),
        _ => None,
    }
}

/// `batch` (as arrow-rs decoded it) with the column of each request
/// replaced by its [`decode`]d output struct.
///
/// # Errors
/// [`decode`]'s, and `Corrupt` when a request's column is not in the batch
/// or its path crosses something other than a struct.
pub(crate) fn decode_columns(
    batch: &RecordBatch,
    requests: &[VariantRequest],
) -> FormatResult<RecordBatch> {
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    for req in requests {
        let missing = || corrupt("request whose column is not in the batch");
        let (first, rest) = req.column.0.split_first().ok_or_else(missing)?;
        let i = schema.index_of(first).map_err(|_| missing())?;
        columns[i] = replace(&columns[i], rest, req)?;
    }
    let schema = crate::request::with_variant_outputs(&schema, requests).map_err(other)?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| corrupt(&e.to_string()))
}

/// `a` with its descendant at `rest` (itself when empty) decoded for `req`.
fn replace(a: &ArrayRef, rest: &[String], req: &VariantRequest) -> FormatResult<ArrayRef> {
    let Some((name, rest)) = rest.split_first() else {
        return decode(a, req);
    };
    let s = a
        .as_struct_opt()
        .ok_or_else(|| corrupt("request whose path crosses a non-struct"))?;
    let i = s
        .column_names()
        .iter()
        .position(|n| n == name)
        .ok_or_else(|| corrupt("request whose column is not in the batch"))?;
    let mut children = s.columns().to_vec();
    children[i] = replace(&children[i], rest, req)?;
    // The decoded variant is a fresh field, as `with_variant_outputs` types it; a struct above it
    // keeps its field (id, metadata) and changes only its type.
    let fields: Fields = s
        .fields()
        .iter()
        .zip(&children)
        .enumerate()
        .map(|(j, (f, c))| {
            if j != i {
                Arc::clone(f)
            } else if rest.is_empty() {
                Arc::new(Field::new(f.name(), c.data_type().clone(), f.is_nullable()))
            } else {
                // An intermediate struct keeps its field id and metadata.
                Arc::new(f.as_ref().clone().with_data_type(c.data_type().clone()))
            }
        })
        .collect();
    finish(fields, children, s.nulls().cloned())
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
///
/// An error is the first row's, its fields in order, as Spark evaluates the
/// extractions row by row: the fields are decoded one at a time over every
/// row, so on an error the rows are decoded again one by one, in order, until
/// one fails (whole-group and per-row-group reads then agree).
pub(crate) fn decode(group: &ArrayRef, req: &VariantRequest) -> FormatResult<ArrayRef> {
    match decode_fields(group, req) {
        Err(e) if group.len() > 1 => {
            for row in 0..group.len() {
                decode_fields(&group.slice(row, 1), req)?;
            }
            Err(e)
        }
        r => r,
    }
}

/// [`decode`] a field at a time.
fn decode_fields(group: &ArrayRef, req: &VariantRequest) -> FormatResult<ArrayRef> {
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
        let path = parse_path_or_raise(
            &field.path,
            if field.fail_on_error {
                "variant_get"
            } else {
                "try_variant_get"
            },
        )
        .map_err(other)?;
        if let Some(column) = typed_leaf(s, &path, field)? {
            columns.push(column);
            continue;
        }
        // Not read when every field takes `typed_leaf` (`needed_leaves`).
        let metadata = child(s, "metadata").ok_or_else(|| corrupt("without metadata"))?;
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
                    .map(|(m, v)| VariantRef::new(m, v).map(Some).map_err(failed))
                    .unwrap_or_else(|| Err(corrupt("rebuild index out of range"))),
            })
            .collect::<FormatResult<Vec<_>>>()?;
        let zone = resolve_zone(&field.time_zone).map_err(other)?;
        columns.push(
            cast_values(&values, &field.data_type, field.fail_on_error, &zone).map_err(failed)?,
        );
    }
    finish(out_fields, columns, nulls)
}

/// Case (a): the field read straight from a shredded leaf column, or `None`
/// when the batch needs the row-by-row walk.
///
/// Taken when every step is a key shredded in a struct `typed_value`,
/// every `value` column on the way (the root's included) is `NULL` in all
/// rows, and the leaf and the target are one of: the same Arrow type for a
/// `string`, `int` or `bigint` target, a string leaf for `string`, or an
/// integer leaf for an `int` or `bigint` target. A row is then `NULL` where the group, any struct on the
/// path or the leaf is `NULL` (a missing step, as `variant_get` reads it),
/// else the leaf's value cast. An integer that does not fit reads `NULL`
/// for `try_variant_get`; for a strict field the batch takes the walk, so
/// the error is the cast kernel's own (`INVALID_VARIANT_CAST`).
fn typed_leaf(
    s: &StructArray,
    path: &[PathSegment],
    field: &VariantField,
) -> FormatResult<Option<ArrayRef>> {
    let target = field.data_type.to_arrow();
    if !matches!(
        field.data_type,
        SparkType::String | SparkType::Integer | SparkType::Long
    ) {
        return Ok(None);
    }
    let residual_free =
        |g: &StructArray| child(g, "value").is_none_or(|v| v.null_count() == v.len());
    if !residual_free(s) {
        return Ok(None);
    }
    let mut nulls = s.nulls().cloned();
    let mut node = child(s, "typed_value");
    for step in path {
        let PathSegment::Key(k) = step else {
            return Ok(None);
        };
        let Some(typed) = node.and_then(|t| t.as_struct_opt()) else {
            return Ok(None);
        };
        let Some(pair) = typed.column_by_name(k).and_then(|p| p.as_struct_opt()) else {
            return Ok(None);
        };
        if !residual_free(pair) {
            return Ok(None);
        }
        nulls = NullBuffer::union(nulls.as_ref(), typed.nulls());
        nulls = NullBuffer::union(nulls.as_ref(), pair.nulls());
        node = child(pair, "typed_value");
    }
    let Some(leaf) = node else {
        return Ok(None);
    };
    let column = if leaf.data_type() == &target {
        Arc::clone(leaf)
    } else if target == DataType::Utf8View
        && matches!(leaf.data_type(), DataType::Utf8 | DataType::LargeUtf8)
    {
        let view: StringViewArray = match leaf.data_type() {
            DataType::Utf8 => StringViewArray::from(leaf.as_string::<i32>()),
            _ => StringViewArray::from(leaf.as_string::<i64>()),
        };
        Arc::new(view)
    } else if let (Some(wide), DataType::Int32 | DataType::Int64) = (as_i64(leaf), &target) {
        if target == DataType::Int64 {
            Arc::new(wide) as ArrayRef
        } else {
            let narrow: Int32Array = wide
                .iter()
                .map(|v| v.and_then(|v| i32::try_from(v).ok()))
                .collect();
            if field.fail_on_error && narrow.null_count() != wide.null_count() {
                return Ok(None);
            }
            Arc::new(narrow)
        }
    } else {
        return Ok(None);
    };
    let nulls = NullBuffer::union(nulls.as_ref(), column.nulls());
    let data = column
        .to_data()
        .into_builder()
        .nulls(nulls)
        .build()
        .map_err(|e| corrupt(&e.to_string()))?;
    Ok(Some(make_array(data)))
}

/// An integer column widened to `bigint`, or `None` for another type.
fn as_i64(a: &ArrayRef) -> Option<Int64Array> {
    fn widen<T: ArrowPrimitiveType>(a: &ArrayRef) -> Int64Array
    where
        T::Native: Into<i64>,
    {
        a.as_primitive::<T>()
            .iter()
            .map(|v| v.map(Into::into))
            .collect()
    }
    Some(match a.data_type() {
        DataType::Int8 => widen::<Int8Type>(a),
        DataType::Int16 => widen::<Int16Type>(a),
        DataType::Int32 => widen::<Int32Type>(a),
        DataType::Int64 => a.as_primitive::<Int64Type>().clone(),
        _ => return None,
    })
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
        .map_err(failed)?;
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
        owned.push(w.finish().map_err(failed)?);
        return Ok(Found::Rebuilt(owned.len() - 1));
    };
    let Some(typed) = typed else {
        // Not shredded in this row: the rest of the path is in the residual.
        return Ok(match residual {
            Some(r) => extract(r, path)
                .map_err(failed)?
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
                    && r.get_field(k).map_err(failed)?.is_some()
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
                    .map_err(failed)?
                    .map_or(Found::Missing, Found::Stored)),
                Some(_) => Err(corrupt("with a residual value that is not an object")),
            }
        }
        (PathSegment::Index(e), DataType::List(_) | DataType::LargeList(_)) => {
            // Offsets come from the file: read without indexing.
            fn bounds<T: Copy + TryInto<usize>>(o: &[T], i: usize) -> FormatResult<(usize, usize)> {
                let at = |j: usize| {
                    o.get(j)
                        .copied()
                        .ok_or_else(|| corrupt("with a list offset past its row"))
                        .and_then(to_usize)
                };
                Ok((at(i)?, at(i + 1)?))
            }
            let (values, (from, to)) = match typed.data_type() {
                DataType::List(_) => {
                    let l = typed.as_list::<i32>();
                    (l.values(), bounds(l.value_offsets(), i)?)
                }
                _ => {
                    let l = typed.as_list::<i64>();
                    (l.values(), bounds(l.value_offsets(), i)?)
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
