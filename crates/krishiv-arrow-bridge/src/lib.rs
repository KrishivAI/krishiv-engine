// SPDX-License-Identifier: Apache-2.0
//! Arrow major bridge (layer L1, a temporary FFI crate; ADR 0029 updates
//! 2026-11-13 and 2026-12-22): moves Arrow values between the workspace's Arrow
//! major (60) and the majors two libraries are built on, through the Arrow C
//! Data Interface.
//!
//! # Why a crate
//! - iceberg-rust 0.11 depends on `arrow ^58.4`. Only the values it *returns as
//!   Arrow* cross, 58 to 60: its schema conversion (byte-identical field metadata
//!   such as `PARQUET:field_id`) and the metadata tables (`inspect`). Its data
//!   batches never cross; Krishiv reads those files itself
//!   (`design/P3-lakehouse.md` §5.2).
//! - Lance 15 depends on Arrow 59. Its reads (59 to 60) and writes (60 to 59) are
//!   table data (`design/lance.md` §2). These functions are behind the feature
//!   `arrow-59`, which only `krishiv-connectors-lance` and `krishiv-format-vortex`
//!   enable. Vortex 0.93 (ADR 0088) is on Arrow 59 too, and its data crosses both ways.
//!
//! The move needs `unsafe`, so it lives here and the connectors stay
//! `forbid(unsafe_code)`.
//!
//! # How a value crosses
//! The source major exports an `FFI_ArrowSchema` / `FFI_ArrowArray`; the target
//! takes it over with `from_raw`, the C Data Interface's
//! [move](https://arrow.apache.org/docs/format/CDataInterface.html#moving-an-array),
//! which leaves the exported struct released (no double free), and imports it
//! with `from_ffi`. No buffer is copied, except one that is not aligned for its
//! type, which the import copies to an aligned one. The new value owns the export and
//! calls the source's release callback when its last reference is dropped. A batch crosses
//! column by column, so a column dropped later frees its own buffers. All majors'
//! structs are `#[repr(C)]` copies of the specification's, which a compile-time
//! check and the `ffi_layout` tests hold them to. Imported batches are fully
//! validated, with one exception: the import reads an array's last offset to size its
//! buffer before that check. A source array built with an unchecked constructor must
//! therefore at least have an offset buffer that is long enough and aligned, and a last
//! offset that is not negative and lies within the data buffer.
//!
//! # Memory accounting
//! Measure a batch before it crosses, with the source major's
//! `get_array_memory_size`. An imported buffer reports only the bytes it can see,
//! even when it is a slice that keeps a much larger allocation alive.
//!
//! The 58 functions are deleted once iceberg-rust is on the workspace's Arrow
//! major (apache/iceberg-rust#3257), the 59 ones once the pinned Lance release
//! is; the crate goes with the last of them.

mod sorted;
mod unsafe_move;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, RecordBatchOptions};
#[cfg(feature = "arrow-59")]
use arrow_schema::DataType;
use arrow_schema::Schema;
use krishiv_common::error::{InternalError, KrishivError};

/// Arrow 58, the major iceberg-rust is built on, for callers that hold its
/// values (`krishiv-connectors-iceberg`).
pub mod arrow58 {
    pub use arrow_array_58::{RecordBatch, StructArray};
    pub use arrow_schema_58::{DataType, Field, Fields, Schema, SchemaRef};
}

/// Arrow 59, the major Lance is built on, for `krishiv-connectors-lance`.
#[cfg(feature = "arrow-59")]
pub mod arrow59 {
    pub use arrow_array_59::{Array, ArrayRef, RecordBatch, StructArray};
    pub use arrow_schema_59::{DataType, Field, Fields, Schema, SchemaRef};
}

/// The result of a bridge call.
pub type Result<T> = std::result::Result<T, KrishivError>;

fn arrow_error(majors: &str, step: &str, e: impl std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("Arrow {majors} bridge, {step}: {e}"),
    }
    .into()
}

/// Defines the two functions that bring `$array` / `$schema` values (an older
/// major) to the workspace's Arrow, through the `$pair` modules.
macro_rules! to_workspace {
    (
        $pair:ident, $array:ident, $schema:ident, $label:literal,
        $(#[$schema_doc:meta])* $schema_fn:ident,
        $(#[$batch_doc:meta])* $batch_fn:ident
    ) => {
        $(#[$schema_doc])*
        pub fn $schema_fn(schema: &$schema::Schema) -> Result<Schema> {
            fn unusable_zone(data_type: &$schema::DataType) -> bool {
                use $schema::DataType as T;
                match data_type {
                    T::Timestamp(_, Some(zone)) => zone.is_empty() || zone.contains('\0'),
                    T::List(f) | T::LargeList(f) | T::ListView(f) | T::LargeListView(f) => {
                        unusable_zone(f.data_type())
                    }
                    T::FixedSizeList(f, _) | T::Map(f, _) => unusable_zone(f.data_type()),
                    T::Struct(fields) => fields.iter().any(|f| unusable_zone(f.data_type())),
                    T::Union(fields, _) => fields.iter().any(|(_, f)| unusable_zone(f.data_type())),
                    T::Dictionary(key, value) => unusable_zone(key) || unusable_zone(value),
                    T::RunEndEncoded(_, values) => unusable_zone(values.data_type()),
                    _ => false,
                }
            }
            // The C Data Interface writes an empty time zone as no time zone, and a
            // zone's text ends at its first NUL.
            if schema.fields().iter().any(|f| unusable_zone(f.data_type())) {
                return Err(arrow_error(
                    $label,
                    "export schema",
                    "a timestamp with an empty time zone or one with a NUL character",
                ));
            }
            let exported = $schema::ffi::FFI_ArrowSchema::try_from(schema)
                .map_err(|e| arrow_error($label, "export schema", e))?;
            let moved = unsafe_move::$pair::schema(exported);
            let imported =
                Schema::try_from(&moved).map_err(|e| arrow_error($label, "import schema", e))?;
            Ok(sorted::$pair::restore_schema(schema, &imported))
        }

        $(#[$batch_doc])*
        pub fn $batch_fn(batch: &$array::RecordBatch) -> Result<RecordBatch> {
            let schema = Arc::new($schema_fn(batch.schema_ref())?);
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| {
                    // One export per column, so a column dropped later frees its buffers.
                    let moved = unsafe_move::$pair::array(column)?;
                    if moved.data_type() == field.data_type() {
                        return Ok(moved);
                    }
                    // Map keys-sorted flags, which this major's export drops (`sorted`).
                    sorted::retype(moved.to_data(), field.data_type())
                        .map(arrow_array::make_array)
                        .map_err(|e| arrow_error($label, "restore map flags", e))
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new_with_options(
                schema,
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .map_err(|e| arrow_error($label, "rebuild batch", e))
        }
    };
}

to_workspace!(
    from_58, arrow_array_58, arrow_schema_58, "58 to 60",
    /// Moves an Arrow 58 schema to Arrow 60: fields, nesting, nullability, field
    /// metadata and the schema's own metadata, unchanged.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if either side refuses the schema (a type the C Data
    /// Interface cannot carry).
    schema_58_to_60,
    /// Moves an Arrow 58 record batch to Arrow 60 without copying its buffers.
    /// The schema, including its metadata, and the row count are kept (also for
    /// a batch with no columns).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if the export, the import or the imported data's full
    /// validation fails.
    record_batch_58_to_60
);

#[cfg(feature = "arrow-59")]
to_workspace!(
    from_59, arrow_array_59, arrow_schema_59, "59 to 60",
    /// Moves an Arrow 59 schema to Arrow 60, unchanged (as [`schema_58_to_60`]).
    /// Only `krishiv-connectors-lance` and `krishiv-format-vortex` may call it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if either side refuses the schema (a type the C Data
    /// Interface cannot carry).
    schema_59_to_60,
    /// Moves an Arrow 59 record batch to Arrow 60 without copying its buffers.
    /// The schema, including its metadata, and the row count are kept. Only
    /// `krishiv-connectors-lance` may call it (Lance reads).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if the export, the import or the imported data's full
    /// validation fails; the source's buffers are released then too.
    record_batch_59_to_60
);

/// Moves an Arrow 59 struct array without nulls to an Arrow 60 record batch of
/// its fields, without copying its buffers (Vortex reads).
///
/// # Errors
/// `INTERNAL_ERROR` if `array` is not a struct or has NULL rows, or as
/// [`record_batch_59_to_60`].
#[cfg(feature = "arrow-59")]
pub fn struct_59_to_60(array: &arrow_array_59::ArrayRef) -> Result<RecordBatch> {
    const LABEL: &str = "59 to 60";
    let rows = array
        .as_any()
        .downcast_ref::<arrow_array_59::StructArray>()
        .filter(|s| arrow_array_59::Array::null_count(*s) == 0)
        .ok_or_else(|| arrow_error(LABEL, "read struct", "not a struct without NULL rows"))?;
    let batch = arrow_array_59::RecordBatch::try_new_with_options(
        Arc::new(arrow_schema_59::Schema::new(rows.fields().clone())),
        rows.columns().to_vec(),
        &arrow_array_59::RecordBatchOptions::new()
            .with_row_count(Some(arrow_array_59::Array::len(rows))),
    )
    .map_err(|e| arrow_error(LABEL, "read struct", e))?;
    record_batch_59_to_60(&batch)
}

#[cfg(feature = "arrow-59")]
fn has_unusable_time_zone(data_type: &DataType) -> bool {
    use DataType as T;
    match data_type {
        T::Timestamp(_, Some(zone)) => zone.is_empty() || zone.contains('\0'),
        T::List(f) | T::LargeList(f) | T::ListView(f) | T::LargeListView(f) => {
            has_unusable_time_zone(f.data_type())
        }
        T::FixedSizeList(f, _) | T::Map(f, _) => has_unusable_time_zone(f.data_type()),
        T::Struct(fields) => fields.iter().any(|f| has_unusable_time_zone(f.data_type())),
        T::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| has_unusable_time_zone(f.data_type())),
        T::Dictionary(key, value) => has_unusable_time_zone(key) || has_unusable_time_zone(value),
        T::RunEndEncoded(_, values) => has_unusable_time_zone(values.data_type()),
        _ => false,
    }
}

/// Moves an Arrow 60 schema to Arrow 59, unchanged. Only
/// `krishiv-connectors-lance` may call it.
///
/// # Errors
/// `INTERNAL_ERROR` if either side refuses the schema (a type the C Data
/// Interface, or Arrow 59, cannot carry).
#[cfg(feature = "arrow-59")]
pub fn schema_60_to_59(schema: &Schema) -> Result<arrow_schema_59::Schema> {
    const LABEL: &str = "60 to 59";
    // The C Data Interface writes an empty time zone as no time zone, and a
    // zone's text ends at its first NUL.
    if schema
        .fields()
        .iter()
        .any(|f| has_unusable_time_zone(f.data_type()))
    {
        return Err(arrow_error(
            LABEL,
            "export schema",
            "a timestamp with an empty time zone or one with a NUL character",
        ));
    }
    let exported = arrow_schema::ffi::FFI_ArrowSchema::try_from(schema)
        .map_err(|e| arrow_error(LABEL, "export schema", e))?;
    let moved = unsafe_move::to_59::schema(exported);
    arrow_schema_59::Schema::try_from(&moved).map_err(|e| arrow_error(LABEL, "import schema", e))
}

/// Moves an Arrow 60 record batch to Arrow 59 without copying its buffers. The
/// schema, including its metadata, and the row count are kept. Only
/// `krishiv-connectors-lance` may call it (Lance writes).
///
/// # Errors
/// `INTERNAL_ERROR` if the export, the import or the imported data's full
/// validation fails; the source's buffers are released then too.
#[cfg(feature = "arrow-59")]
pub fn record_batch_60_to_59(batch: &RecordBatch) -> Result<arrow_array_59::RecordBatch> {
    const LABEL: &str = "60 to 59";
    let schema = Arc::new(schema_60_to_59(batch.schema_ref())?);
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            let column = arrow_array::make_array(fresh_empties(column.to_data())?);
            unsafe_move::to_59::array(&column)
        })
        .collect::<Result<Vec<_>>>()?;
    arrow_array_59::RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array_59::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| arrow_error(LABEL, "rebuild batch", e))
}

/// `data` with every empty child made anew: a slice of no rows keeps an offset
/// into a values buffer it exports as empty, which Arrow 59 refuses.
#[cfg(feature = "arrow-59")]
fn fresh_empties(data: arrow_data::ArrayData) -> Result<arrow_data::ArrayData> {
    if data.is_empty() {
        return Ok(arrow_array::new_empty_array(data.data_type()).to_data());
    }
    if data.child_data().is_empty() {
        return Ok(data);
    }
    let children = data.child_data().iter().cloned().map(fresh_empties);
    let children = children.collect::<Result<Vec<_>>>()?;
    let mut pairs = children.iter().zip(data.child_data());
    if pairs.all(|(new, old)| !old.is_empty() && new.ptr_eq(old)) {
        return Ok(data);
    }
    data.into_builder()
        .child_data(children)
        .build()
        .map_err(|e| arrow_error("60 to 59", "rebuild empty child", e))
}

/// As [`record_batch_60_to_59`], with every buffer of the result a copy of
/// only the rows it holds (Vortex writes). Vortex keeps parts of a batch after
/// the write; an imported buffer keeps the whole export of its column alive,
/// and a slice the whole allocation it was cut from.
///
/// # Errors
/// As [`record_batch_60_to_59`].
#[cfg(feature = "arrow-59")]
pub fn record_batch_60_to_59_owned(batch: &RecordBatch) -> Result<arrow_array_59::RecordBatch> {
    let moved = record_batch_60_to_59(batch)?;
    let columns = moved
        .columns()
        .iter()
        .map(|column| own(&arrow_array_59::Array::to_data(column)).map(arrow_array_59::make_array))
        .collect::<Result<Vec<_>>>()?;
    arrow_array_59::RecordBatch::try_new_with_options(
        moved.schema(),
        columns,
        &arrow_array_59::RecordBatchOptions::new().with_row_count(Some(moved.num_rows())),
    )
    .map_err(|e| arrow_error("60 to 59", "rebuild batch", e))
}

/// A copy of `data` in buffers of its own.
#[cfg(feature = "arrow-59")]
fn own(data: &arrow_data_59::ArrayData) -> Result<arrow_data_59::ArrayData> {
    let mut copy = arrow_data_59::transform::MutableArrayData::new(vec![data], false, data.len());
    copy.try_extend(0, 0, data.len())
        .map_err(|e| arrow_error("60 to 59", "copy a column", e))?;
    own_shared(copy.freeze())
}

/// `data` with what the copy above shares copied too: the bytes of its string
/// and binary views, and the values of its dictionaries.
#[cfg(feature = "arrow-59")]
fn own_shared(data: arrow_data_59::ArrayData) -> Result<arrow_data_59::ArrayData> {
    use arrow_array_59::types::{BinaryViewType, StringViewType};
    use arrow_schema_59::DataType as T;
    let copy_child: fn(arrow_data_59::ArrayData) -> Result<arrow_data_59::ArrayData> =
        match data.data_type() {
            T::Utf8View => return own_views::<StringViewType>(data),
            T::BinaryView => return own_views::<BinaryViewType>(data),
            T::Dictionary(..) => |values| own(&values),
            _ => own_shared,
        };
    if data.child_data().is_empty() {
        return Ok(data);
    }
    let children = data.child_data().iter().cloned().map(copy_child);
    let children = children.collect::<Result<Vec<_>>>()?;
    data.into_builder()
        .child_data(children)
        .build()
        .map_err(|e| arrow_error("60 to 59", "rebuild a column", e))
}

/// The views of `data` over buffers of their own. The ranges some view reads
/// are copied once each, by their address: views that share a value still share
/// its bytes, also through different buffers over one allocation (what
/// concatenating arrays gives).
#[cfg(feature = "arrow-59")]
fn own_views<T: arrow_array_59::types::ByteViewType>(
    data: arrow_data_59::ArrayData,
) -> Result<arrow_data_59::ArrayData> {
    use arrow_array_59::{Array as _, GenericByteViewArray};
    use arrow_data_59::{ByteView, MAX_INLINE_VIEW_LEN};
    let array = GenericByteViewArray::<T>::from(data);
    let sources = array.data_buffers();
    let internal = || arrow_error("60 to 59", "copy views", "a view outside its buffer");
    // The valid view of row `i` that reads a buffer.
    let long = |i: usize, view: u128| {
        let view = array.is_valid(i).then(|| ByteView::from(view))?;
        (view.length > MAX_INLINE_VIEW_LEN).then_some(view)
    };
    // The address of the first byte a view reads.
    let address = |view: &ByteView| {
        let source = sources
            .get(view.buffer_index as usize)
            .ok_or_else(internal)?;
        let start = view.offset as usize;
        let end = start.checked_add(view.length as usize);
        if end.is_none_or(|end| end > source.len()) {
            return Err(internal());
        }
        Ok((source, source.as_ptr() as usize + start))
    };
    let mut ranges = Vec::new();
    for (i, &view) in array.views().iter().enumerate() {
        if let Some(view) = long(i, view) {
            let (_, start) = address(&view)?;
            ranges.push((start, view.length as usize, view.buffer_index as usize));
        }
    }
    ranges.sort_unstable();
    let mut copies: Vec<Vec<u8>> = Vec::new();
    // (address, new buffer, new offset) of each run of ranges that touch.
    let mut moved: Vec<(usize, u32, u32)> = Vec::new();
    let mut copied_to = 0;
    for (start, length, index) in ranges {
        let end = start + length;
        let apart = moved.is_empty() || start > copied_to;
        if apart {
            let full = |copy: &Vec<u8>| u32::try_from(copy.len() + length).is_err();
            if copies.last().is_none_or(full) {
                copies.push(Vec::new());
            }
            copied_to = start;
        }
        let buffer = u32::try_from(copies.len().saturating_sub(1)).map_err(|_| internal())?;
        let copy = copies.last_mut().ok_or_else(internal)?;
        if apart {
            let offset = u32::try_from(copy.len()).map_err(|_| internal())?;
            moved.push((start, buffer, offset));
        }
        if end > copied_to {
            let source = sources.get(index).ok_or_else(internal)?;
            let base = source.as_ptr() as usize;
            let rest = source.get(copied_to - base..end - base);
            copy.extend_from_slice(rest.ok_or_else(internal)?);
            copied_to = end;
        }
    }
    // Empty, of the type of the source's buffers (arrow-data exports none).
    let mut buffers = sources.to_vec();
    buffers.clear();
    for mut copy in copies {
        copy.shrink_to_fit();
        buffers.push(copy.into());
    }
    let mut views = Vec::with_capacity(array.len());
    for (i, &view) in array.views().iter().enumerate() {
        views.push(match long(i, view) {
            Some(mut view) => {
                let (_, start) = address(&view)?;
                let after = moved.partition_point(|run| run.0 <= start);
                let run = after.checked_sub(1).and_then(|at| moved.get(at));
                let &(from, buffer, offset) = run.ok_or_else(internal)?;
                view.buffer_index = buffer;
                view.offset = u32::try_from(start - from)
                    .ok()
                    .and_then(|into| offset.checked_add(into))
                    .ok_or_else(internal)?;
                view.as_u128()
            }
            None if array.is_valid(i) => view,
            None => 0,
        });
    }
    GenericByteViewArray::<T>::try_new(views.into(), buffers, array.nulls().cloned())
        .map(|copy| copy.to_data())
        .map_err(|e| arrow_error("60 to 59", "copy views", e))
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    #[test]
    fn a_refused_value_is_an_internal_error_naming_the_step() {
        let e = super::arrow_error("58 to 60", "import schema", "unsupported format string");
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        let text = e.to_string();
        assert!(
            text.contains("Arrow 58 to 60 bridge, import schema"),
            "{text}"
        );
        assert!(text.contains("unsupported format string"), "{text}");
    }
}
