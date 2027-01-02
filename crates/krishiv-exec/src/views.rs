// SPDX-License-Identifier: Apache-2.0
//! String and binary view compaction: rows taken out of a scan's batch keep
//! the decoded page buffers their views point into, so rows held in memory
//! (a join's build or spill, a TopN, an aggregate's kept value) copy their
//! views out first.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, GenericListArray, OffsetSizeTrait};
use arrow_buffer::ArrowNativeType;
use arrow_schema::DataType;

/// `a` with the string and binary views it holds copied out of the shared
/// buffers they were taken from: rows taken or interleaved out of a batch
/// would otherwise keep every data buffer of that batch alive, and be
/// charged for it. Always copies: a caller that may hold compact rows
/// already decides first (TopN and `owned_rows` compare the buffers with
/// the rows' bytes). Structs, lists and maps are compacted child by child (a
/// list's whole values array, also outside a sliced list's range); other
/// types already own what `take` copied. The rebuilds keep the input's
/// fields, offsets and nulls, so they cannot fail; the input is returned if
/// one did.
pub(crate) fn compact_views(a: ArrayRef) -> ArrayRef {
    match a.data_type() {
        DataType::Utf8View => Arc::new(a.as_string_view().gc()),
        DataType::BinaryView => Arc::new(a.as_binary_view().gc()),
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let children: Vec<ArrayRef> = s.columns().iter().cloned().map(compact_views).collect();
            match arrow_array::StructArray::try_new(fields.clone(), children, s.nulls().cloned()) {
                Ok(compacted) => Arc::new(compacted),
                Err(_) => a,
            }
        }
        DataType::List(field) => {
            let l = a.as_list::<i32>();
            let values = compact_views(Arc::clone(l.values()));
            match arrow_array::ListArray::try_new(
                Arc::clone(field),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            ) {
                Ok(compacted) => Arc::new(compacted),
                Err(_) => a,
            }
        }
        DataType::LargeList(field) => {
            let l = a.as_list::<i64>();
            let values = compact_views(Arc::clone(l.values()));
            match arrow_array::LargeListArray::try_new(
                Arc::clone(field),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            ) {
                Ok(compacted) => Arc::new(compacted),
                Err(_) => a,
            }
        }
        DataType::FixedSizeList(field, size) => {
            let l = a.as_fixed_size_list();
            let values = compact_views(Arc::clone(l.values()));
            // The length-aware form: `try_new` takes a width-0 list with no
            // null buffer as zero rows, whatever its length.
            match arrow_array::FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                values,
                l.nulls().cloned(),
                l.len(),
            ) {
                Ok(compacted) => Arc::new(compacted),
                Err(_) => a,
            }
        }
        DataType::Map(field, sorted) => {
            let m = a.as_map();
            let entries: ArrayRef = compact_views(Arc::new(m.entries().clone()));
            match arrow_array::MapArray::try_new(
                Arc::clone(field),
                m.offsets().clone(),
                entries.as_struct().clone(),
                m.nulls().cloned(),
                *sorted,
            ) {
                Ok(compacted) => Arc::new(compacted),
                Err(_) => a,
            }
        }
        _ => a,
    }
}

/// The bytes of `a`'s own rows once they are taken out of its batch and [`compact_views`] copied their views: a
/// list or map counts its rows' values only, and a value that several views share counts for each, as the copy has it.
pub(crate) fn row_bytes(a: &ArrayRef) -> usize {
    let validity = a.nulls().map_or(0, |_| a.len().div_ceil(8));
    let values = match a.data_type() {
        DataType::Utf8View => a.len() * 16 + a.as_string_view().total_buffer_bytes_used(),
        DataType::BinaryView => a.len() * 16 + a.as_binary_view().total_buffer_bytes_used(),
        DataType::Struct(_) => a.as_struct().columns().iter().map(row_bytes).sum(),
        DataType::List(_) => list_bytes(a.as_list::<i32>()),
        DataType::LargeList(_) => list_bytes(a.as_list::<i64>()),
        DataType::FixedSizeList(..) => row_bytes(a.as_fixed_size_list().values()),
        DataType::Map(..) => {
            let map = a.as_map();
            let (from, to) = (map.value_offsets()[0], map.value_offsets()[map.len()]);
            let entries: ArrayRef =
                Arc::new(map.entries().slice(from.as_usize(), (to - from).as_usize()));
            row_bytes(&entries) + (map.len() + 1) * size_of::<i32>()
        }
        // Its own validity is in it.
        _ => {
            return a
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| a.get_array_memory_size());
        }
    };
    values + validity
}

fn list_bytes<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> usize {
    let (from, to) = (list.value_offsets()[0], list.value_offsets()[list.len()]);
    let values = list.values().slice(from.as_usize(), (to - from).as_usize());
    row_bytes(&values) + (list.len() + 1) * size_of::<O>()
}

/// Whether [`compact_views`] would copy anything out of a column of type `t`:
/// string or binary views, at any depth of a struct, list or map.
pub(crate) fn has_views(t: &DataType) -> bool {
    match t {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_views(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => has_views(f.data_type()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Fields};

    use super::has_views;

    #[test]
    fn has_views_finds_views_at_any_depth_of_what_compact_views_walks() {
        let f = |t: DataType| Arc::new(Field::new("x", t, true));
        let entries = DataType::Struct(Fields::from(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Utf8View, true),
        ]));
        for (t, want) in [
            (DataType::Utf8View, true),
            (DataType::BinaryView, true),
            (DataType::Utf8, false),
            (DataType::Int64, false),
            (
                DataType::Struct(Fields::from(vec![Field::new(
                    "s",
                    DataType::Utf8View,
                    true,
                )])),
                true,
            ),
            (
                DataType::Struct(Fields::from(vec![Field::new("s", DataType::Utf8, true)])),
                false,
            ),
            (DataType::List(f(DataType::BinaryView)), true),
            (DataType::LargeList(f(DataType::Int32)), false),
            (DataType::FixedSizeList(f(DataType::Utf8View), 2), true),
            (
                DataType::Map(Arc::new(Field::new("e", entries, false)), false),
                true,
            ),
            (
                DataType::List(f(DataType::List(f(DataType::Utf8View)))),
                true,
            ),
            // Not walked by `compact_views`, so not reported either.
            (
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
                false,
            ),
        ] {
            assert_eq!(has_views(&t), want, "{t}");
        }
    }
}
