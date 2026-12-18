// SPDX-License-Identifier: Apache-2.0
//! String and binary view compaction: rows taken out of a scan's batch keep
//! the decoded page buffers their views point into, so rows held in memory
//! (a join's build or spill, a TopN, an aggregate's kept value) copy their
//! views out first.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;

/// `a` with the string and binary views it holds copied out of the shared
/// buffers of the batch it was taken from: a one-row winner would otherwise
/// keep every buffer of that batch alive, and the reservation would count
/// them once per group. Nested structs and arrays are compacted field by field; other
/// types already own what `take` copied.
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
