// SPDX-License-Identifier: Apache-2.0
//! How many rows' blobs to load at once.
//!
//! Lance loads all the blobs of the batch it is given. A batch of blob descriptions says how long
//! they are, so it is cut before the load.

use arrow_array_59::cast::AsArray as _;
use arrow_array_59::{ArrayRef, GenericListArray, OffsetSizeTrait, RecordBatch};
use lance_core::Result;
use lance_core::datatypes::{Field, Schema};
use lance_table_runtime::blob::locate::StoredBlob;

/// What a blob outside the table counts as when its length is not stored.
const UNKNOWN_BLOB: u64 = 4 << 20;

/// The leading rows of `descriptions` whose blobs fit in `limit` bytes, at least one, and the
/// bytes of those blobs. `view` is the schema with blobs as bytes.
pub(crate) fn rows_within(
    view: &Schema,
    descriptions: &RecordBatch,
    limit: u64,
) -> Result<(usize, u64)> {
    let columns: Vec<(&Field, &ArrayRef)> = view
        .fields
        .iter()
        .filter_map(|f| Some((f, descriptions.column_by_name(&f.name)?)))
        .collect();
    let mut total = 0_u64;
    for row in 0..descriptions.num_rows() {
        let mut with_row = total;
        for (field, array) in &columns {
            with_row = with_row.saturating_add(blob_bytes(field, array, row)?);
        }
        // A row that adds nothing stays, also after a first row that is over the limit alone.
        if row > 0 && with_row > limit && with_row > total {
            return Ok((row, total));
        }
        total = with_row;
    }
    Ok((descriptions.num_rows(), total))
}

/// The bytes of the blobs in one row of `array`, at any depth.
fn blob_bytes(field: &Field, array: &ArrayRef, row: usize) -> Result<u64> {
    if field.is_blob_v2() {
        let Some(descriptions) = array.as_struct_opt() else {
            return Ok(0);
        };
        return Ok(match StoredBlob::parse(descriptions, row)? {
            None | Some(StoredBlob::Empty) => 0,
            Some(StoredBlob::External { size: 0, .. }) => UNKNOWN_BLOB,
            Some(
                StoredBlob::Inline { size, .. }
                | StoredBlob::Packed { size, .. }
                | StoredBlob::Dedicated { size, .. }
                | StoredBlob::External { size, .. }
                | StoredBlob::Managed { size, .. },
            ) => size,
        });
    }
    let mut total = 0_u64;
    if let Some(columns) = array.as_struct_opt() {
        for (child, column) in field.children.iter().zip(columns.columns()) {
            total = total.saturating_add(blob_bytes(child, column, row)?);
        }
    } else if let Some(item) = field.children.first() {
        // Lance keeps no blobs in a map or a fixed-size list.
        if let Some(list) = array.as_list_opt::<i32>() {
            total = list_bytes(item, list, row)?;
        } else if let Some(list) = array.as_list_opt::<i64>() {
            total = list_bytes(item, list, row)?;
        }
    }
    Ok(total)
}

/// The bytes of the blobs in the list at `row`.
fn list_bytes<O: OffsetSizeTrait>(
    item: &Field,
    list: &GenericListArray<O>,
    row: usize,
) -> Result<u64> {
    let at = |row: usize| {
        list.value_offsets()
            .get(row)
            .map(|offset| offset.as_usize())
    };
    let start = at(row).unwrap_or(0);
    (start..at(row + 1).unwrap_or(start)).try_fold(0_u64, |total, at| {
        Ok(total.saturating_add(blob_bytes(item, list.values(), at)?))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array_59::types::Int32Type;
    use arrow_array_59::{
        LargeListArray, ListArray, StringArray, StructArray, UInt8Array, UInt32Array, UInt64Array,
    };
    use arrow_schema_59::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::{BlobHandling, Projection};
    use lance_table_runtime::blob::blob_field;

    use super::*;

    const DEDICATED: u8 = 2;
    const EXTERNAL: u8 = 3;

    fn descriptions(blobs: &[(u8, u64)]) -> ArrayRef {
        let kinds: UInt8Array = blobs.iter().map(|b| Some(b.0)).collect();
        let sizes: UInt64Array = blobs.iter().map(|b| Some(b.1)).collect();
        let columns: [(&str, ArrayRef); 5] = [
            ("kind", Arc::new(kinds)),
            (
                "position",
                Arc::new(UInt64Array::from(vec![0; blobs.len()])),
            ),
            ("size", Arc::new(sizes)),
            ("blob_id", Arc::new(UInt32Array::from(vec![1; blobs.len()]))),
            (
                "blob_uri",
                Arc::new(StringArray::from(vec!["x"; blobs.len()])),
            ),
        ];
        Arc::new(StructArray::try_from(columns.to_vec()).unwrap())
    }

    /// `rows_within` of one column that holds `array`.
    fn cut(field: &ArrowField, array: ArrayRef, limit: u64) -> (usize, u64) {
        let stored = Schema::try_from(&ArrowSchema::new(vec![field.clone()])).unwrap();
        let view = Projection::full(Arc::new(stored))
            .with_blob_handling(BlobHandling::AllBinary)
            .to_bare_schema();
        let batch = RecordBatch::try_from_iter([(field.name(), array)]).unwrap();
        rows_within(&view, &batch, limit).unwrap()
    }

    #[test]
    fn rows_are_taken_up_to_the_limit_and_at_least_one() {
        let sizes = [(DEDICATED, 60), (DEDICATED, 40), (DEDICATED, 1)];
        let field = || blob_field("b", true);
        assert_eq!(cut(&field(), descriptions(&sizes), 100), (2, 100));
        assert_eq!(cut(&field(), descriptions(&sizes), 10), (1, 60));
        assert_eq!(cut(&field(), descriptions(&sizes), 1000), (3, 101));
        let empty_after = [(DEDICATED, 60), (DEDICATED, 0), (DEDICATED, 1)];
        assert_eq!(cut(&field(), descriptions(&empty_after), 10), (2, 60));
        assert_eq!(cut(&field(), descriptions(&[]), 10), (0, 0));
    }

    #[test]
    fn a_blob_of_unknown_length_counts() {
        let blobs = descriptions(&[(EXTERNAL, 7), (EXTERNAL, 0)]);
        assert_eq!(cut(&blob_field("b", true), blobs, 100), (1, 7));
    }

    #[test]
    fn blobs_in_a_list_and_a_struct_count_for_their_row() {
        let blobs = [(DEDICATED, 5), (DEDICATED, 6), (DEDICATED, 7)];
        let item = descriptions(&blobs);
        let raw = Arc::new(ArrowField::new("item", item.data_type().clone(), true));
        let rows = [vec![Some(0); 2], vec![], vec![Some(0)]].map(Some);
        let offsets = ListArray::from_iter_primitive::<Int32Type, _, _>(rows)
            .offsets()
            .clone();
        let list = Arc::new(ListArray::new(raw, offsets, item, None));
        let field = ArrowField::new(
            "l",
            DataType::List(Arc::new(blob_field("item", true))),
            true,
        );
        assert_eq!(cut(&field, list, 11), (2, 11));

        let item = descriptions(&blobs);
        let raw = Arc::new(ArrowField::new("item", item.data_type().clone(), true));
        let rows = [vec![Some(0); 2], vec![], vec![Some(0)]].map(Some);
        let offsets = LargeListArray::from_iter_primitive::<Int32Type, _, _>(rows)
            .offsets()
            .clone();
        let list = Arc::new(LargeListArray::new(raw, offsets, item, None));
        let item = Arc::new(blob_field("item", true));
        let field = ArrowField::new("l", DataType::LargeList(item), true);
        assert_eq!(cut(&field, list, 11), (2, 11));

        let inner = descriptions(&blobs);
        let raw = Arc::new(ArrowField::new("b", inner.data_type().clone(), true));
        let outer = Arc::new(StructArray::from(vec![(raw, inner)]));
        let field = ArrowField::new(
            "s",
            DataType::Struct(vec![blob_field("b", true)].into()),
            true,
        );
        assert_eq!(cut(&field, outer, 11), (2, 11));
    }
}
