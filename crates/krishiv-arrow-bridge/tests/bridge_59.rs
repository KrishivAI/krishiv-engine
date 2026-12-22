// SPDX-License-Identifier: Apache-2.0
//! The Arrow 59 <-> 60 pair (ADR 0029 update 2026-12-22, `design/lance.md` §2):
//! struct layout, round trips both ways, and that buffers move without a copy and
//! are released when the last user drops them, also after an error.
#![cfg(feature = "arrow-59")]

#[macro_use]
mod samples;

use std::mem::{align_of, offset_of, size_of};
use std::sync::Arc;

use krishiv_arrow_bridge::{
    record_batch_59_to_60, record_batch_60_to_59, schema_59_to_60, schema_60_to_59,
};
use samples::{SpecArray, SpecSchema};

#[test]
fn ffi_layout_59_60() {
    use arrow_array::ffi::{FFI_ArrowArray as A60, FFI_ArrowSchema as S60};
    use arrow_array_59::ffi::{FFI_ArrowArray as A59, FFI_ArrowSchema as S59};

    macro_rules! same_layout {
        ($a:ty, $b:ty) => {
            assert_eq!(size_of::<$a>(), size_of::<$b>());
            assert_eq!(align_of::<$a>(), align_of::<$b>());
        };
    }
    same_layout!(S59, SpecSchema);
    same_layout!(S60, SpecSchema);
    same_layout!(A59, SpecArray);
    same_layout!(A60, SpecArray);

    macro_rules! same_offsets {
        ($a:ty, $b:ty: $($field:ident)*) => {
            $(assert_eq!(offset_of!($a, $field), offset_of!($b, $field), stringify!($field));)*
        };
    }
    same_offsets!(S59, SpecSchema: format name metadata flags n_children children dictionary
        release private_data);
    same_offsets!(A59, SpecArray: length null_count offset n_buffers n_children buffers children
        dictionary release private_data);
}

#[test]
fn round_trip_59_to_60() {
    let old = sample_batch!(arrow_array_59, arrow_schema_59);
    let native = sample_batch!(arrow_array, arrow_schema);
    assert_eq!(
        &schema_59_to_60(old.schema_ref()).unwrap(),
        native.schema_ref().as_ref()
    );
    assert_eq!(record_batch_59_to_60(&old).unwrap(), native);
    for (offset, len) in [(1, 2), (3, 1), (0, 0)] {
        assert_eq!(
            record_batch_59_to_60(&old.slice(offset, len)).unwrap(),
            native.slice(offset, len)
        );
    }
}

#[test]
fn round_trip_60_to_59() {
    let new = sample_batch!(arrow_array, arrow_schema);
    let native = sample_batch!(arrow_array_59, arrow_schema_59);
    assert_eq!(
        &schema_60_to_59(new.schema_ref()).unwrap(),
        native.schema_ref().as_ref()
    );
    assert_eq!(record_batch_60_to_59(&new).unwrap(), native);
    for (offset, len) in [(1, 2), (3, 1), (0, 0)] {
        assert_eq!(
            record_batch_60_to_59(&new.slice(offset, len)).unwrap(),
            native.slice(offset, len)
        );
    }
}

#[test]
fn flag_bits_cross_both_ways() {
    let (old, new) = (flag_schema!(arrow_schema_59), flag_schema!(arrow_schema));
    assert_eq!(schema_59_to_60(&old).unwrap(), new);
    assert_eq!(schema_60_to_59(&new).unwrap(), old);
}

/// A list of maps whose keys are marked sorted: the flag is lost below the top
/// level of a column unless the bridge restores it.
macro_rules! sorted_maps {
    ($array:ident, $schema:ident) => {{
        use $array::builder::{
            Int64Builder, ListBuilder, MapBuilder, MapFieldNames, StringBuilder,
        };
        use $array::{Array, RecordBatch, make_array};
        use $schema::{DataType, Field, Schema};
        // The builders' default names differ between the majors.
        let names = MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        };
        let map = MapBuilder::new(Some(names), StringBuilder::new(), Int64Builder::new());
        let mut list = ListBuilder::new(map);
        list.values().keys().append_value("a");
        list.values().values().append_value(1);
        list.values().append(true).unwrap();
        list.append(true);
        list.append(false);
        let data = list.finish().into_data();
        let DataType::List(item) = data.data_type().clone() else {
            unreachable!()
        };
        let DataType::Map(entries, _) = item.data_type().clone() else {
            unreachable!()
        };
        let sorted = DataType::Map(entries, true);
        let child = data.child_data()[0]
            .clone()
            .into_builder()
            .data_type(sorted.clone())
            .build()
            .unwrap();
        let list_type = DataType::List(Arc::new(item.as_ref().clone().with_data_type(sorted)));
        let data = data
            .into_builder()
            .data_type(list_type.clone())
            .child_data(vec![child])
            .build()
            .unwrap();
        let schema = Schema::new(vec![Field::new("m", list_type, true)]);
        RecordBatch::try_new(Arc::new(schema), vec![make_array(data)]).unwrap()
    }};
}

#[test]
fn nested_sorted_maps_cross_both_ways() {
    let old = sorted_maps!(arrow_array_59, arrow_schema_59);
    let new = sorted_maps!(arrow_array, arrow_schema);
    assert_eq!(record_batch_59_to_60(&old).unwrap(), new);
    assert_eq!(record_batch_60_to_59(&new).unwrap(), old);
}

#[test]
fn row_count_is_kept_without_columns() {
    let old = arrow_array_59::RecordBatch::try_new_with_options(
        Arc::new(arrow_schema_59::Schema::empty()),
        vec![],
        &arrow_array_59::RecordBatchOptions::new().with_row_count(Some(3)),
    )
    .unwrap();
    let new = record_batch_59_to_60(&old).unwrap();
    assert_eq!((new.num_rows(), new.num_columns()), (3, 0));
    let back = record_batch_60_to_59(&new).unwrap();
    assert_eq!((back.num_rows(), back.num_columns()), (3, 0));
}

/// A slice keeps its whole allocation alive on both sides, but only the source
/// major reports it, so callers account a batch before it crosses.
#[test]
fn a_slice_reports_its_allocation_only_before_it_crosses() {
    let schema = arrow_schema_59::Schema::new(vec![arrow_schema_59::Field::new(
        "a",
        arrow_schema_59::DataType::Int64,
        false,
    )]);
    let whole = arrow_array_59::Int64Array::from_iter_values(0..1024);
    let old = arrow_array_59::RecordBatch::try_new(Arc::new(schema), vec![Arc::new(whole)])
        .unwrap()
        .slice(8, 2);
    let new = record_batch_59_to_60(&old).unwrap();
    assert_eq!(new.num_rows(), 2);
    assert!(old.get_array_memory_size() >= 8 * 1024);
    assert!(new.get_array_memory_size() < 8 * 1024);
}

/// Two Int64 columns; the buffers' reference counts show who still holds them.
macro_rules! two_columns {
    ($array:ident, $schema:ident) => {{
        use $array::{Int64Array, RecordBatch};
        use $schema::{DataType, Field, Schema};
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let (a, b) = (
            Int64Array::from(vec![1, 2, 3]),
            Int64Array::from(vec![4, 5, 6]),
        );
        let buffers = [a.values().inner().clone(), b.values().inner().clone()];
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(a), Arc::new(b)]).unwrap();
        (batch, buffers)
    }};
}

macro_rules! moves_and_releases {
    ($test:ident, $from:ident, $from_schema:ident, $to:ident, $bridge:ident) => {
        #[test]
        fn $test() {
            use $to::cast::AsArray;
            let (source, [a, b]) = two_columns!($from, $from_schema);
            let bridged = $bridge(&source).unwrap();
            drop(source);
            let values = |i: usize| {
                bridged
                    .column(i)
                    .as_primitive::<$to::types::Int64Type>()
                    .values()
                    .as_ptr()
                    .cast::<u8>()
            };
            assert_eq!((values(0), values(1)), (a.as_ptr(), b.as_ptr()), "no copy");
            assert!(a.strong_count() > 1 && b.strong_count() > 1);

            // A column on its own keeps only its own buffer.
            let kept = Arc::clone(bridged.column(0));
            drop(bridged);
            assert!(a.strong_count() > 1);
            assert_eq!(b.strong_count(), 1, "the dropped column is released");
            // The last reference may be dropped on another thread.
            std::thread::spawn(move || drop(kept)).join().unwrap();
            assert_eq!(a.strong_count(), 1);
        }
    };
}

moves_and_releases!(
    moves_and_releases_59_to_60,
    arrow_array_59,
    arrow_schema_59,
    arrow_array,
    record_batch_59_to_60
);
moves_and_releases!(
    moves_and_releases_60_to_59,
    arrow_array,
    arrow_schema,
    arrow_array_59,
    record_batch_60_to_59
);

macro_rules! refuses_and_releases {
    ($test:ident, $from:ident, $bridge:ident, $majors:literal) => {
        #[test]
        fn $test() {
            use $from::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, make_array};
            let good = Int64Array::from(vec![1, 2]);
            let good_buffer = good.values().inner().clone();
            let text = StringArray::from(vec!["ab", "cd"]).into_data();
            let bytes = $from::BinaryArray::from(vec![&b"\xff\xfe"[..], &b"cd"[..]]).into_data();
            let bad_buffer = bytes.buffers()[1].clone();
            let builder = text.into_builder().buffers(bytes.buffers().to_vec());
            drop(bytes);
            // SAFETY: the array is never read as strings: offsets and lengths are
            // valid, and the bridge checks the bytes before anything uses them.
            let bad = make_array(unsafe { builder.build_unchecked() });
            let batch = RecordBatch::try_from_iter([("g", Arc::new(good) as ArrayRef), ("s", bad)])
                .unwrap();
            let error = $bridge(&batch).unwrap_err().to_string();
            assert!(
                error.contains(concat!("Arrow ", $majors, " bridge, validate batch")),
                "{error}"
            );
            drop(batch);
            assert_eq!(good_buffer.strong_count(), 1);
            assert_eq!(bad_buffer.strong_count(), 1);
        }
    };
}

refuses_and_releases!(
    refuses_and_releases_59_to_60,
    arrow_array_59,
    record_batch_59_to_60,
    "59 to 60"
);
refuses_and_releases!(
    refuses_and_releases_60_to_59,
    arrow_array,
    record_batch_60_to_59,
    "60 to 59"
);
