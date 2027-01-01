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
    record_batch_59_to_60, record_batch_60_to_59, record_batch_60_to_59_owned, schema_59_to_60,
    schema_60_to_59,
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

/// Arrow 60 does not show its fields, so an exported struct array is read through
/// the specification's structs instead.
#[test]
fn arrow_60_exports_the_specified_layout() {
    use std::ffi::CStr;

    use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
    use arrow_array::{Array, ArrayRef, Int32Array, StructArray};
    use arrow_schema::{DataType, Field};

    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
    let field = Arc::new(Field::new("a", DataType::Int32, true));
    let array = StructArray::from(vec![(field, ints)]);
    let schema = FFI_ArrowSchema::try_from(array.data_type()).unwrap();
    let array = FFI_ArrowArray::new(&array.to_data());
    let schema = std::ptr::from_ref(&schema).cast::<SpecSchema>();
    let array = std::ptr::from_ref(&array).cast::<SpecArray>();

    // SAFETY: `ffi_layout_59_60` checks size and alignment. Both structs outlive
    // these references, nothing writes to them, and the children are read only
    // after their number is checked.
    unsafe {
        let (schema, array) = (&*schema, &*array);
        assert_eq!(CStr::from_ptr(schema.format), c"+s");
        assert_eq!(schema.n_children, 1);
        assert!(schema.dictionary.is_null() && schema.release.is_some());
        let child = &**schema.children;
        assert_eq!(CStr::from_ptr(child.format), c"i");
        assert_eq!(CStr::from_ptr(child.name), c"a");
        // ARROW_FLAG_NULLABLE.
        assert_eq!((child.flags & 2, child.n_children), (2, 0));

        assert_eq!((array.length, array.null_count, array.offset), (3, 0, 0));
        assert_eq!((array.n_buffers, array.n_children), (1, 1));
        assert!(array.dictionary.is_null() && array.release.is_some());
        let child = &**array.children;
        assert_eq!((child.length, child.null_count, child.offset), (3, 1, 0));
        assert_eq!((child.n_buffers, child.n_children), (2, 0));
        let values = (*child.buffers.add(1)).cast::<i32>();
        assert_eq!((*values, *values.add(2)), (1, 3));
    }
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

/// The types Lance reads back that `sample_batch!` has no column for: vectors
/// (fixed-size lists), views with more than one data buffer, the 64-bit offset
/// types, booleans and half floats, each with a null.
macro_rules! lance_types {
    ($array:ident) => {{
        use $array::builder::{
            BinaryViewBuilder, FixedSizeListBuilder, Float32Builder, Int64Builder,
            LargeListBuilder, StringViewBuilder,
        };
        use $array::types::{ArrowPrimitiveType, Float16Type};
        use $array::{
            ArrayRef, BooleanArray, Float16Array, LargeBinaryArray, LargeStringArray, RecordBatch,
        };
        type Half = <Float16Type as ArrowPrimitiveType>::Native;

        let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 2);
        let mut lists = LargeListBuilder::new(Int64Builder::new());
        // A small block size puts each long value in a data buffer of its own.
        let mut text = StringViewBuilder::new().with_fixed_block_size(32);
        let mut bytes = BinaryViewBuilder::new().with_fixed_block_size(32);
        for row in 0_u8..4 {
            let null = row == 1;
            vectors.values().append_value(f32::from(row));
            vectors.values().append_value(-0.0);
            vectors.append(!null);
            lists.values().append_value(i64::from(row));
            lists.append(!null);
            if null {
                text.append_null();
                bytes.append_null();
            } else {
                text.append_value(format!("row {row}: longer than twelve bytes"));
                bytes.append_value([row; 30]);
            }
        }
        text.append_value("short");
        bytes.append_value(b"");
        vectors.values().append_slice(&[f32::INFINITY, 1.5]);
        vectors.append(true);
        lists.append(true);
        let text = text.finish();
        assert!(text.data_buffers().len() > 1);
        let half = |v: f32| Some(Half::from_f32(v));
        RecordBatch::try_from_iter_with_nullable([
            ("vector", Arc::new(vectors.finish()) as ArrayRef, true),
            ("list", Arc::new(lists.finish()), true),
            ("text", Arc::new(text), true),
            ("bytes", Arc::new(bytes.finish()), true),
            (
                "large_text",
                Arc::new(LargeStringArray::from(vec![
                    Some("a"),
                    None,
                    Some(""),
                    Some("ünï"),
                    Some("z"),
                ])),
                true,
            ),
            (
                "large_bytes",
                Arc::new(LargeBinaryArray::from(vec![
                    Some(&b"\xff"[..]),
                    None,
                    Some(&b""[..]),
                    Some(&b"ab"[..]),
                    Some(&b"c"[..]),
                ])),
                true,
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                    Some(false),
                ])),
                true,
            ),
            (
                "half",
                Arc::new(Float16Array::from(vec![
                    half(1.5),
                    None,
                    half(-0.0),
                    half(2.0),
                    half(65504.0),
                ])),
                true,
            ),
        ])
        .unwrap()
    }};
}

#[test]
fn lance_types_cross_both_ways() {
    let old = lance_types!(arrow_array_59);
    let new = lance_types!(arrow_array);
    assert_eq!(record_batch_59_to_60(&old).unwrap(), new);
    assert_eq!(record_batch_60_to_59(&new).unwrap(), old);
    for (offset, len) in [(1, 3), (3, 2), (0, 0)] {
        let (old, new) = (old.slice(offset, len), new.slice(offset, len));
        assert_eq!(record_batch_59_to_60(&old).unwrap(), new);
        assert_eq!(record_batch_60_to_59(&new).unwrap(), old);
    }
}

/// Every data buffer of a view array moves, and is released with the array.
macro_rules! view_buffers_release {
    ($test:ident, $from:ident, $to:ident, $bridge:ident) => {
        #[test]
        fn $test() {
            let source = lance_types!($from);
            let held = {
                use $from::cast::AsArray;
                source.column(2).as_string_view().data_buffers().to_vec()
            };
            let bridged = $bridge(&source).unwrap();
            drop(source);
            {
                use $to::cast::AsArray;
                let moved = bridged.column(2).as_string_view().data_buffers();
                assert_eq!(moved.len(), held.len());
                for (moved, held) in moved.iter().zip(&held) {
                    assert_eq!(moved.as_ptr(), held.as_ptr(), "no copy");
                }
            }
            assert!(held.iter().all(|b| b.strong_count() > 1));
            drop(bridged);
            assert!(held.iter().all(|b| b.strong_count() == 1));
        }
    };
}

view_buffers_release!(
    view_buffers_release_59_to_60,
    arrow_array_59,
    arrow_array,
    record_batch_59_to_60
);
view_buffers_release!(
    view_buffers_release_60_to_59,
    arrow_array,
    arrow_array_59,
    record_batch_60_to_59
);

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

/// A slice of no rows that starts inside its values crosses, and so does a
/// timestamp's refusal: an empty time zone would arrive as none.
#[test]
fn an_empty_slice_crosses_and_an_empty_time_zone_is_refused() {
    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    let text = StringArray::from(vec!["abc"]).slice(1, 0);
    let batch = RecordBatch::try_from_iter([("s", Arc::new(text) as _)]).unwrap();
    let moved = record_batch_60_to_59(&batch).unwrap();
    assert_eq!(record_batch_59_to_60(&moved).unwrap().num_rows(), 0);

    let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some("".into()));
    let nested = DataType::Struct(vec![Field::new("t", zoned, true)].into());
    let schema = Schema::new(vec![Field::new("c", nested, true)]);
    let e = schema_60_to_59(&schema).unwrap_err().to_string();
    assert!(e.contains("empty time zone"), "{e}");
}

#[test]
fn an_empty_child_slice_crosses_and_an_empty_time_zone_is_refused_from_59() {
    use arrow_array::{ListArray, RecordBatch, StringArray};
    use arrow_buffer::OffsetBuffer;

    let text = Arc::new(StringArray::from(vec!["abc"]).slice(1, 0));
    let item = Arc::new(arrow_schema::Field::new(
        "item",
        arrow_schema::DataType::Utf8,
        true,
    ));
    let list = ListArray::new(item, OffsetBuffer::from_lengths([0]), text, None);
    let batch = RecordBatch::try_from_iter([("l", Arc::new(list) as _)]).unwrap();
    assert_eq!(record_batch_60_to_59(&batch).unwrap().num_rows(), 1);

    let zoned = arrow_schema_59::DataType::Timestamp(
        arrow_schema_59::TimeUnit::Microsecond,
        Some("".into()),
    );
    let field = arrow_schema_59::Field::new("t", zoned, true);
    let e = schema_59_to_60(&arrow_schema_59::Schema::new(vec![field]))
        .unwrap_err()
        .to_string();
    assert!(e.contains("empty time zone"), "{e}");
}

/// Vortex keeps a struct's validity to the end of the file, so it must not
/// hold the column it came with.
#[test]
fn a_struct_validity_is_copied() {
    use arrow_array::{Array, Int32Array, RecordBatch, StructArray};
    use arrow_array_59::Array as _;

    let child = Arc::new(Int32Array::from(vec![1, 2]));
    let field = Arc::new(arrow_schema::Field::new(
        "i",
        arrow_schema::DataType::Int32,
        true,
    ));
    let inner = StructArray::new(
        vec![field].into(),
        vec![child],
        Some(vec![true, false].into()),
    );
    let source = inner.nulls().unwrap().buffer().as_ptr();
    let batch = RecordBatch::try_from_iter([("s", Arc::new(inner) as _)]).unwrap();
    let moved = record_batch_60_to_59_owned(&batch).unwrap();
    let data = moved.column(0).to_data();
    let copied = data.nulls().unwrap();
    assert_ne!(copied.buffer().as_ptr(), source);
    assert_eq!(copied.iter().collect::<Vec<_>>(), [true, false]);
}

/// A slice crosses as its own rows only, not the allocation it was cut from.
#[test]
fn an_owned_batch_holds_only_its_rows() {
    use arrow_array::{Array, BinaryArray, RecordBatch, StringViewArray, StructArray};
    use arrow_array_59::Array as _;

    let big = vec![7_u8; 1 << 20];
    let bytes = BinaryArray::from(vec![big.as_slice(), b"x"]);
    let long = "a string too long for a view".repeat(10_000);
    let text = StringViewArray::from(vec![long.as_str(), "another string past twelve"]);
    let field = Arc::new(arrow_schema::Field::new(
        "t",
        arrow_schema::DataType::Utf8View,
        false,
    ));
    let nested = StructArray::from(vec![(field, Arc::new(text) as _)]);
    let batch = RecordBatch::try_from_iter([
        ("b", Arc::new(bytes) as _),
        ("s", Arc::new(nested) as Arc<dyn Array>),
    ])
    .unwrap()
    .slice(1, 1);
    let owned = record_batch_60_to_59_owned(&batch).unwrap();
    for column in owned.columns() {
        let held = column.get_array_memory_size();
        // A new block for long views is a few KiB; the source had 1 MiB.
        assert!(held < 64 << 10, "{held}");
    }
}

/// Views that share a value share its copy.
#[test]
fn shared_views_are_copied_once() {
    use arrow_array::{RecordBatch, StringViewArray};
    use arrow_array_59::Array as _;

    let long = "x".repeat(1 << 16);
    let one = StringViewArray::from(vec![long.as_str()]);
    let views = vec![one.views()[0]; 1000];
    let buffers = one.data_buffers().to_vec();
    let shared = StringViewArray::new(views.into(), buffers, None);
    let batch = RecordBatch::try_from_iter([("s", Arc::new(shared) as _)]).unwrap();
    let owned = record_batch_60_to_59_owned(&batch).unwrap();
    assert!(owned.column(0).get_array_memory_size() < 2 << 16);
    assert_eq!(owned.num_rows(), 1000);
}

/// So do views of one allocation through different buffers, whole or sliced.
#[test]
fn views_of_one_allocation_are_copied_once() {
    use arrow_array::{RecordBatch, StringViewArray};
    use arrow_array_59::Array as _;
    use arrow_data::ByteView;

    let long: String = ('a'..='z').cycle().take(1 << 16).collect();
    let one = StringViewArray::from(vec![long.as_str()]);
    let buffer = one.data_buffers()[0].clone();
    let (mut views, mut buffers) = (Vec::new(), Vec::new());
    for i in 0..1000_u32 {
        let skip = i % 2 * 100;
        let value = &long.as_bytes()[skip as usize..];
        let prefix = u32::from_le_bytes([value[0], value[1], value[2], value[3]]);
        let view = ByteView {
            length: u32::try_from(value.len()).unwrap(),
            prefix,
            buffer_index: i,
            offset: 0,
        };
        views.push(view.as_u128());
        buffers.push(buffer.slice(skip as usize));
    }
    let shared = StringViewArray::new(views.into(), buffers, None);
    let batch = RecordBatch::try_from_iter([("s", Arc::new(shared) as _)]).unwrap();
    let owned = record_batch_60_to_59_owned(&batch).unwrap();
    assert!(owned.column(0).get_array_memory_size() < 2 << 16);
    let column = owned.column(0).as_any();
    let column = column
        .downcast_ref::<arrow_array_59::StringViewArray>()
        .unwrap();
    assert_eq!(column.value(0), long);
    assert_eq!(column.value(999), &long[100..]);
}

/// A dictionary's values are copied, not shared with the source.
#[test]
fn a_dictionary_owns_its_values() {
    use arrow_array::types::Int32Type;
    use arrow_array::{DictionaryArray, RecordBatch, StringArray};
    use arrow_array_59::Array as _;

    let values = StringArray::from(vec!["a", "b"]);
    let source = values.values().as_ptr();
    let keys = arrow_array::Int32Array::from(vec![1, 0]);
    let column = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
    let batch = RecordBatch::try_from_iter([("d", Arc::new(column) as _)]).unwrap();
    let owned = record_batch_60_to_59_owned(&batch).unwrap();
    let data = owned.column(0).to_data();
    assert_ne!(data.child_data()[0].buffers()[1].as_ptr(), source);
}

/// The C Data Interface ends a zone's text at its first NUL, so a zone with one
/// would arrive cut, or as none: both directions refuse it.
#[test]
fn a_time_zone_with_a_nul_is_refused() {
    for zone in ["\0", "UTC\0", "UTC\0+01:00"] {
        let t = arrow_schema::DataType::Timestamp(
            arrow_schema::TimeUnit::Microsecond,
            Some(zone.into()),
        );
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new("t", t, true)]);
        let e = schema_60_to_59(&schema).unwrap_err().to_string();
        assert!(e.contains("NUL character"), "{zone:?}: {e}");

        let t = arrow_schema_59::DataType::Timestamp(
            arrow_schema_59::TimeUnit::Microsecond,
            Some(zone.into()),
        );
        let schema = arrow_schema_59::Schema::new(vec![arrow_schema_59::Field::new("t", t, true)]);
        let e = schema_59_to_60(&schema).unwrap_err().to_string();
        assert!(e.contains("NUL character"), "{zone:?}: {e}");
    }
}
