// SPDX-License-Identifier: Apache-2.0
//! `ffi_layout` and `bridge_roundtrip` (`design/P3-lakehouse.md` §5.2, §5.3):
//! the C Data Interface structs of both Arrow majors match the specification,
//! and what crosses arrives equal to the same value built natively on Arrow 60.
//!
//! The round-trip cases are written once as a macro over an Arrow major, so the
//! next bump (61) changes the crate names, not the cases.

#[macro_use]
mod samples;

use std::mem::{align_of, offset_of, size_of};
use std::sync::Arc;

use krishiv_arrow_bridge::{record_batch_58_to_60, schema_58_to_60};

use samples::{SpecArray, SpecSchema};

#[test]
fn ffi_layout() {
    use arrow_array::ffi::{FFI_ArrowArray as A60, FFI_ArrowSchema as S60};
    use arrow_array_58::ffi::{FFI_ArrowArray as A58, FFI_ArrowSchema as S58};

    // Arrow 60's fields are private, so its offsets cannot be read here; its
    // size and alignment can, and the round trips below exercise every field.
    for (size, align) in [
        (size_of::<S58>(), align_of::<S58>()),
        (size_of::<S60>(), align_of::<S60>()),
    ] {
        assert_eq!(
            (size, align),
            (size_of::<SpecSchema>(), align_of::<SpecSchema>())
        );
    }
    for (size, align) in [
        (size_of::<A58>(), align_of::<A58>()),
        (size_of::<A60>(), align_of::<A60>()),
    ] {
        assert_eq!(
            (size, align),
            (size_of::<SpecArray>(), align_of::<SpecArray>())
        );
    }

    assert_eq!(offset_of!(S58, format), offset_of!(SpecSchema, format));
    assert_eq!(offset_of!(S58, name), offset_of!(SpecSchema, name));
    assert_eq!(offset_of!(S58, metadata), offset_of!(SpecSchema, metadata));
    assert_eq!(offset_of!(S58, flags), offset_of!(SpecSchema, flags));
    assert_eq!(
        offset_of!(S58, n_children),
        offset_of!(SpecSchema, n_children)
    );
    assert_eq!(offset_of!(S58, children), offset_of!(SpecSchema, children));
    assert_eq!(
        offset_of!(S58, dictionary),
        offset_of!(SpecSchema, dictionary)
    );
    assert_eq!(offset_of!(S58, release), offset_of!(SpecSchema, release));
    assert_eq!(
        offset_of!(S58, private_data),
        offset_of!(SpecSchema, private_data)
    );

    assert_eq!(offset_of!(A58, length), offset_of!(SpecArray, length));
    assert_eq!(
        offset_of!(A58, null_count),
        offset_of!(SpecArray, null_count)
    );
    assert_eq!(offset_of!(A58, offset), offset_of!(SpecArray, offset));
    assert_eq!(offset_of!(A58, n_buffers), offset_of!(SpecArray, n_buffers));
    assert_eq!(
        offset_of!(A58, n_children),
        offset_of!(SpecArray, n_children)
    );
    assert_eq!(offset_of!(A58, buffers), offset_of!(SpecArray, buffers));
    assert_eq!(offset_of!(A58, children), offset_of!(SpecArray, children));
    assert_eq!(
        offset_of!(A58, dictionary),
        offset_of!(SpecArray, dictionary)
    );
    assert_eq!(offset_of!(A58, release), offset_of!(SpecArray, release));
    assert_eq!(
        offset_of!(A58, private_data),
        offset_of!(SpecArray, private_data)
    );
}

fn assert_same(bridged: &arrow_array::RecordBatch, native: &arrow_array::RecordBatch) {
    assert_eq!(
        bridged.schema(),
        native.schema(),
        "schema, field and schema metadata"
    );
    assert_eq!(bridged.num_rows(), native.num_rows());
    for (i, (b, n)) in bridged.columns().iter().zip(native.columns()).enumerate() {
        assert_eq!(b.to_data(), n.to_data(), "column {i}");
    }
}

#[test]
fn bridge_roundtrip_schema() {
    let old = sample_batch!(arrow_array_58, arrow_schema_58);
    let native = sample_batch!(arrow_array, arrow_schema);
    let bridged = schema_58_to_60(old.schema_ref()).unwrap();
    assert_eq!(&bridged, native.schema_ref().as_ref());
    // Byte-identical field ids at every nesting level.
    let nested = bridged.field_with_name("nested").unwrap();
    assert_eq!(nested.metadata()["PARQUET:field_id"], "3");
    let arrow_schema::DataType::Struct(children) = nested.data_type() else {
        panic!("nested is a struct");
    };
    let arrow_schema::DataType::List(element) = children[1].data_type() else {
        panic!("b is a list");
    };
    assert_eq!(element.metadata()["PARQUET:field_id"], "6");
}

#[test]
fn bridge_roundtrip_batch() {
    let old = sample_batch!(arrow_array_58, arrow_schema_58);
    let native = sample_batch!(arrow_array, arrow_schema);
    let bridged = record_batch_58_to_60(&old).unwrap();
    assert_same(&bridged, &native);
}

#[test]
fn bridge_roundtrip_sliced_batch() {
    let old = sample_batch!(arrow_array_58, arrow_schema_58).slice(1, 2);
    let native = sample_batch!(arrow_array, arrow_schema).slice(1, 2);
    let bridged = record_batch_58_to_60(&old).unwrap();
    assert_eq!(bridged.num_rows(), 2);
    assert_eq!(bridged.schema(), native.schema());
    for (b, n) in bridged.columns().iter().zip(native.columns()) {
        // Logical equality: a slice may cross with a different offset.
        assert_eq!(b.as_ref(), n.as_ref());
    }
}

#[test]
fn bridged_batch_outlives_its_source() {
    let old = sample_batch!(arrow_array_58, arrow_schema_58);
    let bridged = record_batch_58_to_60(&old).unwrap();
    drop(old);
    let native = sample_batch!(arrow_array, arrow_schema);
    assert_same(&bridged, &native);
}

#[test]
fn bridge_keeps_row_count_without_columns() {
    let schema = Arc::new(arrow_schema_58::Schema::empty());
    let old = arrow_array_58::RecordBatch::try_new_with_options(
        schema,
        vec![],
        &arrow_array_58::RecordBatchOptions::new().with_row_count(Some(3)),
    )
    .unwrap();
    let bridged = record_batch_58_to_60(&old).unwrap();
    assert_eq!(bridged.num_rows(), 3);
    assert_eq!(bridged.num_columns(), 0);
}

#[test]
fn bridge_carries_an_empty_batch() {
    let old = sample_batch!(arrow_array_58, arrow_schema_58).slice(0, 0);
    let bridged = record_batch_58_to_60(&old).unwrap();
    assert_eq!(bridged.num_rows(), 0);
    assert_eq!(
        bridged.schema(),
        sample_batch!(arrow_array, arrow_schema).schema()
    );
}

#[test]
fn bridge_keeps_flag_bits() {
    let bridged = schema_58_to_60(&flag_schema!(arrow_schema_58)).unwrap();
    let native = flag_schema!(arrow_schema);
    assert_eq!(bridged, native);
    assert!(bridged.field(0).dict_is_ordered().unwrap());
    assert!(!bridged.field(1).dict_is_ordered().unwrap());
    let arrow_schema::DataType::Map(_, sorted) = bridged.field(2).data_type() else {
        panic!("sorted is a map");
    };
    assert!(*sorted);
}

#[test]
fn bridge_keeps_sorted_map_keys_in_a_batch() {
    fn batch58(sorted: bool) -> arrow_array_58::RecordBatch {
        use arrow_array_58::builder::{Int64Builder, MapBuilder, StringBuilder};
        let mut b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        b.keys().append_value("a");
        b.values().append_value(1);
        b.keys().append_value("b");
        b.values().append_null();
        b.append(true).unwrap();
        b.append(false).unwrap();
        let map = b.finish();
        let arrow_schema_58::DataType::Map(entries, _) =
            arrow_array_58::Array::data_type(&map).clone()
        else {
            unreachable!()
        };
        let data = arrow_array_58::Array::into_data(map)
            .into_builder()
            .data_type(arrow_schema_58::DataType::Map(entries, sorted))
            .build()
            .unwrap();
        let col = arrow_array_58::make_array(data);
        let schema = arrow_schema_58::Schema::new(vec![arrow_schema_58::Field::new(
            "m",
            arrow_array_58::Array::data_type(&col).clone(),
            true,
        )]);
        arrow_array_58::RecordBatch::try_new(Arc::new(schema), vec![col]).unwrap()
    }
    for sorted in [true, false] {
        let bridged = record_batch_58_to_60(&batch58(sorted)).unwrap();
        let arrow_schema::DataType::Map(_, s) = bridged.schema().field(0).data_type().clone()
        else {
            panic!("a map");
        };
        assert_eq!(s, sorted);
        assert_eq!(
            bridged.column(0).data_type(),
            bridged.schema().field(0).data_type()
        );
        assert_eq!(bridged.num_rows(), 2);
    }
}
