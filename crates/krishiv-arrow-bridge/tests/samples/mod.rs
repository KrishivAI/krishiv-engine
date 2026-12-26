// SPDX-License-Identifier: Apache-2.0
//! What the bridge tests share: the specification's structs, and the round-trip
//! cases as macros over an Arrow major.

use std::collections::HashMap;
use std::ffi::{c_char, c_void};

/// The specification's `struct ArrowSchema`, transcribed.
#[repr(C)]
pub(crate) struct SpecSchema {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut SpecSchema,
    pub dictionary: *mut SpecSchema,
    pub release: Option<unsafe extern "C" fn(*mut SpecSchema)>,
    pub private_data: *mut c_void,
}

/// The specification's `struct ArrowArray`, transcribed.
#[repr(C)]
pub(crate) struct SpecArray {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut SpecArray,
    pub dictionary: *mut SpecArray,
    pub release: Option<unsafe extern "C" fn(*mut SpecArray)>,
    pub private_data: *mut c_void,
}

pub(crate) fn field_id(id: i32) -> HashMap<String, String> {
    HashMap::from([("PARQUET:field_id".to_owned(), id.to_string())])
}

/// One batch with every shape the bridge carries: nested struct and list
/// with field ids on every level, a dictionary, nulls, timezone-bearing
/// timestamps, decimals, binary, an offset slice, and schema metadata.
macro_rules! sample_batch {
    ($array:ident, $schema:ident) => {{
        use $array::builder::{Int32Builder, ListBuilder};
        use $array::types::Int32Type;
        use $array::{
            ArrayRef, BinaryArray, Decimal128Array, DictionaryArray, Int32Array, Int64Array,
            RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
        };
        use $schema::{DataType, Field, Schema, TimeUnit};

        let id =
            Field::new("id", DataType::Int64, false).with_metadata($crate::samples::field_id(1));
        let name =
            Field::new("name", DataType::Utf8, true).with_metadata($crate::samples::field_id(2));
        let a = Field::new("a", DataType::Int32, true).with_metadata($crate::samples::field_id(4));
        let element = Field::new("element", DataType::Int32, true)
            .with_metadata($crate::samples::field_id(6));
        let b = Field::new("b", DataType::List(Arc::new(element.clone())), true)
            .with_metadata($crate::samples::field_id(5));
        let nested = Field::new(
            "nested",
            DataType::Struct(vec![a.clone(), b.clone()].into()),
            true,
        )
        .with_metadata($crate::samples::field_id(3));
        let category = Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        )
        .with_metadata($crate::samples::field_id(7));
        let ts = Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )
        .with_metadata($crate::samples::field_id(8));
        let amount = Field::new("amount", DataType::Decimal128(38, 10), true)
            .with_metadata($crate::samples::field_id(9));
        let payload = Field::new("payload", DataType::Binary, true)
            .with_metadata($crate::samples::field_id(10));
        let schema = Schema::new(vec![id, name, nested, category, ts, amount, payload])
            .with_metadata(::std::collections::HashMap::from([(
                "iceberg.schema".to_owned(),
                r#"{"type":"struct","schema-id":0}"#.to_owned(),
            )]));

        let mut list = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(element));
        list.values().append_value(1);
        list.values().append_null();
        list.append(true);
        list.append(false);
        list.values().append_value(3);
        list.append(true);
        list.append(true);
        let nested_array = StructArray::from(vec![
            (
                Arc::new(a),
                Arc::new(Int32Array::from(vec![Some(10), None, Some(30), Some(40)])) as ArrayRef,
            ),
            (Arc::new(b), Arc::new(list.finish()) as ArrayRef),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                Some("x"),
                None,
                Some(""),
                Some("ünï"),
            ])),
            Arc::new(nested_array),
            Arc::new(
                vec![Some("red"), None, Some("red"), Some("blue")]
                    .into_iter()
                    .collect::<DictionaryArray<Int32Type>>(),
            ),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(0), Some(-1), None, Some(i64::MAX)])
                    .with_timezone("UTC"),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1), None, Some(-10_i128.pow(37)), Some(0)])
                    .with_precision_and_scale(38, 10)
                    .unwrap(),
            ),
            Arc::new(BinaryArray::from(vec![
                Some(&b""[..]),
                Some(&b"\x00\xff"[..]),
                None,
                Some(&b"abc"[..]),
            ])),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }};
}

/// A schema with the C Data Interface flag bits besides nullable set: an ordered
/// dictionary (`ARROW_FLAG_DICTIONARY_ORDERED`) and a map with sorted keys
/// (`ARROW_FLAG_MAP_KEYS_SORTED`), each nullable and not.
macro_rules! flag_schema {
    ($schema:ident) => {{
        use $schema::{DataType, Field, Schema};
        let ordered = Field::new_dictionary("ordered", DataType::Int16, DataType::Utf8, false)
            .with_dict_is_ordered(true);
        let unordered = Field::new_dictionary("unordered", DataType::Int8, DataType::Utf8, true);
        let sorted = Field::new_map(
            "sorted",
            "entries",
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
            true,
            false,
        );
        let unsorted = Field::new_map(
            "unsorted",
            "entries",
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Utf8, false),
            false,
            true,
        );
        Schema::new(vec![ordered, unordered, sorted, unsorted])
    }};
}
