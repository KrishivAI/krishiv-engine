// SPDX-License-Identifier: Apache-2.0
//! Iceberg's initial defaults, `fixed` and `uuid` in the schema mapping (split from `tests.rs`
//! for its size).

use super::*;

/// A field the file lacks reads as its initial default, at every depth; a NULL parent stays NULL,
/// and no predicate on such a field reaches the file.
#[test]
fn missing_fields_read_as_their_initial_default() {
    let with_default = |name: &str, v: i32| {
        let text = crate::default_text(&crate::ScalarValue::Int32(v)).unwrap();
        f(name, DataType::Int32).with_metadata([(crate::INITIAL_DEFAULT_KEY.to_owned(), text)])
    };
    let old = Fields::from(vec![f("x", DataType::Int32)]);
    let new = Fields::from(vec![f("x", DataType::Int32), with_default("d", 7)]);
    let list = |of: &Fields| DataType::List(Arc::new(f("item", DataType::Struct(of.clone()))));
    let entries = |of: &Fields| {
        Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            f("value", DataType::Struct(of.clone())),
        ])
    };
    let entry = |of: &Fields| Arc::new(Field::new("entries", DataType::Struct(entries(of)), false));
    let file = schema(vec![
        f("s", DataType::Struct(old.clone())),
        f("l", list(&old)),
        f("m", DataType::Map(entry(&old), false)),
    ]);
    let table = schema(vec![
        f("s", DataType::Struct(new.clone())),
        f("l", list(&new)),
        f("m", DataType::Map(entry(&new), false)),
        with_default("top", 9),
        f("none", DataType::Int32),
    ]);
    let m = mapper(&table, &file, by_name()).unwrap();
    let nine = PushdownExpr::Cmp {
        column: col("top"),
        op: CmpOp::Eq,
        value: ScalarValue::Int32(9),
        collation: Collation::Utf8Binary,
    };
    assert_eq!(m.map_predicate(&nine), None);

    let nulls = || Some(arrow_buffer::NullBuffer::from(vec![true, false]));
    let structs = || {
        let x: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        StructArray::new(old.clone(), vec![x], nulls())
    };
    let DataType::List(item) = list(&old) else {
        unreachable!()
    };
    let lists = arrow_array::ListArray::new(
        item,
        arrow_buffer::OffsetBuffer::from_lengths([2, 0]),
        Arc::new(structs()),
        None,
    );
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let maps = MapArray::new(
        entry(&old),
        OffsetBuffer::from_lengths([2, 0]),
        StructArray::new(entries(&old), vec![keys, Arc::new(structs())], None),
        None,
        false,
    );
    let columns: Vec<ArrayRef> = vec![Arc::new(structs()), Arc::new(lists), Arc::new(maps)];
    let batch = RecordBatch::try_new(file, columns).unwrap();
    let out = m.map_batch(&batch).unwrap();

    let filled = |a: &StructArray| {
        assert_eq!((a.is_null(0), a.is_null(1)), (false, true));
        let d = a.column_by_name("d").unwrap();
        assert_eq!(
            d.as_primitive::<arrow_array::types::Int32Type>().value(0),
            7
        );
    };
    filled(out.column(0).as_struct());
    filled(out.column(1).as_list::<i32>().value(0).as_struct());
    filled(out.column(2).as_map().values().as_struct());
    let top: ArrayRef = Arc::new(Int32Array::from(vec![9, 9]));
    assert_eq!(out.column(3), &top);
    assert_eq!(out.column(4).null_count(), 2);
}

/// Iceberg's `fixed` reads as `binary` and its `uuid` as text, at any depth, where columns are matched by field id;
/// a table matched by name has no such string column. No comparison is pushed onto either.
#[test]
fn fixed_length_bytes_read_as_binary_and_uuid_text() {
    use arrow_array::FixedSizeBinaryArray;
    let id = |n: &str, dt: DataType, i: &str| {
        f(n, dt).with_metadata(HashMap::from([(FIELD_ID_KEY.to_owned(), i.to_owned())]))
    };
    let fixed = |values: Vec<Option<Vec<u8>>>, n: i32| -> ArrayRef {
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), n).unwrap(),
        )
    };
    let uuids = || {
        let v: Vec<u8> = (0..16).map(|b| b * 17).collect();
        fixed(vec![Some(v), None], 16)
    };
    let text = "00112233-4455-6677-8899-aabbccddeeff";
    let nested = |leaf: DataType| Fields::from(vec![id("u", leaf, "4")]);
    let file = schema(vec![
        id("u", DataType::FixedSizeBinary(16), "1"),
        id("x", DataType::FixedSizeBinary(4), "2"),
        id(
            "s",
            DataType::Struct(nested(DataType::FixedSizeBinary(16))),
            "3",
        ),
    ]);
    let s = StructArray::new(nested(DataType::FixedSizeBinary(16)), vec![uuids()], None);
    let batch = RecordBatch::try_new(
        Arc::clone(&file),
        vec![
            uuids(),
            fixed(vec![Some(vec![0, 1, 254, 255]), None], 4),
            Arc::new(s),
        ],
    )
    .unwrap();
    let table = schema(vec![
        id("u", DataType::Utf8, "1"),
        id("x", DataType::Binary, "2"),
        id("s", DataType::Struct(nested(DataType::Utf8)), "3"),
    ]);
    let m = mapper(&table, &file, FieldMapping::FieldId).unwrap();
    let out = m
        .map_batch(&project(
            &batch,
            &m.file_request(&ScanRequest::all(Arc::clone(&table))),
        ))
        .unwrap();
    let u = out.column(0).as_string::<i32>();
    assert_eq!(u.iter().collect::<Vec<_>>(), [Some(text), None]);
    let x = out.column(1).as_binary::<i32>();
    let bytes: &[u8] = &[0, 1, 254, 255];
    assert_eq!(x.iter().collect::<Vec<_>>(), [Some(bytes), None]);
    let s = out.column(2).as_struct().column(0).as_string::<i32>();
    assert_eq!(s.iter().collect::<Vec<_>>(), [Some(text), None]);

    let equal = PushdownExpr::Cmp {
        column: col("u"),
        op: CmpOp::Eq,
        value: ScalarValue::Utf8(text.into()),
        collation: Collation::Utf8Binary,
    };
    assert_eq!(m.map_predicate(&equal), None);

    let by_name = mapper(&table, &file, by_name());
    assert!(
        by_name.is_err(),
        "a string over fixed-length bytes, by name"
    );
}
