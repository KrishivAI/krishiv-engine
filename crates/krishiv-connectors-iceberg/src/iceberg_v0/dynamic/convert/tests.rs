// SPDX-License-Identifier: Apache-2.0
//! Conversions of every kind, and NULLs that rows can and cannot see.

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Float32Array, Int8Array, Int32Array, Int64Array, StringArray};

use super::*;

fn column(from: usize, check_null: bool, convert: Convert) -> Column {
    Column {
        from: Some(from),
        check_null,
        convert,
    }
}

fn batch(arrays: Vec<ArrayRef>) -> StructArray {
    let fields: Fields = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(format!("c{i}"), a.data_type().clone(), true))
        .collect();
    StructArray::try_new(fields, arrays, None).unwrap()
}

fn target(fields: Vec<Field>) -> Fields {
    fields.into()
}

fn refused(converted: &Converted) -> Vec<(u32, &str)> {
    converted
        .refused
        .iter()
        .map(|(row, c)| (*row, c.column.as_str()))
        .collect()
}

fn list_of(element: Field) -> DataType {
    DataType::List(Arc::new(element))
}

#[test]
fn columns_are_taken_by_position_widened_and_filled_with_null() {
    let rows = batch(vec![
        Arc::new(StringArray::from(vec![Some("a"), None])),
        Arc::new(Int32Array::from(vec![1, 2])),
        Arc::new(Int8Array::from(vec![-1, 7])),
        Arc::new(Float32Array::from(vec![0.5, 1.5])),
    ]);
    let to = target(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("gone", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("small", DataType::Int32, true),
        Field::new("ratio", DataType::Float64, true),
    ]);
    let columns = [
        column(1, false, Convert::Cast),
        Column {
            from: None,
            check_null: false,
            convert: Convert::Keep,
        },
        column(0, false, Convert::Keep),
        column(2, false, Convert::Cast),
        column(3, false, Convert::Cast),
    ];
    let done = convert(&to, &columns, &rows, "t").unwrap();
    assert!(done.refused.is_empty());
    let types: Vec<_> = done.batch.schema().fields().iter().cloned().collect();
    for (got, want) in types.iter().zip(to.iter()) {
        assert_eq!(
            (got.name(), got.data_type()),
            (want.name(), want.data_type())
        );
    }
    let b = &done.batch;
    assert_eq!(b.column(0).as_primitive::<Int64Type>().values(), &[1, 2]);
    assert_eq!(b.column(1).null_count(), 2);
    assert_eq!(b.column(2).as_string::<i32>().value(0), "a");
    assert!(b.column(2).is_null(1));
    assert_eq!(b.column(3).as_primitive::<Int32Type>().values(), &[-1, 7]);
}

#[test]
fn a_null_in_a_required_column_refuses_only_its_row() {
    let rows = batch(vec![
        Arc::new(Int64Array::from(vec![Some(1), None, Some(3), None])),
        Arc::new(StringArray::from(vec![Some("a"), None, None, Some("d")])),
    ]);
    let to = target(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]);
    let columns = [
        column(0, true, Convert::Keep),
        column(1, true, Convert::Keep),
    ];
    let done = convert(&to, &columns, &rows, "t").unwrap();
    // The first column of the table that forbids it is named.
    assert_eq!(refused(&done), [(1, "id"), (2, "name"), (3, "id")]);
    assert_eq!(done.refused[0].1.table, "NOT NULL");
    let ids = done.batch.column(0).as_primitive::<Int64Type>();
    assert_eq!(ids.values(), &[1]);
}

#[test]
fn a_batch_of_refused_rows_only_is_empty() {
    let rows = batch(vec![Arc::new(Int64Array::from(vec![None, None]))]);
    let to = target(vec![Field::new("id", DataType::Int64, false)]);
    let done = convert(&to, &[column(0, true, Convert::Keep)], &rows, "t").unwrap();
    assert_eq!(done.batch.num_rows(), 0);
    assert_eq!(done.refused.len(), 2);
}

#[test]
fn a_required_field_below_a_null_struct_is_not_a_null() {
    let inner: Fields = target(vec![Field::new("x", DataType::Int32, true)]);
    let x: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, None]));
    let s = StructArray::try_new(inner, vec![x], Some(vec![true, false, true].into())).unwrap();
    let rows = batch(vec![Arc::new(s)]);
    let to = target(vec![Field::new(
        "s",
        DataType::Struct(target(vec![Field::new("X", DataType::Int64, false)])),
        true,
    )]);
    let columns = [column(
        0,
        false,
        Convert::Struct(vec![column(0, true, Convert::Cast)]),
    )];
    let done = convert(&to, &columns, &rows, "t").unwrap();
    assert_eq!(refused(&done), [(2, "s.X")]);
    let s = done.batch.column(0).as_struct();
    assert_eq!((s.len(), s.is_null(0), s.is_null(1)), (2, false, true));
    assert_eq!(s.column(0).as_primitive::<Int64Type>().value(0), 1);
}

/// `[1, NULL]`, a NULL list over the element NULL, `[3]`, `[]`.
fn lists() -> ListArray {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, None, Some(3)]));
    let offsets = arrow_buffer::OffsetBuffer::new(vec![0, 2, 3, 4, 4].into());
    let nulls = Some(vec![true, false, true, true].into());
    let element = Arc::new(Field::new("item", DataType::Int32, true));
    ListArray::try_new(element, offsets, values, nulls).unwrap()
}

#[test]
fn list_elements_are_checked_only_in_lists_that_rows_have() {
    let to = target(vec![Field::new(
        "l",
        list_of(Field::new("element", DataType::Int64, false)),
        true,
    )]);
    let element = column(0, true, Convert::Cast);
    let columns = [column(0, false, Convert::List(Box::new(element)))];

    let done = convert(&to, &columns, &batch(vec![Arc::new(lists())]), "t").unwrap();
    assert_eq!(refused(&done), [(0, "l.element")]);
    let l = done.batch.column(0).as_list::<i32>();
    assert_eq!((l.len(), l.is_null(0)), (3, true));
    assert_eq!(l.value(1).as_primitive::<Int64Type>().values(), &[3]);
    assert_eq!(l.value(2).len(), 0);

    // The lists outside a slice hold NULLs too, and no row of the slice is refused for them.
    let sliced: ArrayRef = Arc::new(lists().slice(1, 3));
    let done = convert(&to, &columns, &batch(vec![sliced]), "t").unwrap();
    assert!(done.refused.is_empty());
    assert_eq!(done.batch.num_rows(), 3);
}

#[test]
fn a_list_below_a_null_struct_is_hidden_with_its_elements() {
    let l: ArrayRef = Arc::new(lists());
    let fields = target(vec![Field::new("l", l.data_type().clone(), true)]);
    let nulls = Some(vec![false, true, true, true].into());
    let s = StructArray::try_new(fields, vec![l], nulls).unwrap();
    let element = Field::new("element", DataType::Int32, false);
    let to = target(vec![Field::new(
        "s",
        DataType::Struct(target(vec![Field::new("l", list_of(element), true)])),
        true,
    )]);
    let element = column(0, true, Convert::Keep);
    let list = column(0, false, Convert::List(Box::new(element)));
    let columns = [column(0, false, Convert::Struct(vec![list]))];
    let done = convert(&to, &columns, &batch(vec![Arc::new(s)]), "t").unwrap();
    assert!(done.refused.is_empty());
    assert_eq!(done.batch.column(0).null_count(), 1);
}

#[test]
fn map_values_are_checked_and_widened() {
    let mut maps = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    maps.keys().append_value("a");
    maps.values().append_value(1);
    maps.append(true).unwrap();
    maps.keys().append_value("b");
    maps.values().append_null();
    maps.append(true).unwrap();
    maps.append(false).unwrap();
    let rows = batch(vec![Arc::new(maps.finish())]);
    let entries = DataType::Struct(target(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let entries = Arc::new(Field::new("key_value", entries, false));
    let to = target(vec![Field::new("m", DataType::Map(entries, false), true)]);
    let columns = [column(
        0,
        false,
        Convert::Map(
            Box::new(column(0, false, Convert::Keep)),
            Box::new(column(1, true, Convert::Cast)),
        ),
    )];
    let done = convert(&to, &columns, &rows, "t").unwrap();
    assert_eq!(refused(&done), [(1, "m.value")]);
    let m = done.batch.column(0).as_map();
    assert_eq!((m.len(), m.is_null(1)), (2, true));
    assert_eq!(m.values().as_primitive::<Int64Type>().values(), &[1]);
}

#[test]
fn structs_in_lists_take_the_tables_names() {
    let mut l = ListBuilder::new(arrow_array::builder::StructBuilder::from_fields(
        vec![Field::new("A", DataType::Int32, true)],
        1,
    ));
    l.values()
        .field_builder::<Int32Builder>(0)
        .unwrap()
        .append_value(5);
    l.values().append(true);
    l.append(true);
    let rows = batch(vec![Arc::new(l.finish())]);
    let fields = target(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let element = Field::new("element", DataType::Struct(fields), true);
    let to = target(vec![Field::new("l", list_of(element), true)]);
    let missing = Column {
        from: None,
        check_null: false,
        convert: Convert::Keep,
    };
    let element = Convert::Struct(vec![column(0, false, Convert::Keep), missing]);
    let columns = [column(
        0,
        false,
        Convert::List(Box::new(column(0, false, element))),
    )];
    let done = convert(&to, &columns, &rows, "t").unwrap();
    assert_eq!(done.batch.column(0).data_type(), to[0].data_type());
}

#[test]
fn a_table_without_columns_keeps_the_row_count() {
    let rows = batch(vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]);
    let done = convert(&Fields::empty(), &[], &rows, "t").unwrap();
    assert_eq!(done.batch.num_rows(), 3);
}

#[test]
fn a_fit_of_another_schema_is_an_error() {
    let rows = batch(vec![Arc::new(Int32Array::from(vec![1]))]);
    let to = target(vec![Field::new("a", DataType::Int32, true)]);
    assert!(convert(&to, &[], &rows, "t").is_err());
    assert!(convert(&to, &[column(4, false, Convert::Keep)], &rows, "t").is_err());
}

#[test]
fn strings_and_bytes_of_every_layout_are_taken() {
    let texts = [Some("a"), None, Some("a string that no view holds inline")];
    let text: ArrayRef = Arc::new(StringArray::from(texts.to_vec()));
    let layouts = [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ];
    let to = target(vec![
        Field::new("s", DataType::Utf8View, true),
        Field::new("b", DataType::BinaryView, true),
        Field::new(
            "l",
            list_of(Field::new("element", DataType::Utf8View, true)),
            true,
        ),
    ]);
    let cast = |array: &ArrayRef, t: &DataType| arrow_cast::cast(array, t).unwrap();
    let columns = [
        column(0, false, Convert::Keep),
        column(0, false, Convert::Keep),
        column(
            1,
            false,
            Convert::List(Box::new(column(0, false, Convert::Keep))),
        ),
    ];
    for layout in &layouts {
        let from = cast(&text, layout);
        let list = ListArray::new(
            Arc::new(Field::new("element", layout.clone(), true)),
            arrow_buffer::OffsetBuffer::from_lengths([1, 0, 2]),
            Arc::clone(&from),
            None,
        );
        let rows = batch(vec![from, Arc::new(list)]);
        let made = super::convert(&to, &columns, &rows, "t").unwrap();
        assert_eq!(
            made.batch.column(0),
            &cast(&text, &DataType::Utf8View),
            "{layout}"
        );
        assert_eq!(
            made.batch.column(1),
            &cast(&text, &DataType::BinaryView),
            "{layout}"
        );
        let values = made.batch.column(2).as_list::<i32>().values();
        assert_eq!(values, &cast(&text, &DataType::Utf8View), "{layout}");
    }

    // Bytes that are no text are an error, never NULL.
    let bytes: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![&[0xff_u8][..]]));
    let to = target(vec![Field::new("s", DataType::Utf8View, true)]);
    assert!(super::convert(&to, &columns[..1], &batch(vec![bytes]), "t").is_err());
}
