// SPDX-License-Identifier: Apache-2.0
//! Rows to Kafka records: topic, column types, headers and null values.
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{BinaryArray, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Fields, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_types::batch::Weights;
use krishiv_types::{StructField, StructType};

use super::*;

fn schema(fields: &[(&str, DataType)]) -> StructType {
    StructType::new(
        fields
            .iter()
            .map(|(name, t)| StructField::new(*name, t.clone(), true))
            .collect::<Vec<_>>(),
    )
}

/// The message of a refused layout; Spark raises them all as one class.
fn message(fields: &[(&str, DataType)], topic: Option<&str>) -> String {
    let e = RowLayout::new(&schema(fields), topic).err().unwrap();
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp3080, "{e}");
    e.to_string()
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Batch {
    Batch::new(
        RecordBatch::try_from_iter_with_nullable(
            columns.into_iter().map(|(name, a)| (name, a, true)),
        )
        .unwrap(),
    )
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// One row of headers per item; `None` is a null array, a `None` entry a null struct.
type HeaderRow<'a> = Option<Vec<Option<(Option<&'a str>, Option<&'a [u8]>)>>>;

fn header_column(rows: &[HeaderRow<'_>]) -> ArrayRef {
    let fields = Fields::from(vec![
        Field::new("key", ArrowType::Utf8, true),
        Field::new("value", ArrowType::Binary, true),
    ]);
    let entry = StructBuilder::new(
        fields,
        vec![
            Box::new(StringBuilder::new()),
            Box::new(BinaryBuilder::new()),
        ],
    );
    let mut list = ListBuilder::new(entry);
    for row in rows {
        for header in row.iter().flatten() {
            let (key, value) = header.unwrap_or((None, None));
            let entry = list.values();
            entry
                .field_builder::<StringBuilder>(0)
                .unwrap()
                .append_option(key);
            entry
                .field_builder::<BinaryBuilder>(1)
                .unwrap()
                .append_option(value);
            entry.append(header.is_some());
        }
        list.append(row.is_some());
    }
    Arc::new(list.finish())
}

#[test]
fn a_topic_is_needed_before_anything_else() {
    assert!(message(&[], None).contains(
        "topic option required when no 'topic' attribute is present. Use the topic option for \
         setting a topic."
    ));
    assert!(message(&[], Some("t")).contains("Required attribute 'value' not found"));
}

#[test]
fn wrong_types_are_refused_in_sparks_order() {
    let int = DataType::Integer;
    let all = [
        ("partition", DataType::String),
        ("headers", int.clone()),
        ("value", int.clone()),
        ("key", int.clone()),
        ("topic", int),
    ];
    for (skip, name, wanted) in [
        (0, "topic", "topic must be a(n) string"),
        (1, "key", "key must be a(n) string or binary"),
        (2, "value", "value must be a(n) string or binary"),
        (3, "headers", "headers must be a(n) array<struct<"),
        (4, "partition", "partition must be a(n) int"),
    ] {
        // The first `skip` columns in the order of the checks get the right type.
        let right = |n: &str| match n {
            "headers" => crate::factory::headers_type(),
            _ => DataType::String,
        };
        let order = ["topic", "key", "value", "headers"];
        let fields: Vec<_> = all
            .iter()
            .map(|(n, t)| {
                let fixed = order.iter().take(skip).any(|o| o == n);
                (*n, if fixed { right(n) } else { t.clone() })
            })
            .collect();
        let text = message(&fields, None);
        assert!(
            text.contains(&format!("{name} attribute unsupported type")) && text.contains(wanted),
            "{name}: {text}"
        );
    }
}

#[test]
fn rows_become_records() {
    let layout = RowLayout::new(
        &schema(&[
            ("topic", DataType::String),
            ("key", DataType::String),
            ("value", DataType::Binary),
            ("partition", DataType::Integer),
            ("other", DataType::Integer),
        ]),
        None,
    )
    .unwrap();
    assert_eq!(layout.fixed_topic(), None);
    let rows = layout
        .rows(&batch(vec![
            ("topic", strings(&[Some("a"), Some("b"), None])),
            ("key", strings(&[Some("k"), None, None])),
            (
                "value",
                Arc::new(BinaryArray::from(vec![None, Some(&b"v"[..]), None])),
            ),
            (
                "partition",
                Arc::new(Int32Array::from(vec![Some(3), None, None])),
            ),
            ("other", Arc::new(Int32Array::from(vec![1, 2, 3]))),
        ]))
        .unwrap();
    assert_eq!(rows.len(), 3);
    let first = rows.record(0).unwrap();
    assert_eq!((first.topic.as_str(), first.partition), ("a", Some(3)));
    assert_eq!(first.key.as_deref(), Some(&b"k"[..]));
    assert!(first.value.is_none());
    let second = rows.record(1).unwrap();
    assert_eq!((second.topic.as_str(), second.partition), ("b", None));
    assert!(second.key.is_none());
    assert_eq!(second.value.as_deref(), Some(&b"v"[..]));
    let e = rows.record(2).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KafkaNullTopicInData);
}

#[test]
fn the_topic_option_wins_over_the_column() {
    let layout = RowLayout::new(
        &schema(&[("topic", DataType::String), ("value", DataType::String)]),
        Some("fixed"),
    )
    .unwrap();
    assert_eq!(layout.fixed_topic(), Some("fixed"));
    let rows = layout
        .rows(&batch(vec![
            ("topic", strings(&[None])),
            ("value", strings(&[Some("v")])),
        ]))
        .unwrap();
    assert_eq!(rows.record(0).unwrap().topic, "fixed");
}

fn header_rows(rows: &[HeaderRow<'_>]) -> Rows {
    let values = strings(&vec![Some("v"); rows.len()]);
    RowLayout::new(
        &schema(&[
            ("value", DataType::String),
            ("headers", crate::factory::headers_type()),
        ]),
        Some("t"),
    )
    .unwrap()
    .rows(&batch(vec![
        ("value", values),
        ("headers", header_column(rows)),
    ]))
    .unwrap()
}

#[test]
fn headers_keep_order_duplicates_and_null_values() {
    let rows = header_rows(&[
        Some(vec![Some((Some("h"), Some(b"1"))), Some((Some("h"), None))]),
        None,
        Some(vec![]),
    ]);
    let headers = rows.record(0).unwrap().headers;
    let expected = Headers::from(vec![
        ("h".to_owned(), Some(b"1".to_vec().into())),
        ("h".to_owned(), None),
    ]);
    assert_eq!(headers, expected);
    for row in 1..3 {
        assert_eq!(rows.record(row).unwrap().headers, Headers::new());
    }
}

#[test]
fn a_null_header_or_key_is_refused() {
    let rows = header_rows(&[Some(vec![None]), Some(vec![Some((None, Some(b"1")))])]);
    for row in 0..2 {
        let text = rows.record(row).unwrap_err().to_string();
        assert!(
            text.contains("headers attribute holds a null header or a header with a null key"),
            "{text}"
        );
    }
}

#[test]
fn weighted_rows_are_refused() {
    let layout = RowLayout::new(&schema(&[("value", DataType::String)]), Some("t")).unwrap();
    let data = batch(vec![("value", strings(&[Some("v")]))]).into_parts().0;
    let weighted = Batch::with_weights(data, Weights::Const(-1)).unwrap();
    let text = layout.rows(&weighted).err().unwrap().to_string();
    assert!(text.contains("rows with weights"), "{text}");
}

#[test]
fn an_empty_batch_has_no_records() {
    let layout = RowLayout::new(&schema(&[("value", DataType::String)]), Some("t")).unwrap();
    let empty = Batch::new(RecordBatch::new_empty(Arc::new(Schema::new(vec![
        Field::new("value", ArrowType::Utf8, true),
    ]))));
    assert_eq!(layout.rows(&empty).unwrap().len(), 0);
}
