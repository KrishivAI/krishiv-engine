// SPDX-License-Identifier: Apache-2.0
//! What a row looks like in the dead letter table.

use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{StringArray, StructArray};
use arrow_schema::Field;
use krishiv_kernels::cast::FixedOffset;
use krishiv_kernels::variant::VariantColumnBuilder;

use super::*;

fn dead(rows: &[u32]) -> Vec<Dead> {
    let of = |&row: &u32| Dead {
        row,
        reason: format!("reason {row}"),
    };
    rows.iter().map(of).collect()
}

fn write(names: &ArrayRef, source: Source<'_>, of: &[Dead]) -> RecordBatch {
    let written = Written {
        epoch: 7,
        at_micros: 1_000_001,
        json: &JsonOptions::default(),
        zone: &FixedOffset(0),
    };
    rows(names, source, of, &written).unwrap()
}

fn strings(batch: &RecordBatch, column: usize) -> Vec<Option<&str>> {
    batch.column(column).as_string_view().iter().collect()
}

fn names() -> ArrayRef {
    Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]))
}

#[test]
fn a_json_payload_is_kept_as_it_came() {
    let payload: ArrayRef = Arc::new(StringArray::from(vec![Some("{x"), Some("{ }"), None]));
    let batch = write(&names(), Source::Payload(&payload), &dead(&[0, 1, 2]));
    assert_eq!(strings(&batch, 0), [Some("a"), None, Some("c")]);
    assert_eq!(strings(&batch, 1)[2], Some("reason 2"));
    assert_eq!(strings(&batch, 2), [Some("{x"), Some("{ }"), None]);
    let epochs = batch.column(3).as_primitive::<Int64Type>();
    assert_eq!(epochs.values(), &[7, 7, 7]);
    let at = batch.column(4).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(at.values(), &[1_000_001; 3]);
    assert_eq!(*batch.column(4).data_type(), DataType::Timestamp.to_arrow());
}

#[test]
fn typed_rows_become_one_json_object() {
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let notes: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "z\""]));
    let columns: ArrayRef = Arc::new(StructArray::from(vec![
        (Arc::new(Field::new("id", ArrowType::Int64, true)), ids),
        (Arc::new(Field::new("note", ArrowType::Utf8, true)), notes),
    ]));
    let batch = write(&names(), Source::Columns(&columns), &dead(&[2, 0]));
    assert_eq!(strings(&batch, 0), [Some("c"), Some("a")]);
    assert_eq!(
        strings(&batch, 2),
        [
            Some(r#"{"id":3,"note":"z\""}"#),
            Some(r#"{"id":1,"note":"x"}"#)
        ]
    );
}

#[test]
fn a_malformed_variant_is_kept_as_its_bytes() {
    let mut values = VariantColumnBuilder::with_capacity(3);
    // The variant v1 encoding: no names, and the value `true`.
    values.append(&[1, 0, 0], &[0b0000_0100]);
    // An object header without its body.
    values.append(&[1, 0, 0], &[0b0000_0010]);
    values.append_null();
    let payload = values.finish().unwrap();
    let batch = write(&names(), Source::Payload(&payload), &dead(&[0, 1, 2]));
    assert_eq!(
        strings(&batch, 2),
        [
            Some("true"),
            Some(r#"{"metadata":"010000","value":"02"}"#),
            None
        ]
    );
}

#[test]
fn no_rows_give_an_empty_batch() {
    let payload: ArrayRef = Arc::new(StringArray::from(vec!["{}"; 3]));
    let batch = write(&names(), Source::Payload(&payload), &[]);
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.num_columns(), 5);
}
