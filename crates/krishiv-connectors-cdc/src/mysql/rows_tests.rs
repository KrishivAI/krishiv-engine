// SPDX-License-Identifier: Apache-2.0
//! Tests of changes to Arrow rows.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int32Type, Int64Type};

use super::*;
use crate::mysql::event::Event;
use crate::mysql::event::written::{self, event, field, names};

fn map(optional: &[Vec<u8>]) -> TableMap {
    let body = written::table(7, "shop", "t", &[3, 15, 8], &[80, 0], &optional.concat());
    match crate::mysql::event::inner(&event(19, 0, 0, &body, false).into()) {
        Ok((_, Event::Table(map))) => map,
        other => panic!("{other:?}"),
    }
}

fn schema(key: bool) -> Arc<TableSchema> {
    let mut optional = vec![
        field(1, &[0b0100_0000]),
        field(2, &[45]),
        names(&["id", "name", "big"]),
    ];
    if key {
        optional.push(field(8, &[0]));
    }
    Arc::new(TableSchema::new(&map(&optional)).expect("schema"))
}

fn image(id: i32, name: Option<&str>, big: u64) -> Vec<u8> {
    let mut image = vec![if name.is_some() { 0 } else { 0b010 }];
    image.extend(id.to_le_bytes());
    if let Some(name) = name {
        image.push(u8::try_from(name.len()).expect("short"));
        image.extend(name.as_bytes());
    }
    image.extend(big.to_le_bytes());
    image
}

fn event_of(action: Action, images: &[Vec<u8>]) -> Rows {
    let (kind, body) = written::rows(7, action, 3, &images.concat());
    match crate::mysql::event::inner(&event(kind, 0, 0, &body, false).into()) {
        Ok((_, Event::Rows(rows))) => rows,
        other => panic!("{other:?}"),
    }
}

fn collect(schema: &Arc<TableSchema>, events: &[Rows]) -> RecordBatch {
    let mut rows = ChangeRows::new(schema);
    let mut number = 0;
    for event in events {
        for change in schema.changes(event).expect("full rows") {
            rows.push(&change.expect("a change"), Lsn(number), 5)
                .expect("fits");
            number += 1;
        }
    }
    assert!(rows.bytes() > 0);
    let batch = rows.finish().expect("a batch");
    assert_eq!((rows.len(), rows.bytes()), (0, 0));
    batch
}

fn kinds(batch: &RecordBatch) -> Vec<&str> {
    let column = batch.column_by_name(CHANGE_TYPE).expect("the column");
    column.as_string_view().iter().flatten().collect()
}

#[test]
fn every_row_of_an_event_becomes_a_row_with_its_values() {
    let schema = schema(true);
    let batch = collect(
        &schema,
        &[
            event_of(
                Action::Insert,
                &[image(1, Some("a"), u64::MAX), image(-2, None, 0)],
            ),
            event_of(Action::Delete, &[image(1, Some("a"), u64::MAX)]),
        ],
    );
    assert_eq!(kinds(&batch), ["insert", "insert", "delete"]);
    assert_eq!(
        batch.column(0).as_primitive::<Int32Type>().values(),
        &[1, -2, 1]
    );
    let text = batch.column(1).as_string_view();
    assert_eq!(
        text.iter().collect::<Vec<_>>(),
        [Some("a"), None, Some("a")]
    );
    assert_eq!(
        batch.column(2).as_primitive::<Decimal128Type>().value(0),
        i128::from(u64::MAX)
    );
    assert_eq!(
        batch.column(4).as_primitive::<Int64Type>().values(),
        &[0, 1, 2]
    );
    // The server logs every column, so none is ever named here.
    let unchanged = batch.column_by_name(UNCHANGED).expect("the column");
    assert_eq!(unchanged.null_count(), 0);
    assert!(
        unchanged
            .as_list::<i32>()
            .iter()
            .flatten()
            .all(|l| l.is_empty())
    );
}

#[test]
fn an_update_is_two_images_unless_the_key_changed_or_there_is_none() {
    let same = event_of(
        Action::Update,
        &[image(1, Some("a"), 0), image(1, Some("b"), 0)],
    );
    let moved = event_of(
        Action::Update,
        &[image(1, Some("a"), 0), image(2, Some("a"), 0)],
    );
    let keyed = collect(&schema(true), &[same.clone(), moved]);
    assert_eq!(
        kinds(&keyed),
        ["update_preimage", "update_postimage", "delete", "insert"]
    );
    assert_eq!(
        kinds(&collect(&schema(false), &[same])),
        ["delete", "insert"]
    );
}

#[test]
fn an_event_without_all_columns_is_refused() {
    let schema = schema(true);
    let full = event_of(Action::Update, &[image(1, None, 0), image(1, None, 1)]);
    let mut partial = full.clone();
    partial.after = vec![0b101].into();
    assert!(matches!(
        schema.changes(&partial),
        Err(RowError::Partial { .. })
    ));
    let mut partial = full.clone();
    partial.before = vec![0b001].into();
    assert!(matches!(
        schema.changes(&partial),
        Err(RowError::Partial { .. })
    ));
    let mut narrow = full;
    narrow.width = 2;
    assert!(matches!(
        schema.changes(&narrow),
        Err(RowError::Width {
            expected: 3,
            found: 2,
            ..
        })
    ));
}

#[test]
fn an_event_that_ends_inside_a_row_is_damaged_and_gives_no_value() {
    let schema = schema(true);
    let whole = [image(1, Some("secret"), 0), image(2, Some("b"), 0)].concat();
    for len in image(1, Some("secret"), 0).len() + 1..whole.len() {
        let event = event_of(Action::Insert, &[whole[..len].to_vec()]);
        let mut changes = schema.changes(&event).expect("full rows");
        assert!(changes.next().is_some_and(|change| change.is_ok()));
        let error = changes.next().expect("the rest").expect_err("cut off");
        assert!(matches!(error, RowError::Damaged { .. }), "{error}");
        assert!(!error.to_string().contains("secret"));
    }
}

#[test]
fn a_change_that_does_not_fit_leaves_no_half_row() {
    let schema = schema(true);
    let mut rows = ChangeRows::new(&schema);
    let short = Change(What::Insert(vec![Value::Number(1)]));
    assert!(matches!(
        rows.push(&short, Lsn(0), 0),
        Err(RowError::Width { .. })
    ));
    assert!(matches!(rows.finish(), Err(RowError::Broken { .. })));

    let mut rows = ChangeRows::new(&schema);
    let wide = Change(What::Insert(vec![
        Value::Number(1 << 40),
        Value::Null,
        Value::Null,
    ]));
    assert!(matches!(
        rows.push(&wide, Lsn(0), 0),
        Err(RowError::Value { .. })
    ));
}

#[test]
fn a_column_with_the_name_of_an_added_one_is_refused() {
    let map = map(&[
        field(1, &[0]),
        field(2, &[45]),
        names(&["id", SEQUENCE, "big"]),
    ]);
    assert!(matches!(
        TableSchema::new(&map),
        Err(RowError::ReservedName { table, column }) if table == "shop.t" && column == SEQUENCE
    ));
}
