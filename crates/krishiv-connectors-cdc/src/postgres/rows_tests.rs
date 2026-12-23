// SPDX-License-Identifier: Apache-2.0
//! Rows from made-up changes and from the recording of a real server.

use std::collections::HashMap;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use bytes::Bytes;

use super::super::pgoutput::{Column, Message, ReplicaIdentity};
use super::*;

const BIGINT: u32 = 20;
const INT: u32 = 23;
const TEXT: u32 = 25;

/// A table `public.t`; a `*` after a name marks a key column.
fn table(columns: &[(&str, u32)]) -> Relation {
    Relation {
        id: 1,
        schema: "public".to_owned(),
        name: "t".to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: columns
            .iter()
            .map(|(name, type_id)| Column {
                name: name.trim_end_matches('*').to_owned(),
                key: name.ends_with('*'),
                type_id: *type_id,
                type_modifier: -1,
            })
            .collect(),
    }
}

fn rows(columns: &[(&str, u32)]) -> ChangeRows {
    ChangeRows::new(TableSchema::new(&table(columns)).unwrap())
}

/// `~` is NULL and `=` is "not sent", as in the golden test.
fn values(texts: &[&str]) -> Vec<Value> {
    texts
        .iter()
        .map(|t| match *t {
            "~" => Value::Null,
            "=" => Value::Unchanged,
            t => Value::Text(Bytes::copy_from_slice(t.as_bytes())),
        })
        .collect()
}

/// Each row as `<change type> <change lsn> <id>,<text> [<unchanged>]`, for a spooled batch of an integer-like
/// column and a text column.
fn show(batch: &RecordBatch) -> Vec<String> {
    let id = batch.column(0);
    let ids: Vec<Option<i64>> = match id.data_type() {
        ArrowType::Int64 => id.as_primitive::<Int64Type>().iter().collect(),
        _ => id
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
    };
    let text = batch.column(1).as_string_view();
    let kind = batch.column(2).as_string_view();
    let lsn = batch.column(3).as_primitive::<Int64Type>();
    let unchanged = batch.column(5).as_list::<i32>();
    (0..batch.num_rows())
        .map(|i| {
            let id = ids[i].map_or("~".to_owned(), |v| v.to_string());
            let text = if text.is_valid(i) { text.value(i) } else { "~" };
            let names = unchanged.value(i);
            let names: Vec<_> = names.as_string_view().iter().flatten().collect();
            format!(
                "{} {} {id},{text} [{}]",
                kind.value(i),
                lsn.value(i),
                names.join(",")
            )
        })
        .collect()
}

#[test]
fn a_key_that_changes_three_times_gives_a_row_before_and_after_each_time() {
    let mut rows = rows(&[("id*", BIGINT), ("v", TEXT)]);
    for (lsn, from, to) in [(10, "1", "2"), (20, "2", "3"), (30, "3", "4")] {
        let old = OldRow::Key(values(&[from, "~"]));
        rows.push(Change::Update(Some(&old), &values(&[to, "x"])), Lsn(lsn), 0)
            .unwrap();
    }
    assert_eq!(rows.len(), 6);
    assert_eq!(
        show(&rows.finish().unwrap()),
        [
            "update_preimage 10 1,~ [v]",
            "update_postimage 10 2,x []",
            "update_preimage 20 2,~ [v]",
            "update_postimage 20 3,x []",
            "update_preimage 30 3,~ [v]",
            "update_postimage 30 4,x []",
        ]
    );
}

#[test]
fn null_and_not_sent_are_told_apart() {
    let mut rows = rows(&[("id*", BIGINT), ("v", TEXT)]);
    let key = OldRow::Key(values(&["1", "~"]));
    let full = OldRow::Full(values(&["1", "~"]));
    let changes = [
        Change::Insert(&values(&["1", "~"])),
        Change::Update(None, &values(&["1", "="])),
        Change::Delete(&key),
        Change::Delete(&full),
    ]
    .map(|c| rows.push(c, Lsn(5), 0));
    assert!(changes.iter().all(Result::is_ok));
    assert_eq!(
        show(&rows.finish().unwrap()),
        [
            "insert 5 1,~ []",
            "update_postimage 5 1,~ [v]",
            "delete 5 1,~ [v]",
            "delete 5 1,~ []",
        ]
    );
}

#[test]
fn a_value_left_out_is_taken_from_a_full_old_row_only() {
    let mut rows = rows(&[("id*", BIGINT), ("v", TEXT)]);
    let new = values(&["2", "="]);
    let full = OldRow::Full(values(&["1", "large"]));
    let key = OldRow::Key(values(&["1", "~"]));
    rows.push(Change::Update(Some(&full), &new), Lsn(1), 0)
        .unwrap();
    rows.push(Change::Update(Some(&key), &new), Lsn(2), 0)
        .unwrap();
    assert_eq!(
        show(&rows.finish().unwrap()),
        [
            "update_preimage 1 1,large []",
            "update_postimage 1 2,large []",
            "update_preimage 2 1,~ [v]",
            "update_postimage 2 2,~ [v]",
        ]
    );
}

#[test]
fn every_supported_type_is_read() {
    let mut rows = rows(&[
        ("b", 16),
        ("i2", 21),
        ("i4", INT),
        ("i8", BIGINT),
        ("f4", 700),
        ("f8", 701),
        ("s", TEXT),
        ("c", 1042),
        ("vc", 1043),
    ]);
    for row in [
        [
            "t",
            "-32768",
            "-2147483648",
            "-9223372036854775808",
            "1.1",
            "0.1",
            "",
            "ab  ",
            "é",
        ],
        [
            "f",
            "32767",
            "2147483647",
            "9223372036854775807",
            "-Infinity",
            "NaN",
            "a",
            "b",
            "c",
        ],
    ] {
        rows.push(Change::Insert(&values(&row)), Lsn(1), 0).unwrap();
    }
    rows.push(Change::Insert(&values(&["~"; 9])), Lsn(1), 0)
        .unwrap();
    let batch = rows.finish().unwrap();

    let b = batch.column(0).as_boolean();
    assert_eq!((b.value(0), b.value(1)), (true, false));
    assert_eq!(
        batch.column(1).as_primitive::<Int16Type>().values()[..2],
        [i16::MIN, i16::MAX]
    );
    assert_eq!(
        batch.column(2).as_primitive::<Int32Type>().values()[..2],
        [i32::MIN, i32::MAX]
    );
    assert_eq!(
        batch.column(3).as_primitive::<Int64Type>().values()[..2],
        [i64::MIN, i64::MAX]
    );
    let f4 = batch.column(4).as_primitive::<Float32Type>();
    assert_eq!(f4.value(0).to_bits(), 1.1_f32.to_bits());
    assert_eq!(f4.value(1).to_bits(), f32::NEG_INFINITY.to_bits());
    let f8 = batch.column(5).as_primitive::<Float64Type>();
    assert_eq!(f8.value(0).to_bits(), 0.1_f64.to_bits());
    assert!(f8.value(1).is_nan());
    let text = |i: usize| batch.column(i).as_string_view().value(0).to_owned();
    assert_eq!([text(6), text(7), text(8)], ["", "ab  ", "é"]);
    assert!((0..9).all(|i| batch.column(i).is_null(2)));
}

#[test]
fn tables_that_cannot_be_rows_are_named() {
    let error = |columns: &[(&str, u32)]| TableSchema::new(&table(columns)).unwrap_err();
    assert_eq!(
        error(&[("id*", BIGINT), ("price", 1700)]).to_string(),
        "column `price` of `public.t` has a type that is not supported (type id 1700)"
    );
    for name in [
        "_change_type",
        "_Sequence",
        "_UNCHANGED",
        "_change_lsn",
        "_commit_ts",
    ] {
        assert!(
            matches!(error(&[(name, INT)]), RowError::ReservedName { column, .. } if column == name)
        );
    }
}

#[test]
fn a_bad_value_is_not_shown_and_spoils_the_rows() {
    for (type_id, bad) in [
        (16, "true"),
        (21, "32768"),
        (INT, "secret"),
        (BIGINT, ""),
        (701, "secret"),
    ] {
        let mut rows = rows(&[("v", type_id)]);
        let error = rows
            .push(Change::Insert(&values(&[bad])), Lsn(1), 0)
            .unwrap_err();
        assert!(matches!(&error, RowError::Value { column, .. } if column == "v"));
        assert!(!error.to_string().contains("secret"));
        // The columns may now have different lengths.
        assert!(matches!(rows.finish(), Err(RowError::Broken { .. })));
        let next = rows.push(Change::Insert(&values(&["~"])), Lsn(2), 0);
        assert!(matches!(next, Err(RowError::Broken { .. })));
    }
    for bad in [
        Value::Text(Bytes::from_static(b"\xff")),
        Value::Binary(Bytes::from_static(b"a")),
    ] {
        let mut rows = rows(&[("v", TEXT)]);
        let error = rows.push(Change::Insert(&[bad]), Lsn(1), 0);
        assert!(matches!(error, Err(RowError::Value { .. })));
    }
}

#[test]
fn a_row_of_another_width_or_out_of_range_is_refused() {
    let push = |row: &[&str], lsn, time| {
        rows(&[("a", INT), ("b", INT)])
            .push(Change::Insert(&values(row)), lsn, time)
            .unwrap_err()
    };
    for row in [&["1"][..], &["1", "2", "3"]] {
        assert!(matches!(
            push(row, Lsn(1), 0),
            RowError::Width { expected: 2, found, .. } if found == row.len()
        ));
    }
    let row = ["1", "2"];
    assert!(matches!(
        push(&row, Lsn(1 << 63), 0),
        RowError::Sequence { .. }
    ));
    assert!(matches!(
        push(&row, Lsn(1), i64::MAX),
        RowError::Sequence { .. }
    ));
}

#[test]
fn finishing_starts_over() {
    let mut rows = rows(&[("id*", BIGINT), ("v", TEXT)]);
    assert_eq!(rows.finish().unwrap().num_rows(), 0);
    for _ in 0..2 {
        assert!(rows.is_empty());
        assert_eq!(rows.bytes(), 0);
        rows.push(Change::Insert(&values(&["1", "abc"])), Lsn(1), 0)
            .unwrap();
        let small = rows.bytes();
        let large = "x".repeat(1000);
        rows.push(Change::Insert(&values(&["1", &large])), Lsn(1), 0)
            .unwrap();
        assert!(rows.bytes() >= small + 1000);
        assert_eq!(rows.finish().unwrap().num_rows(), 2);
    }
}

#[test]
fn completing_adds_the_end_of_each_transaction() {
    let mut rows = rows(&[("id*", BIGINT), ("v", TEXT)]);
    // One second after 2000-01-01.
    for lsn in [10, 20, 30] {
        rows.push(Change::Insert(&values(&["1", "a"])), Lsn(lsn), 1_000_000)
            .unwrap();
    }
    let schema = rows.schema().clone();
    let spooled = rows.finish().unwrap();
    assert_eq!(spooled.schema_ref(), schema.spooled());

    let batch = schema
        .complete(&spooled, [(2, Lsn(25)), (0, Lsn(26)), (1, Lsn(35))])
        .unwrap();
    assert_eq!(batch.schema_ref(), schema.rows());
    let names: Vec<_> = schema.rows().fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, ["id", "v", CHANGE_TYPE, SEQUENCE, UNCHANGED]);
    let sequence = batch.column(3).as_struct();
    assert_eq!(sequence.column_names(), [COMMIT_LSN, CHANGE_LSN, COMMIT_TS]);
    let longs = |i: usize| {
        sequence
            .column(i)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    };
    assert_eq!(longs(0), [25, 25, 35]);
    assert_eq!(longs(1), [10, 20, 30]);
    let time = sequence
        .column(2)
        .as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), 946_684_801_000_000);

    for ends in [
        vec![(2, Lsn(25))],
        vec![(4, Lsn(25))],
        vec![(3, Lsn(1 << 63))],
    ] {
        assert!(schema.complete(&spooled, ends).is_err());
    }
    let other = TableSchema::new(&table(&[("id*", INT), ("v", TEXT)])).unwrap();
    assert!(other.complete(&spooled, [(3, Lsn(25))]).is_err());
}

#[test]
fn a_query_reads_files_from_before_and_after_a_column_came_and_went() {
    let schema = |columns: &[(&str, u32)]| TableSchema::new(&table(columns)).unwrap();
    let old = schema(&[("id*", BIGINT), ("v", TEXT)]);
    let both = schema(&[("id*", BIGINT), ("v", TEXT), ("w", INT)]);
    let without = schema(&[("id*", BIGINT), ("w", INT)]);

    let Fit::NewColumns(merged) = fit(both.rows(), old.rows()) else {
        panic!("`w` is new");
    };
    assert_eq!(&merged, both.rows());
    let Fit::NewColumns(merged) = fit(without.rows(), old.rows()) else {
        panic!("`w` is new");
    };
    assert_eq!(
        &merged,
        both.rows(),
        "a column that went stays in the query"
    );
    for file in [&old, &both, &without] {
        assert!(matches!(fit(file.rows(), both.rows()), Fit::Fits));
    }
    let other = schema(&[("id*", BIGINT), ("v", INT)]);
    let Fit::OtherType { column, .. } = fit(other.rows(), old.rows()) else {
        panic!("`v` has another type");
    };
    assert_eq!(column, "v");

    let mut rows = rows(&[("id*", BIGINT), ("w", INT)]);
    rows.push(Change::Insert(&values(&["1", "7"])), Lsn(10), 0)
        .unwrap();
    let spooled = rows.finish().unwrap();
    let batch = complete(both.rows(), &spooled, [(1, Lsn(11))]).unwrap();
    assert_eq!(batch.schema_ref(), both.rows());
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().values(), &[1]);
    assert!(batch.column(1).is_null(0));
    assert!(batch.column(2).is_valid(0));
    // It must not lose `w` without a word.
    assert!(complete(old.rows(), &spooled, [(1, Lsn(11))]).is_err());
}

/// The rows of one table of `tests/data/pgoutput-16.txt`, or why it has none.
#[expect(
    clippy::unwrap_in_result,
    reason = "a broken recording fails the test; the result is the decoder's"
)]
fn recorded(name: &str) -> Result<Vec<String>, RowError> {
    let mut names = HashMap::new();
    let mut rows: Option<ChangeRows> = None;
    let mut time = 0;
    let mut out = Vec::new();
    for line in include_str!("../../tests/data/pgoutput-16.txt").lines() {
        let (lsn, hex) = line.split_once(' ').unwrap();
        let lsn: Lsn = lsn.parse().unwrap();
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let message = Message::decode(bytes.into()).unwrap();
        let (relation, change) = match &message {
            Message::Begin { time: t, .. } => {
                time = *t;
                continue;
            }
            Message::Relation(r) => {
                names.insert(r.id, r.name.clone());
                if r.name == name {
                    let schema = TableSchema::new(r)?;
                    if let Some(mut before) = rows.replace(ChangeRows::new(schema)) {
                        out.push(before.finish()?);
                    }
                }
                continue;
            }
            Message::Insert { relation, new } => (relation, Change::Insert(new)),
            Message::Update { relation, old, new } => (relation, Change::Update(old.as_ref(), new)),
            Message::Delete { relation, old } => (relation, Change::Delete(old)),
            _ => continue,
        };
        if names[relation] == name {
            rows.as_mut().unwrap().push(change, lsn, time)?;
        }
    }
    out.push(rows.unwrap().finish()?);
    // Without the position, which differs in every recording.
    Ok(out
        .iter()
        .flat_map(show)
        .map(|row| {
            let mut parts = row.splitn(3, ' ');
            let (kind, _, rest) = (parts.next(), parts.next(), parts.next());
            format!("{} {}", kind.unwrap(), rest.unwrap())
        })
        .collect())
}

#[test]
fn a_recorded_table_with_a_full_replica_identity_gives_its_rows() {
    let rows = recorded("f").unwrap();
    assert_eq!(
        rows,
        [
            "insert 1,one []",
            "update_preimage 1,one []",
            "update_postimage 1,two []",
            "delete 1,two []",
        ]
    );
}

#[test]
fn a_recorded_table_with_a_numeric_column_is_refused() {
    assert!(matches!(
        recorded("t"),
        Err(RowError::UnsupportedType { type_id: 1700, .. })
    ));
}

/// A new column can be a renamed one only in the place of one that is gone.
#[test]
fn a_possible_rename_is_told_from_a_drop_and_an_add() {
    let renamed = |old: &str, new: &str| {
        let schema = |names: &str| {
            let columns: Vec<_> = names.split(' ').map(|n| (n, TEXT)).collect();
            TableSchema::new(&table(&columns)).unwrap()
        };
        let (new, old) = (schema(new), schema(old));
        let found = new.renamed(&old);
        found.map(|(new, old)| format!("{old} {new}"))
    };
    assert_eq!(renamed("id* a b", "id* a b"), None);
    assert_eq!(renamed("id* a b", "id* a b c"), None);
    assert_eq!(renamed("id* a b", "id* b"), None);
    // `a` is gone from before `b`, and `c` comes after it.
    assert_eq!(renamed("id* a b", "id* b c"), None);
    assert_eq!(renamed("id* a b", "id* c b").as_deref(), Some("a c"));
    assert_eq!(renamed("id* a b", "id* a c").as_deref(), Some("b c"));
    assert_eq!(renamed("id* a b", "key* a b").as_deref(), Some("id key"));
    // `a` is dropped and `b` renamed.
    assert_eq!(renamed("id* a b", "id* c").as_deref(), Some("a c"));
    assert_eq!(renamed("id* a b", "id* a c d").as_deref(), Some("b c"));
}
