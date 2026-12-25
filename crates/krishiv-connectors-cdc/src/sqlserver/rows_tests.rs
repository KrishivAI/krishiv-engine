// SPDX-License-Identifier: Apache-2.0
//! Tests of the rows that the changes of a table become.
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use tiberius::ColumnData;

use super::super::columns::Kind;
use super::super::fake::{TIME, at, binary, commit, int, row, string, time};
use super::*;

/// `id int`, `name nvarchar(20)`, `body nvarchar(max)`.
fn columns(key: bool) -> Vec<Column> {
    let column = |name: &str, ordinal, kind, key, large| Column {
        name: name.to_owned(),
        ordinal,
        kind,
        key,
        large,
    };
    vec![
        column("id", 1, Kind::Int, key, false),
        column("name", 2, Kind::Text, false, false),
        column("body", 3, Kind::Text, false, true),
    ]
}

fn changes_of(columns: Vec<Column>, from: Vec<Option<usize>>) -> Changes {
    let own: Vec<_> = columns.iter().filter_map(Column::field).collect();
    let batches = Batches::new(schema(&own), &columns, from).unwrap();
    Changes::new(columns, batches)
}

fn changes(key: bool) -> Changes {
    changes_of(columns(key), vec![Some(0), Some(1), Some(2)])
}

fn null() -> ColumnData<'static> {
    ColumnData::String(None)
}

/// A row of the change table. `order` is its command.
fn change(order: i32, operation: i32, mask: u8, id: i32, name: &str, body: Option<&str>) -> Row {
    row(vec![
        commit(5),
        int(order),
        binary(&[0, 0, 0, 1, 0, 0, 0, 0, 0, 7]),
        int(operation),
        binary(&[mask]),
        time(),
        int(id),
        string(name),
        body.map_or_else(null, string),
    ])
}

/// Each row as its change type, `id`, `name`, `body` and the columns it lacks.
fn seen(batch: &RecordBatch) -> Vec<String> {
    let text = |at: usize, row: usize| {
        let column = batch.column(at).as_string_view();
        if column.is_null(row) {
            "-".to_owned()
        } else {
            column.value(row).to_owned()
        }
    };
    (0..batch.num_rows())
        .map(|row| {
            let id = batch.column(0).as_primitive::<Int32Type>().value(row);
            let lacks = batch.column(5).as_list::<i32>().value(row);
            let lacks: Vec<_> = lacks.as_string_view().iter().flatten().collect();
            let lacks = lacks.join(",");
            format!(
                "{} {id} {} {} [{lacks}]",
                text(3, row),
                text(1, row),
                text(2, row)
            )
        })
        .collect()
}

fn read(mut changes: Changes, rows: &[Row]) -> Result<Vec<String>, RowError> {
    for row in rows {
        assert!(changes.push(row)?.is_none());
    }
    Ok(changes.end()?.as_ref().map(seen).unwrap_or_default())
}

#[test]
fn inserts_deletes_and_updates_become_rows() {
    let rows = [
        change(1, 2, 7, 1, "a", Some("x")),
        change(2, 3, 2, 1, "a", Some("x")),
        change(2, 4, 2, 1, "b", Some("x")),
        change(3, 1, 7, 1, "b", Some("x")),
    ];
    assert_eq!(
        read(changes(true), &rows).unwrap(),
        [
            "insert 1 a x []",
            "update_postimage 1 b x []",
            "delete 1 b x []"
        ]
    );
}

#[test]
fn nothing_read_is_no_batch() {
    assert!(changes(true).end().unwrap().is_none());
}

#[test]
fn an_update_of_the_key_is_a_delete_and_an_insert() {
    let rows = [
        change(1, 3, 1, 1, "a", Some("x")),
        change(1, 4, 1, 2, "a", Some("x")),
    ];
    let split = ["delete 1 a x []", "insert 2 a x []"];
    assert_eq!(read(changes(true), &rows).unwrap(), split);
}

#[test]
fn every_update_without_a_key_is_a_delete_and_an_insert() {
    let rows = [
        change(1, 3, 2, 1, "a", Some("x")),
        change(1, 4, 2, 1, "b", Some("x")),
    ];
    let split = ["delete 1 a x []", "insert 1 b x []"];
    assert_eq!(read(changes(false), &rows).unwrap(), split);
}

#[test]
fn a_large_value_that_was_not_sent_is_named() {
    // The third bit of the mask says whether the update wrote `body`.
    let untouched = [change(1, 3, 2, 1, "a", None), change(1, 4, 2, 1, "b", None)];
    assert_eq!(
        read(changes(true), &untouched).unwrap(),
        ["update_postimage 1 b - [body]"]
    );
    let set_to_null = [change(1, 3, 4, 1, "a", None), change(1, 4, 4, 1, "a", None)];
    assert_eq!(
        read(changes(true), &set_to_null).unwrap(),
        ["update_postimage 1 a - []"]
    );
    // The server never has the old large value of a deleted row.
    let deleted = [change(1, 1, 7, 1, "a", None)];
    assert_eq!(
        read(changes(true), &deleted).unwrap(),
        ["delete 1 a - [body]"]
    );
}

#[test]
fn a_new_key_with_a_large_value_that_was_not_sent_is_refused() {
    let rows = [change(1, 3, 1, 1, "a", None), change(1, 4, 1, 2, "a", None)];
    let error = read(changes(true), &rows).unwrap_err();
    assert!(matches!(&error, RowError::Untouched(name) if name == "body"));
    // A query that does not have the column does not need its value.
    let columns = columns(true);
    let own: Vec<_> = columns[..2].iter().filter_map(Column::field).collect();
    let batches = Batches::new(schema(&own), &columns, vec![Some(0), Some(1)]).unwrap();
    let mut changes = Changes::new(columns, batches);
    for row in &rows {
        changes.push(row).unwrap();
    }
    assert_eq!(changes.end().unwrap().unwrap().num_rows(), 2);
}

#[test]
fn half_an_update_is_damaged() {
    let before = || change(1, 3, 2, 1, "a", None);
    let after = || change(1, 4, 2, 1, "b", None);
    for rows in [
        vec![before()],
        vec![after()],
        vec![before(), before()],
        vec![before(), change(2, 2, 7, 2, "c", None)],
    ] {
        let error = read(changes(true), &rows).unwrap_err();
        assert!(matches!(error, RowError::Damaged(_)), "{error}");
    }
}

#[test]
fn a_row_has_its_commit_its_order_and_its_time() {
    let mut changes = changes(true);
    changes.push(&change(258, 2, 7, 1, "a", None)).unwrap();
    let batch = changes.end().unwrap().unwrap();
    let sequence = batch.column(4).as_struct();
    assert_eq!(sequence.column(0).as_binary_view().value(0), at(5).0);
    let order = [0, 0, 1, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 7, 2];
    assert_eq!(sequence.column(1).as_binary_view().value(0), order);
    let time = sequence
        .column(2)
        .as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), TIME);
}

#[test]
fn a_column_without_a_source_is_null() {
    let changes = changes_of(columns(true), vec![Some(0), None, Some(2)]);
    let rows = [change(1, 2, 7, 1, "a", Some("x"))];
    assert_eq!(read(changes, &rows).unwrap(), ["insert 1 - x []"]);
}

#[test]
fn an_error_has_no_value() {
    let mut cells = vec![commit(5), int(1), binary(&[0; 10]), int(2), binary(&[7])];
    cells.extend([time(), string("secret"), string("a"), null()]);
    let error = changes(true).push(&row(cells)).unwrap_err();
    assert!(!error.to_string().contains("secret"), "{error}");
}

#[test]
fn the_query_reads_a_range_of_commits_in_their_order() {
    let sql = changes_sql("dbo_t]x", &columns(true));
    assert!(sql.contains("FROM [cdc].[dbo_t]]x] t"), "{sql}");
    assert!(
        sql.contains("t.[__$start_lsn] > @P1 AND t.[__$start_lsn] <= @P2"),
        "{sql}"
    );
    assert!(sql.ends_with("t.[__$seqval], t.[__$operation]"), "{sql}");
}
