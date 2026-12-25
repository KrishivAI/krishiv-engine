// SPDX-License-Identifier: Apache-2.0
//! Tests of the first copy of a table.
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;

use super::super::checks::ServerError;
use super::super::fake::{
    CAPTURED, DATABASE, Fake, LAST, at, captured, int, long, server, string, time,
};
use super::super::position::{Fork, Position};
use super::super::query::QueryError;
use super::*;

const COPY: &str = "SYSDATETIME()";

fn table() -> TableName {
    TableName {
        schema: "dbo".to_owned(),
        name: "t".to_owned(),
    }
}

fn filled(last: u8) -> Fake {
    let fake = server(last);
    let row = |id, name: &str| vec![time(), int(id), string(name), string("x")];
    fake.answer(COPY, vec![row(1, "a"), row(2, "b")]);
    fake
}

#[tokio::test]
async fn the_rows_are_inserts_at_the_position_read_first() {
    let fake = filled(9);
    let mut copy = TableCopy::start(&fake, &table()).await.unwrap();
    let position = Position::decode(&copy.position()).unwrap();
    assert_eq!((position.lsn, position.fork), (at(9), Fork([7; 16])));
    let mut ids = Vec::new();
    while let Some(batch) = copy.next().await.unwrap() {
        let data = batch.data();
        assert_eq!(data.schema(), copy.schema());
        for row in 0..data.num_rows() {
            ids.push(data.column(0).as_primitive::<Int32Type>().value(row));
            assert_eq!(data.column(3).as_string_view().value(row), "insert");
            let sequence = data.column(4).as_struct();
            assert_eq!(sequence.column(0).as_binary_view().value(row), at(9).0);
        }
    }
    assert_eq!(ids, [1, 2]);
}

/// Changes after the position are read again by the stream. Were it read after the snapshot, some would be missed.
#[tokio::test]
async fn the_position_is_read_before_the_rows() {
    let fake = filled(9);
    let mut copy = TableCopy::start(&fake, &table()).await.unwrap();
    while copy.next().await.unwrap().is_some() {}
    let statements = fake.statements();
    let find = |part: &str| {
        let found = statements.iter().rposition(|sql| sql.contains(part));
        found.unwrap_or_else(|| panic!("no {part}"))
    };
    assert!(find("ISOLATION LEVEL SNAPSHOT") < find(LAST));
    assert!(find(LAST) < find(COPY));
}

#[tokio::test]
async fn a_table_without_a_key_is_refused() {
    let fake = filled(9);
    fake.answer(
        CAPTURED,
        vec![captured("id", 1, "int", false, Some("id"), false)],
    );
    let error = TableCopy::start(&fake, &table()).await.err().unwrap();
    assert!(matches!(
        error,
        SourceError::Server(ServerError::NoKey(name)) if name == table()
    ));
    assert_eq!(fake.asked(COPY).len(), 0);
}

#[tokio::test]
async fn a_database_without_snapshots_is_refused() {
    let fake = filled(9);
    fake.answer(DATABASE, vec![vec![int(1), int(0)]]);
    let error = TableCopy::start(&fake, &table()).await.err().unwrap();
    assert!(matches!(
        error,
        SourceError::Server(ServerError::NoSnapshot)
    ));
    assert_eq!(fake.asked(COPY).len(), 0);
}

#[tokio::test]
async fn a_copy_that_broke_off_does_not_end() {
    let fake = filled(9);
    fake.refuse(COPY, QueryError::Server(3960));
    let mut copy = TableCopy::start(&fake, &table()).await.unwrap();
    copy.next().await.unwrap_err();
    copy.next().await.unwrap_err();
}

#[tokio::test]
async fn a_value_of_another_type_does_not_end_the_copy() {
    let fake = filled(9);
    fake.answer(COPY, vec![vec![time(), long(1), int(1), string("x")]]);
    let mut copy = TableCopy::start(&fake, &table()).await.unwrap();
    copy.next().await.unwrap_err();
}
