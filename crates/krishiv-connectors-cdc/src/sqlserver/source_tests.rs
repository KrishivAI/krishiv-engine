// SPDX-License-Identifier: Apache-2.0
//! Tests of the source over a server with fixed answers.
use arrow_array::cast::AsArray;
use tiberius::ColumnData;

use super::super::fake::{
    CAPTURED, DROPS, FORK, Fake, INSTANCES, LAST, at, binary, captured, commit, instance, int,
    long, server, string, time,
};
use super::*;

const CHANGES: &str = "[__$update_mask]";
const LIMIT: &str = "UNBOUNDED PRECEDING";

fn table() -> TableName {
    TableName {
        schema: "dbo".to_owned(),
        name: "t".to_owned(),
    }
}

fn split() -> SplitId {
    SplitId::new(SPLIT)
}

fn offset(last: u8) -> SourceOffset {
    let fork = Fork([7; 16]);
    Position {
        lsn: at(last),
        fork,
    }
    .encode()
}

fn lsn(offset: &SourceOffset) -> CommitLsn {
    Position::decode(offset).unwrap().lsn
}

async fn source(fake: &Fake) -> SqlServerSource {
    let schema = table_schema(fake, &table()).await.unwrap();
    SqlServerSource::new(SourceId(0), Arc::new(fake.clone()), table(), schema, None)
}

/// The end of the next range after `from`.
async fn ask(source: &SqlServerSource, from: u8, limit: &ReadLimit) -> Result<CommitLsn> {
    let start = BTreeMap::from([(split(), offset(from))]);
    let end = source.latest_offset(&start, limit).await?;
    Ok(lsn(&end[&split()]))
}

async fn latest(source: &SqlServerSource, from: u8) -> Result<CommitLsn> {
    ask(source, from, &ReadLimit::All).await
}

async fn units(source: &SqlServerSource, from: u8, to: u8) -> Result<Vec<ReadUnit>> {
    source
        .read_units(split(), offset(from), Some(offset(to)))
        .await
}

/// The change types of a unit's rows.
async fn drain(source: &SqlServerSource, unit: &ReadUnit) -> Result<Vec<String>> {
    let mut reader = source.reader(unit.clone()).await?;
    let before = reader.position();
    let mut seen = Vec::new();
    loop {
        match reader.next().await? {
            SplitEvent::Data(batch) => {
                assert_eq!(reader.position(), before);
                let data = batch.data();
                assert_eq!(data.schema(), source.schema());
                let at = data.schema().index_of("_change_type").unwrap();
                let types = data.column(at).as_string_view();
                seen.extend(types.iter().flatten().map(str::to_owned));
            }
            SplitEvent::End => break,
            _ => panic!("a unit has rows and an end"),
        }
    }
    assert!(lsn(&reader.position()) > lsn(&before));
    Ok(seen)
}

fn insert(last: u8, id: i32) -> Vec<ColumnData<'static>> {
    vec![
        commit(last),
        int(1),
        binary(&[0, 0, 0, 1, 0, 0, 0, 0, 0, last]),
        int(2),
        binary(&[7]),
        time(),
        int(id),
        string("a"),
        string("x"),
    ]
}

fn stands(error: &KrishivError, class: &str) {
    let shown = format!("{error:?} {error}");
    assert!(shown.contains(class), "{shown}");
}

#[tokio::test]
async fn a_range_is_read_from_its_start_to_its_end() {
    let fake = server(9);
    fake.answer(CHANGES, vec![insert(5, 1), insert(6, 2)]);
    let source = source(&fake).await;
    assert_eq!(latest(&source, 4).await.unwrap(), at(9));
    let units = units(&source, 4, 9).await.unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(
        drain(&source, &units[0]).await.unwrap(),
        ["insert", "insert"]
    );
    assert_eq!(
        fake.asked(CHANGES),
        [vec![Param::Lsn(at(4)), Param::Lsn(at(9))]]
    );
}

#[tokio::test]
async fn an_idle_table_moves_with_the_log() {
    let fake = server(9);
    fake.answer(CHANGES, Vec::new());
    let source = source(&fake).await;
    assert_eq!(latest(&source, 9).await.unwrap(), at(9));
    assert!(units(&source, 9, 9).await.unwrap().is_empty());
    fake.answer(LAST, vec![vec![commit(12)]]);
    assert_eq!(latest(&source, 9).await.unwrap(), at(12));
    let units = units(&source, 9, 12).await.unwrap();
    assert!(drain(&source, &units[0]).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_new_query_starts_now() {
    let fake = server(9);
    let source = source(&fake).await;
    let first = source.initial_offset(split(), true).await.unwrap();
    assert_eq!(lsn(&first), at(9));
    // The instance is newer than the last commit that was read.
    fake.answer(INSTANCES, vec![instance("dbo_t", 20, 20)]);
    let first = source.initial_offset(split(), true).await.unwrap();
    assert_eq!(lsn(&first), at(20).prev());
    assert_eq!(latest(&source, 19).await.unwrap(), at(20).prev());
}

#[tokio::test]
async fn deleted_changes_are_a_gap() {
    let fake = server(9);
    fake.answer(INSTANCES, vec![instance("dbo_t", 1, 6)]);
    let source = source(&fake).await;
    // Everything after 5 is there.
    assert_eq!(latest(&source, 5).await.unwrap(), at(9));
    let error = latest(&source, 4).await.unwrap_err();
    stands(&error, "SqlserverCdcGap");
}

#[tokio::test]
async fn changes_deleted_while_they_are_read_are_a_gap() {
    let fake = server(9);
    fake.answer(CHANGES, vec![insert(8, 1)]);
    let source = source(&fake).await;
    let units = units(&source, 4, 9).await.unwrap();
    fake.answer(INSTANCES, vec![instance("dbo_t", 1, 7)]);
    let error = drain(&source, &units[0]).await.unwrap_err();
    stands(&error, "SqlserverCdcGap");
    fake.answer(INSTANCES, vec![instance("other", 1, 1)]);
    let error = drain(&source, &units[0]).await.unwrap_err();
    stands(&error, "SqlserverCdcTableStopped");
}

#[tokio::test]
async fn another_history_stops_the_table() {
    let fake = server(9);
    let source = source(&fake).await;
    // The server was set back.
    let error = latest(&source, 10).await.unwrap_err();
    stands(&error, "SqlserverCdcTableStopped");
    // It went on from there, and has passed the position.
    fake.answer(LAST, vec![vec![commit(30)]])
        .answer(FORK, vec![vec![binary(&[8; 16])]]);
    let error = latest(&source, 9).await.unwrap_err();
    stands(&error, "SqlserverCdcTableStopped");
}

#[tokio::test]
async fn a_second_instance_is_read_from_its_start() {
    let fake = server(9);
    let source = source(&fake).await;
    fake.answer(
        INSTANCES,
        vec![instance("dbo_t", 1, 1), instance("dbo_t2", 6, 6)],
    )
    .answer(CHANGES, Vec::new());
    assert_eq!(latest(&source, 4).await.unwrap(), at(6));
    let old = units(&source, 4, 6).await.unwrap();
    drain(&source, &old[0]).await.unwrap();
    assert_eq!(latest(&source, 6).await.unwrap(), at(9));
    let new = units(&source, 6, 9).await.unwrap();
    drain(&source, &new[0]).await.unwrap();
    assert_eq!(fake.asked("[cdc].[dbo_t_CT]").len(), 1);
    assert_eq!(fake.asked("[cdc].[dbo_t2_CT]").len(), 1);
}

fn without_body(fake: &Fake) {
    fake.answer(
        CAPTURED,
        vec![
            captured("id", 1, "int", false, Some("id"), true),
            captured("name", 2, "nvarchar", false, Some("name"), false),
            captured("body", 3, "nvarchar", true, None, false),
        ],
    );
}

#[tokio::test]
async fn a_dropped_column_ends_the_range_before_it() {
    let fake = server(9);
    let source = source(&fake).await;
    without_body(&fake);
    // The server has not read the statement yet.
    latest(&source, 4).await.unwrap_err();
    let drop = "ALTER TABLE dbo.t DROP COLUMN body";
    fake.answer(DROPS, vec![vec![string(drop), commit(7)]]);
    let before = at(7).prev();
    assert_eq!(latest(&source, 4).await.unwrap(), before);
    let error = latest(&source, 6).await.unwrap_err();
    stands(&error, "SqlserverCdcSchemaChanged");
    let mapped = source
        .with_columns(BTreeMap::from([("body".to_owned(), None)]))
        .unwrap();
    assert_eq!(latest(&mapped, 6).await.unwrap(), at(9));
}

#[tokio::test]
async fn a_new_column_needs_a_new_start() {
    let fake = server(9);
    let source = source(&fake).await;
    assert_eq!(
        source.next_schema(&offset(4)).await.unwrap(),
        source.schema()
    );
    let mut columns = vec![
        captured("id", 1, "int", false, Some("id"), true),
        captured("name", 2, "nvarchar", false, Some("name"), false),
        captured("body", 3, "nvarchar", true, Some("body"), false),
    ];
    columns.push(captured("age", 4, "bigint", false, Some("age"), false));
    fake.answer(CAPTURED, columns);
    let error = latest(&source, 4).await.unwrap_err();
    stands(&error, "SqlserverCdcSchemaChanged");
    let next = source.next_schema(&offset(4)).await.unwrap();
    assert!(next.field_with_name("age").unwrap().is_nullable());
    let start = Some(offset(4));
    let again = SqlServerSource::new(SourceId(0), Arc::new(fake.clone()), table(), next, start);
    assert_eq!(latest(&again, 4).await.unwrap(), at(9));
    let first = again.initial_offset(split(), true).await.unwrap();
    assert_eq!(first, offset(4));
}

#[tokio::test]
async fn another_type_stops_the_table() {
    let fake = server(9);
    let source = source(&fake).await;
    fake.answer(
        CAPTURED,
        vec![
            captured("id", 1, "bigint", false, Some("id"), true),
            captured("name", 2, "nvarchar", false, Some("name"), false),
            captured("body", 3, "nvarchar", true, Some("body"), false),
        ],
    );
    let error = latest(&source, 4).await.unwrap_err();
    stands(&error, "SqlserverCdcSchemaChanged");
}

#[tokio::test]
async fn a_limit_ends_a_range_after_a_whole_transaction() {
    let fake = server(9);
    let source = source(&fake).await;
    let limit = ReadLimit::MaxRows(10);
    let answer = |last: ColumnData<'static>, rows| {
        fake.answer(LIMIT, vec![vec![commit(5), last, long(rows), long(100)]]);
    };
    answer(commit(6), 30);
    assert_eq!(ask(&source, 4, &limit).await.unwrap(), at(6));
    // The first transaction is over the limit by itself.
    answer(ColumnData::Binary(None), 30);
    assert_eq!(ask(&source, 4, &limit).await.unwrap(), at(5));
    answer(commit(6), 10);
    assert_eq!(ask(&source, 4, &limit).await.unwrap(), at(9));
    let nothing = || ColumnData::Binary(None);
    fake.answer(LIMIT, vec![vec![nothing(), nothing(), long(0), long(0)]]);
    assert_eq!(ask(&source, 4, &limit).await.unwrap(), at(9));
    let asked = fake.asked(LIMIT);
    assert_eq!(asked.len(), 4);
    assert_eq!(asked[0][2], Param::Int(10));
    ask(&source, 4, &ReadLimit::MaxFiles(1)).await.unwrap();
    assert_eq!(fake.asked(LIMIT).len(), 4);
}

#[tokio::test]
async fn a_lost_connection_is_opened_again_once() {
    let fake = server(9);
    let source = source(&fake).await;
    latest(&source, 4).await.unwrap();
    let before = fake.connections();
    latest(&source, 4).await.unwrap();
    assert_eq!(fake.connections(), before);
    fake.refuse(LAST, QueryError::Lost("reading"));
    let error = latest(&source, 4).await.unwrap_err();
    stands(&error, "SqlserverCdcFailed");
    assert_eq!(fake.connections(), before + 1);
    fake.answer(LAST, vec![vec![commit(9)]]);
    assert_eq!(latest(&source, 4).await.unwrap(), at(9));
}

#[tokio::test]
async fn what_is_not_its_own_is_refused() {
    let fake = server(9);
    let source = source(&fake).await;
    let other = SplitId::new("1");
    source.initial_offset(other, true).await.unwrap_err();
    let unbounded = source.read_units(split(), offset(4), None).await;
    unbounded.unwrap_err();
    // Planned to a commit that the server does not have.
    units(&source, 4, 12).await.unwrap_err();
    let mut unit = units(&source, 4, 9).await.unwrap().remove(0);
    unit.version = 2;
    source.reader(unit).await.err().unwrap();
    assert!(source.replayable());
    assert!(!source.committed_is_destructive());
}

#[test]
fn each_way_a_source_fails_has_its_error_class() {
    use krishiv_common::error::ErrorClass;

    let class = |error: SourceError| KrishivError::from(error).error_class();
    assert_eq!(
        class(SourceError::Gap {
            table: table(),
            position: at(4),
            start: at(6),
        }),
        ErrorClass::KrishivSqlserverCdcGap
    );
    assert_eq!(
        class(SourceError::OtherType {
            table: table(),
            position: at(4),
            column: "id".to_owned(),
            expected: "int".to_owned(),
            found: "bigint".to_owned(),
        }),
        ErrorClass::KrishivSqlserverCdcSchemaChanged
    );
    assert_eq!(
        class(SourceError::Stopped {
            table: table(),
            position: at(4),
            reason: "capture was turned off".to_owned(),
        }),
        ErrorClass::KrishivSqlserverCdcTableStopped
    );
    assert_eq!(
        class(SourceError::Ended),
        ErrorClass::KrishivSqlserverCdcFailed
    );
}

#[tokio::test]
async fn a_unit_of_another_history_is_not_read() {
    let fake = server(9);
    let source = source(&fake).await;
    let planned = units(&source, 4, 6).await.unwrap();
    // The database was restored before the unit was read.
    fake.answer(FORK, vec![vec![binary(&[8; 16])]]);
    let error = drain(&source, &planned[0]).await.unwrap_err();
    stands(&error, "SqlserverCdcTableStopped");
}

#[tokio::test]
async fn a_dropped_column_is_known_in_any_case_of_its_name() {
    let fake = server(9);
    let source = source(&fake).await;
    without_body(&fake);
    let drop = "ALTER TABLE dbo.t DROP COLUMN BODY";
    fake.answer(DROPS, vec![vec![string(drop), commit(7)]]);
    assert_eq!(latest(&source, 4).await.unwrap(), at(7).prev());
}

#[test]
fn a_file_limit_bounds_nothing_and_leaves_the_other_limits() {
    assert_eq!(bounds(&ReadLimit::MaxFiles(1)), (None, None));
    let both = ReadLimit::Composite(vec![ReadLimit::MaxFiles(1), ReadLimit::MaxRows(7)]);
    assert_eq!(bounds(&both), (Some(7), None));
}
