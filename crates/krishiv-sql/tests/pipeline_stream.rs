// SPDX-License-Identifier: Apache-2.0
//! `STREAM` relations: a pipeline definition reads the table; anywhere else they are refused.
#![expect(clippy::panic, reason = "test code")]

use krishiv_plan::SourceId;
use krishiv_sql::ast::{Query, Statement};
use krishiv_sql::{ParserOptions, lower, lower_definition, parse_statement};

fn query(sql: &str) -> Box<Query> {
    let options = ParserOptions {
        stream_relations: true,
        ..ParserOptions::default()
    };
    match parse_statement(sql, &options) {
        Ok(Statement::Query(query)) => query,
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn a_stream_in_a_definition_reads_its_table() {
    // The plain read pads `STREAM` with spaces, so both plans carry the same source spans.
    for (stream, table) in [
        ("SELECT id FROM STREAM a.t", "SELECT id FROM        a.t"),
        (
            "SELECT * FROM STREAM t JOIN u ON t.id = u.id",
            "SELECT * FROM        t JOIN u ON t.id = u.id",
        ),
    ] {
        let streamed = lower_definition(&query(stream), SourceId(0)).unwrap();
        let read = lower_definition(&query(table), SourceId(0)).unwrap();
        assert_eq!(
            format!("{:?}", streamed.root()),
            format!("{:?}", read.root()),
            "{stream}"
        );
    }
    lower_definition(&query("SELECT s.id FROM STREAM(t) AS s"), SourceId(0)).unwrap();
    // `AS` right after `STREAM` makes it the name of the table.
    lower(&query("SELECT s.id FROM stream AS s"), SourceId(0)).unwrap();
    // So do the words a join starts with.
    for join in [
        "JOIN",
        "INNER JOIN",
        "LEFT JOIN",
        "RIGHT OUTER JOIN",
        "FULL JOIN",
        "LEFT SEMI JOIN",
        "ANTI JOIN",
        "NATURAL LEFT JOIN",
        "CROSS JOIN",
    ] {
        let sql = format!("SELECT * FROM stream {join} u");
        lower(&query(&sql), SourceId(0)).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
}

#[test]
fn a_stream_outside_a_definition_is_refused() {
    let error = lower(&query("SELECT * FROM STREAM t"), SourceId(0)).unwrap_err();
    assert!(
        error
            .error
            .message()
            .contains("STREAM reads outside a pipeline"),
        "{error:?}"
    );
    let sql = "SELECT * FROM STREAM t WATERMARK ts DELAY OF INTERVAL 1 MINUTE";
    let error = lower_definition(&query(sql), SourceId(0)).unwrap_err();
    assert!(error.error.message().contains("WATERMARK"), "{error:?}");
}
