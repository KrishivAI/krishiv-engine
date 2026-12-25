// SPDX-License-Identifier: Apache-2.0
//! The statements that make a table ready, against a scripted server.

use super::*;
use crate::options::Release;
use crate::write::scripted::{Answer, Script, session};

const PROBE: &str = "SELECT 1 FROM t\nWHERE 1=0";
const MISSING: Script = &[("SELECT 1 FROM t", Answer::Refuse("42P01"))];

/// Makes `t` ready for one column `a`, and gives the outcome and what the server ran.
async fn ready(
    script: Script,
    mode: SaveMode,
    column_type: Option<ColumnType>,
    more: &[(&str, &str)],
) -> (Result<Ready, TargetError>, Vec<String>) {
    let (mut session, log) = session(script).await;
    let given = [("url", "jdbc:postgresql://h/d"), ("dbtable", "t")];
    let given = given.into_iter().chain(more.iter().copied());
    let options = WriteOptions::parse(given, Release::V4_2).unwrap();
    let fields = [Field {
        name: "a".to_owned(),
        column_type,
        nullable: true,
    }];
    let shape = Shape {
        fields: &fields,
        given_types: &[],
        names: Names {
            case_sensitive: false,
        },
        rules: TypeRules {
            release: Release::V4_2,
            legacy_postgres_datetime: false,
        },
    };
    let dialect = crate::dialect::of("jdbc:postgresql:").unwrap();
    let result = prepare(&mut *session, dialect, &options, mode, shape).await;
    let log = log.lock().unwrap().clone();
    (result, log)
}

#[tokio::test]
async fn a_missing_table_is_created_in_every_mode() {
    for mode in [
        SaveMode::Append,
        SaveMode::Overwrite,
        SaveMode::ErrorIfExists,
        SaveMode::Ignore,
    ] {
        let (result, log) = ready(MISSING, mode, Some(ColumnType::Int), &[]).await;
        assert_eq!(result.unwrap().columns.unwrap().len(), 1, "{mode:?}");
        assert_eq!(log.len(), 2, "{mode:?} {log:?}");
        assert_eq!(log[0], PROBE);
        assert!(log[1].starts_with("CREATE TABLE t\n("), "{log:?}");
    }
}

#[tokio::test]
async fn overwrite_drops_a_table_that_exists() {
    let (result, log) = ready(&[], SaveMode::Overwrite, Some(ColumnType::Int), &[]).await;
    assert!(result.unwrap().columns.is_some());
    assert_eq!(log[..2], [PROBE, "DROP TABLE t"]);
    assert!(log[2].starts_with("CREATE TABLE t\n("), "{log:?}");
}

#[tokio::test]
async fn overwrite_with_truncate_keeps_the_table() {
    let truncate = [("truncate", "true")];
    // The scripted table has no columns, so the insert's column list is refused afterwards.
    let (result, log) = ready(&[], SaveMode::Overwrite, Some(ColumnType::Int), &truncate).await;
    assert!(matches!(
        result,
        Err(TargetError::Columns(ColumnError::NotInTable(_)))
    ));
    assert_eq!(log, [PROBE, "TRUNCATE TABLE ONLY t"]);
}

#[tokio::test]
async fn ignore_and_error_if_exists_change_nothing() {
    let (result, log) = ready(&[], SaveMode::Ignore, Some(ColumnType::Int), &[]).await;
    assert_eq!(result.unwrap().columns, None);
    assert_eq!(log, [PROBE]);
    let (result, log) = ready(&[], SaveMode::ErrorIfExists, Some(ColumnType::Int), &[]).await;
    assert!(matches!(result, Err(TargetError::AlreadyExists(_))));
    assert_eq!(log, [PROBE]);
}

#[tokio::test]
async fn a_type_without_a_column_is_found_before_the_drop() {
    let (result, log) = ready(&[], SaveMode::Overwrite, None, &[]).await;
    assert!(matches!(
        result,
        Err(TargetError::Columns(ColumnError::NoType(_)))
    ));
    assert_eq!(log, [PROBE]);
}

#[tokio::test]
async fn only_a_missing_table_counts_as_missing() {
    let denied: Script = &[("SELECT 1 FROM t", Answer::Refuse("42501"))];
    let (result, log) = ready(denied, SaveMode::Overwrite, Some(ColumnType::Int), &[]).await;
    assert!(matches!(result, Err(TargetError::Server(_))));
    assert_eq!(log, [PROBE]);
}

#[tokio::test]
async fn the_query_timeout_is_set_before_the_first_statement() {
    let timeout = [("queryTimeout", "7")];
    let (result, log) = ready(MISSING, SaveMode::Append, Some(ColumnType::Int), &timeout).await;
    assert!(result.is_ok());
    assert_eq!(log[..2], ["SELECT set_config($1, $2, false)", PROBE]);
}

#[tokio::test]
async fn a_refused_comment_keeps_the_table() {
    let script: Script = &[
        ("SELECT 1 FROM t", Answer::Refuse("42P01")),
        ("COMMENT ON", Answer::Refuse("42501")),
    ];
    let comment = [("tableComment", "it's")];
    let (result, log) = ready(script, SaveMode::Append, Some(ColumnType::Int), &comment).await;
    assert!(result.unwrap().comment_failed.is_some());
    assert_eq!(log[2], "COMMENT ON TABLE t\nIS 'it''s'");
}
