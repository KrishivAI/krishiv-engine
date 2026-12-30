// SPDX-License-Identifier: Apache-2.0
//! `CREATE MATERIALIZED VIEW`, `CREATE STREAMING TABLE`, `CREATE FLOW`, `LOAD DATA` and
//! `INSERT OVERWRITE [LOCAL] DIRECTORY`, pinned to a real Spark 4.2.0 run (`parsePlan` of each statement).
#![expect(clippy::panic, clippy::expect_used, reason = "test code")]

use krishiv_common::error::ErrorClass;
use krishiv_sql::ast::{
    DirectoryFormat, IncrementalMode, PipelineDatasetKind, RefreshKind, RefreshSchedule, Statement,
    ViewMaintenance,
};
use krishiv_sql::{ParserOptions, parse_statement};

fn parse(sql: &str) -> Statement {
    parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn fails(sql: &str) -> (ErrorClass, String, usize) {
    let e = parse_statement(sql, &ParserOptions::default()).expect_err(sql);
    (e.error.error_class(), e.error.to_string(), e.span.start)
}

fn fail_end(sql: &str) -> usize {
    parse_statement(sql, &ParserOptions::default())
        .expect_err(sql)
        .span
        .end
}

#[test]
fn materialized_view_and_streaming_table() {
    let Statement::CreatePipelineDataset(c) = parse("CREATE MATERIALIZED VIEW mv AS SELECT 1")
    else {
        panic!("not a pipeline dataset")
    };
    assert_eq!(c.kind, PipelineDatasetKind::MaterializedView);
    assert!(c.table.as_query.is_some());
    // CreateStreamingTableAsSelect, with the CREATE TABLE clauses.
    let Statement::CreatePipelineDataset(c) = parse(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS mv (a INT COMMENT 'c') COMMENT 'x' \
         PARTITIONED BY (a) TBLPROPERTIES ('k'='v') AS SELECT 1 AS a",
    ) else {
        panic!("not a pipeline dataset")
    };
    assert!(c.table.if_not_exists);
    assert_eq!(c.table.elements.len(), 1);
    assert_eq!(c.table.comment.as_deref(), Some("x"));
    assert_eq!(c.table.partitioned_by.len(), 1);
    assert_eq!(c.table.tblproperties.len(), 1);
    let Statement::CreatePipelineDataset(c) =
        parse("CREATE MATERIALIZED VIEW mv USING parquet AS SELECT 1")
    else {
        panic!("not a pipeline dataset")
    };
    assert!(c.table.using.is_some());
    let Statement::CreatePipelineDataset(c) = parse("CREATE STREAMING TABLE st AS SELECT 1") else {
        panic!("not a pipeline dataset")
    };
    assert_eq!(c.kind, PipelineDatasetKind::StreamingTable);
    // CreateStreamingTable: no query.
    let Statement::CreatePipelineDataset(c) = parse("CREATE STREAMING TABLE st") else {
        panic!("not a pipeline dataset")
    };
    assert!(c.table.as_query.is_none());
}

#[test]
fn pipeline_dataset_errors() {
    // ParseException "Operation not allowed: Unable to find query for CREATE MATERIALIZED VIEW statement."
    let (class, message, start) = fails("CREATE MATERIALIZED VIEW mv");
    assert_eq!(class, ErrorClass::LegacyErrorTemp0035);
    assert!(
        message.contains(
            "Operation not allowed: Unable to find query for CREATE MATERIALIZED VIEW statement.."
        ),
        "{message}"
    );
    assert_eq!(start, 0);
    // PARSE_SYNTAX_ERROR at 'REFRESH' (pos 10) and 'MATERIALIZED' (pos 17).
    for (sql, pos) in [
        ("CREATE OR REFRESH MATERIALIZED VIEW mv AS SELECT 1", 10),
        ("CREATE OR REFRESH STREAMING TABLE st AS SELECT 1", 10),
        ("CREATE TEMPORARY MATERIALIZED VIEW mv AS SELECT 1", 17),
    ] {
        let (class, _, start) = fails(sql);
        assert_eq!(class, ErrorClass::ParseSyntaxError, "{sql}");
        assert_eq!(start, pos, "{sql}");
    }
}

#[test]
fn flow_and_load_data() {
    assert!(matches!(
        parse("CREATE FLOW f AS INSERT INTO t BY NAME SELECT 1"),
        Statement::CreateFlow(_)
    ));
    let Statement::LoadData(l) = parse("LOAD DATA INPATH 'x' INTO TABLE nat") else {
        panic!("not LOAD DATA")
    };
    assert_eq!((l.local, l.overwrite, l.path.as_str()), (false, false, "x"));
    let Statement::LoadData(l) = parse("LOAD DATA LOCAL INPATH 'x' OVERWRITE INTO TABLE nat")
    else {
        panic!("not LOAD DATA")
    };
    assert_eq!((l.local, l.overwrite), (true, true));
    assert!(matches!(
        parse("LOAD DATA INPATH 'x' INTO TABLE nat PARTITION (p = 1)"),
        Statement::LoadData(_)
    ));
}

#[test]
fn insert_overwrite_directory() {
    for sql in [
        "INSERT OVERWRITE DIRECTORY '/tmp/o1' USING parquet SELECT a, count(*) c FROM nat GROUP BY 1",
        "INSERT OVERWRITE DIRECTORY USING parquet OPTIONS ('path' '/tmp/o2') SELECT a FROM nat",
        "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/o3' USING parquet SELECT a FROM nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o4' USING csv OPTIONS ('header' 'true') SELECT a FROM nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o5' STORED AS parquet SELECT a FROM nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o6' ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT a FROM nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o10' USING parquet VALUES (1)",
        "INSERT OVERWRITE DIRECTORY '/tmp/o11' USING parquet TABLE nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o12' USING parquet FROM nat SELECT a",
    ] {
        assert!(matches!(parse(sql), Statement::InsertDirectory(_)), "{sql}");
    }
    let Statement::InsertDirectory(d) =
        parse("INSERT OVERWRITE LOCAL DIRECTORY '/tmp/o3' USING parquet SELECT a FROM nat")
    else {
        panic!("not a directory insert")
    };
    assert!(d.local);
    assert_eq!(d.path.as_deref(), Some("/tmp/o3"));
    assert!(matches!(d.format, DirectoryFormat::Provider { .. }));
    let Statement::InsertDirectory(d) =
        parse("INSERT OVERWRITE DIRECTORY USING parquet OPTIONS ('path' '/tmp/o2') SELECT 1")
    else {
        panic!("not a directory insert")
    };
    assert!(d.path.is_none() && d.has_path_option());
}

#[test]
fn insert_directory_errors() {
    // The path given both ways or neither: _LEGACY_ERROR_TEMP_0049 at the statement.
    for sql in [
        "INSERT OVERWRITE DIRECTORY USING parquet SELECT a FROM nat",
        "INSERT OVERWRITE DIRECTORY '/tmp/o7' USING parquet OPTIONS ('path' '/tmp/o8') SELECT a FROM nat",
    ] {
        let (class, message, start) = fails(sql);
        assert_eq!(class, ErrorClass::LegacyErrorTemp0049, "{sql}");
        assert!(
            message.contains(
                "Directory path and 'path' in OPTIONS should be specified one, but not both."
            ),
            "{message}"
        );
        assert_eq!(start, 0);
    }
    // INSERT INTO DIRECTORY: syntax error at the path (pos 22).
    let (class, _, start) =
        fails("INSERT INTO DIRECTORY '/tmp/o9' USING parquet SELECT a FROM nat");
    assert_eq!(class, ErrorClass::ParseSyntaxError);
    assert_eq!(start, 22);
}

/// A table may be named `directory` (non-reserved) or `local`: those stay table inserts.
#[test]
fn a_table_named_directory_is_still_a_table() {
    for sql in [
        "INSERT OVERWRITE directory SELECT 1",
        "INSERT OVERWRITE directory VALUES (1)",
        "INSERT OVERWRITE directory (a) SELECT 1",
        "INSERT OVERWRITE TABLE directory SELECT 1",
        "INSERT OVERWRITE local SELECT 1",
        "INSERT INTO directory SELECT 1",
    ] {
        assert!(matches!(parse(sql), Statement::Insert(_)), "{sql}");
    }
}

/// Spark's context for the one-path rule is the insert header (the probe's carets: 40 and 77 characters).
#[test]
fn the_path_rule_covers_the_header_only() {
    assert_eq!(
        fail_end("INSERT OVERWRITE DIRECTORY USING parquet SELECT a FROM nat"),
        40
    );
    assert_eq!(
        fail_end(
            "INSERT OVERWRITE DIRECTORY '/tmp/o7' USING parquet OPTIONS ('path' '/tmp/o8') SELECT a FROM nat"
        ),
        77
    );
    // An empty literal counts as no path, as in Spark.
    assert!(matches!(
        parse("INSERT OVERWRITE DIRECTORY '' USING parquet OPTIONS ('path' '/x') SELECT 1"),
        Statement::InsertDirectory(_)
    ));
    assert_eq!(
        fails("INSERT OVERWRITE DIRECTORY '' USING parquet SELECT 1").0,
        ErrorClass::LegacyErrorTemp0049
    );
}

/// The directory is a write target whether written outside `OPTIONS` or as its `path` (any case).
#[test]
fn the_directory_is_a_write_target() {
    use krishiv_sql::{TargetObject, statement_targets};
    for sql in [
        "INSERT OVERWRITE DIRECTORY '/x' USING parquet SELECT 1",
        "INSERT OVERWRITE DIRECTORY USING parquet OPTIONS ('PATH' '/x') SELECT 1",
    ] {
        let statement = parse(sql);
        let targets = statement_targets(&statement);
        assert!(
            targets.iter().any(|t| t.object == TargetObject::Path("/x")),
            "{sql}"
        );
    }
}

/// `identity(a)` partitioning and the comment of the Spark tree.
#[test]
fn partition_columns_and_comment_are_kept() {
    let Statement::CreatePipelineDataset(c) = parse(
        "CREATE MATERIALIZED VIEW mv (a INT) COMMENT 'x' PARTITIONED BY (a) AS SELECT 1 AS a",
    ) else {
        panic!("not a pipeline dataset")
    };
    assert_eq!(c.table.comment.as_deref(), Some("x"));
    assert_eq!(c.table.partitioned_by.len(), 1);
}

#[test]
fn insert_local_directory_needs_the_file_scheme() {
    // LOCAL with another scheme is refused at parse (LOCAL_MUST_WITH_SCHEMA_FILE, `LocalMustWithSchemaFile`).
    for (sql, scheme) in [
        (
            "INSERT OVERWRITE LOCAL DIRECTORY 's3://b/p' USING parquet SELECT 1",
            "`s3`",
        ),
        (
            "INSERT OVERWRITE LOCAL DIRECTORY USING parquet OPTIONS ('path' 'hdfs://nn/p') SELECT 1",
            "`hdfs`",
        ),
    ] {
        let (class, message, _) = fails(sql);
        assert_eq!(class, ErrorClass::LocalMustWithSchemaFile, "{sql}");
        assert!(message.contains(scheme), "{message}");
    }
    for sql in [
        "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/o' USING parquet SELECT 1",
        "INSERT OVERWRITE LOCAL DIRECTORY 'file:///tmp/o' USING parquet SELECT 1",
        "INSERT OVERWRITE DIRECTORY 's3://b/p' USING parquet SELECT 1",
        // The Hive form has no scheme check in Spark (`visitInsertOverwriteHiveDir`); the session refuses it by name.
        "INSERT OVERWRITE LOCAL DIRECTORY 's3://b/p' STORED AS parquet SELECT 1",
    ] {
        assert!(matches!(parse(sql), Statement::InsertDirectory(_)), "{sql}");
    }
}

fn maintenance(sql: &str) -> ViewMaintenance {
    let Statement::CreatePipelineDataset(c) = parse(sql) else {
        panic!("not a pipeline dataset: {sql}")
    };
    assert!(c.table.as_query.is_some(), "{sql}");
    c.maintenance.expect(sql)
}

#[test]
fn mv_ddl_accepts() {
    // Every order of the three clauses, among the table clauses.
    let clauses = ["PRIMARY KEY (a, b)", "REFRESH MANUAL", "INCREMENTAL ALWAYS"];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let [x, y, z] = order.map(|i| clauses[i]);
        let view = maintenance(&format!(
            "CREATE MATERIALIZED VIEW mv {x} COMMENT 'c' {y} {z} AS SELECT 1 AS a, 2 AS b"
        ));
        assert_eq!(view.primary_key.len(), 2);
        assert_eq!(view.refresh, Some(RefreshSchedule::Manual));
        assert_eq!(view.incremental, Some(IncrementalMode::Always));
    }
    for (word, mode) in [
        ("AUTO", IncrementalMode::Auto),
        ("NEVER", IncrementalMode::Never),
    ] {
        let view = maintenance(&format!(
            "CREATE MATERIALIZED VIEW mv USING delta INCREMENTAL {word} AS SELECT 1"
        ));
        assert_eq!(view.incremental, Some(mode));
    }
    let view = maintenance(
        "create materialized view mv using Iceberg refresh every '5 minutes' as select 1",
    );
    assert_eq!(
        view.refresh,
        Some(RefreshSchedule::Every("5 minutes".to_owned()))
    );

    for (sql, full) in [
        ("REFRESH MATERIALIZED VIEW db.mv", false),
        ("REFRESH MATERIALIZED VIEW db.mv FULL", true),
    ] {
        let Statement::Refresh(r) = parse(sql) else {
            panic!("not a refresh: {sql}")
        };
        assert!(
            matches!(r.kind, RefreshKind::MaterializedView { full: f, .. } if f == full),
            "{sql}"
        );
    }
}

#[test]
fn mv_ddl_rejects() {
    let (class, message, _) = fails("CREATE MATERIALIZED VIEW mv REFRESH CONTINUOUS AS SELECT 1");
    assert_eq!(class, ErrorClass::KrishivUnsupportedFeature);
    assert!(
        message.contains("not yet supported") && message.contains("P6"),
        "{message}"
    );
    for (clauses, class) in [
        (
            "USING parquet REFRESH MANUAL",
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            "REFRESH MANUAL REFRESH MANUAL",
            ErrorClass::DuplicateClauses,
        ),
        (
            "INCREMENTAL AUTO INCREMENTAL NEVER",
            ErrorClass::DuplicateClauses,
        ),
        (
            "PRIMARY KEY (a) PRIMARY KEY (a)",
            ErrorClass::DuplicateClauses,
        ),
        ("PRIMARY KEY (a, A)", ErrorClass::ColumnAlreadyExists),
        ("PRIMARY KEY ()", ErrorClass::ParseSyntaxError),
        ("REFRESH EVERY 5", ErrorClass::ParseSyntaxError),
        ("REFRESH HOURLY", ErrorClass::ParseSyntaxError),
        ("INCREMENTAL SOMETIMES", ErrorClass::ParseSyntaxError),
        ("REFRESH EVERY '0 seconds'", ErrorClass::LegacyErrorTemp0035),
        ("REFRESH EVERY '-1 minute'", ErrorClass::LegacyErrorTemp0035),
        (
            "REFRESH EVERY '1 day -1 hour'",
            ErrorClass::LegacyErrorTemp0035,
        ),
    ] {
        let sql = format!("CREATE MATERIALIZED VIEW mv {clauses} AS SELECT 1 AS a");
        assert_eq!(fails(&sql).0, class, "{sql}");
    }
    let sql = "CREATE MATERIALIZED VIEW mv REFRESH EVERY 'soon' AS SELECT 1";
    assert!(
        fails(sql).0.name().starts_with("INVALID_INTERVAL_FORMAT"),
        "{sql}"
    );
    for sql in [
        "CREATE STREAMING TABLE st REFRESH MANUAL AS SELECT 1",
        "CREATE TABLE t INCREMENTAL AUTO AS SELECT 1",
        "REFRESH MATERIALIZED VIEW mv FAST",
    ] {
        assert_eq!(fails(sql).0, ErrorClass::ParseSyntaxError, "{sql}");
    }
}

#[test]
fn sdp_forms_unchanged() {
    for sql in [
        "CREATE MATERIALIZED VIEW mv AS SELECT 1",
        "CREATE MATERIALIZED VIEW mv USING parquet AS SELECT 1",
        "CREATE MATERIALIZED VIEW mv (a INT) AS SELECT 1 AS a",
        "CREATE STREAMING TABLE st",
    ] {
        let Statement::CreatePipelineDataset(c) = parse(sql) else {
            panic!("not a pipeline dataset: {sql}")
        };
        assert_eq!(c.maintenance, None, "{sql}");
    }
}

#[test]
fn pipeline_datasets_refuse_column_list_constraints() {
    for elements in [
        "a INT CHECK (a > 0)",
        "a INT PRIMARY KEY",
        "a INT UNIQUE",
        "a INT REFERENCES t (b)",
        "a INT, CONSTRAINT c CHECK (a > 0)",
        "a INT, PRIMARY KEY (a)",
        "a INT, UNIQUE (a)",
        "a INT, FOREIGN KEY (a) REFERENCES t (b)",
    ] {
        for sql in [
            format!("CREATE MATERIALIZED VIEW v ({elements}) AS SELECT -1 AS a"),
            format!("CREATE MATERIALIZED VIEW v ({elements}) PRIMARY KEY (a) AS SELECT -1 AS a"),
            format!("CREATE STREAMING TABLE st ({elements})"),
        ] {
            assert_eq!(fails(&sql).0, ErrorClass::LegacyErrorTemp0035, "{sql}");
        }
    }
    let sql = "CREATE MATERIALIZED VIEW v (a INT) PRIMARY KEY (a) AS SELECT 1 AS a";
    let Statement::CreatePipelineDataset(c) = parse(sql) else {
        panic!("not a pipeline dataset: {sql}")
    };
    assert!(c.maintenance.is_some(), "{sql}");
}

#[test]
fn mv_primary_key_duplicates_follow_case_sensitivity() {
    let sql = "CREATE MATERIALIZED VIEW mv PRIMARY KEY (a, A) AS SELECT 1 AS a, 2 AS A";
    let insensitive = ParserOptions::default();
    let e = parse_statement(sql, &insensitive).expect_err(sql);
    assert_eq!(e.error.error_class(), ErrorClass::ColumnAlreadyExists);
    let sensitive = ParserOptions {
        case_sensitive: true,
        ..ParserOptions::default()
    };
    parse_statement(sql, &sensitive).expect("a and A are distinct when caseSensitive");
    let dup = "CREATE MATERIALIZED VIEW mv PRIMARY KEY (a, a) AS SELECT 1 AS a";
    let e = parse_statement(dup, &sensitive).expect_err(dup);
    assert_eq!(e.error.error_class(), ErrorClass::ColumnAlreadyExists);
}

#[test]
fn or_replace_materialized_view() {
    // A Krishiv extension (design 0.4 M4 §4.3): Spark 4.2.0 is PARSE_SYNTAX_ERROR at 'MATERIALIZED', pos 18.
    let Statement::CreatePipelineDataset(c) =
        parse("CREATE OR REPLACE MATERIALIZED VIEW mv AS SELECT 1")
    else {
        panic!("not a pipeline dataset")
    };
    assert_eq!(c.kind, PipelineDatasetKind::MaterializedView);
    assert!(c.table.or_replace);
    assert_eq!(c.maintenance, None);

    let view = maintenance(
        "CREATE OR REPLACE MATERIALIZED VIEW mv ON DEFINITION CHANGE ERROR AS SELECT 1",
    );
    assert!(view.on_definition_change_error);
    let view = maintenance(
        "create or replace materialized view mv refresh manual on definition change error \
         incremental always as select 1",
    );
    assert!(view.on_definition_change_error);
    assert_eq!(view.incremental, Some(IncrementalMode::Always));
}

#[test]
fn or_replace_materialized_view_rejects() {
    let syntax = [
        // Spark's own answer: without OR REPLACE the clause does not exist (4.2.0: at 'ON', pos 28).
        "CREATE MATERIALIZED VIEW mv ON DEFINITION CHANGE ERROR AS SELECT 1",
        "CREATE OR REPLACE MATERIALIZED VIEW mv ON DEFINITION CHANGE REPLACE AS SELECT 1",
        "CREATE OR REPLACE MATERIALIZED VIEW mv ON DEFINITION ERROR AS SELECT 1",
        "CREATE OR REPLACE MATERIALIZED VIEW IF NOT EXISTS mv AS SELECT 1",
        "CREATE OR REPLACE STREAMING TABLE st AS SELECT 1",
        "CREATE OR REPLACE TEMPORARY MATERIALIZED VIEW mv AS SELECT 1",
        "CREATE OR REPLACE TABLE t ON DEFINITION CHANGE ERROR AS SELECT 1",
    ];
    for sql in syntax {
        assert_eq!(fails(sql).0, ErrorClass::ParseSyntaxError, "{sql}");
    }
    assert_eq!(
        fails("CREATE MATERIALIZED VIEW mv ON DEFINITION CHANGE ERROR AS SELECT 1").2,
        28
    );
    let sql = "CREATE OR REPLACE MATERIALIZED VIEW mv ON DEFINITION CHANGE ERROR \
               ON DEFINITION CHANGE ERROR AS SELECT 1";
    assert_eq!(fails(sql).0, ErrorClass::DuplicateClauses);
}
