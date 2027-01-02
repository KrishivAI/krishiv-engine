// SPDX-License-Identifier: Apache-2.0
//! `INSERT OVERWRITE` with and without `PARTITION`, `REPLACE WHERE`, `overwritePartitions()`,
//! `overwrite(condition)` and `insertInto(overwrite)` on a declared Iceberg REST table, against what
//! Spark answered (`tests/fixtures/iceberg-1.12.0/overwrite-spark-*.json`): six partition layouts,
//! both values of `spark.sql.sources.partitionOverwriteMode`. Each case has its own table and
//! compares the rows left, the last commit's operation, the number of commits and the error class.

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};
use krishiv_session::Session;
use krishiv_session::events::{AuditEventKind, EngineEvent, EventSink};
use serde_json::{Value, json};

use super::dml_tests::{operations, run, writable, writable_under};
use super::read_tests::rows;
use super::write_tests::catalog;

const GOLDENS: [&str; 3] = [
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/overwrite-spark-4.1.0.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/overwrite-spark-4.0.0.json"),
    include_str!("../../../../tests/fixtures/iceberg-1.12.0/overwrite-spark-3.5.9.json"),
];
const SEED: &str =
    "INSERT INTO lake.db.t VALUES (1L,'a',1),(2L,'a',2),(3L,'b',1),(4L,'b',2),(5L,NULL,1)";

fn cases(golden: &str) -> Vec<Value> {
    let golden: Value = serde_json::from_str(golden).unwrap();
    golden["cases"].as_array().unwrap().clone()
}

/// The empty table `db.t (id BIGINT, p STRING, q INT)` partitioned as the golden's `layout`: the
/// metadata of `write_table` with another schema and spec and no snapshot.
fn empty_table(dir: &std::path::Path, layout: &str) -> WrittenTable {
    let spec: &[(i32, &str, &str)] = match layout {
        "plain" => &[],
        "one" => &[(2, "p", "identity")],
        "two" => &[(2, "p", "identity"), (3, "q", "identity")],
        "bucket" => &[(1, "id_bucket", "bucket[4]")],
        "truncate" => &[(2, "p_trunc", "truncate[1]")],
        "mixed" => &[(2, "p", "identity"), (1, "id_bucket", "bucket[4]")],
        other => panic!("no layout {other}"),
    };
    let fields: Vec<Value> = spec
        .iter()
        .zip(1000..)
        .map(|((source, name, transform), id)| {
            json!({"source-id": source, "field-id": id, "name": name, "transform": transform})
        })
        .collect();
    let mut table = write_table(dir).unwrap();
    let m = table.metadata.as_object_mut().unwrap();
    for gone in ["current-snapshot-id", "snapshots", "snapshot-log", "refs"] {
        m.remove(gone);
    }
    m.insert("last-column-id".into(), 3.into());
    m.insert(
        "schemas".into(),
        json!([{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "p", "required": false, "type": "string"},
            {"id": 3, "name": "q", "required": false, "type": "int"},
        ]}]),
    );
    m.insert("current-schema-id".into(), 0.into());
    m.insert("last-partition-id".into(), (999 + fields.len()).into());
    m.insert(
        "partition-specs".into(),
        json!([{"spec-id": 0, "fields": fields}]),
    );
    m.insert("default-spec-id".into(), 0.into());
    table
}

/// The `DataFrame` writer call the golden names.
fn call(s: &Session, name: &str) -> Result<(), KrishivError> {
    const T: &str = "lake.db.t";
    block_on(async {
        let df = s.sql("SELECT 9L AS id, 'a' AS p, 1 AS q").await?;
        let into = |df: &krishiv_session::DataFrame| df.write().mode("overwrite");
        match name {
            "overwritePartitions" => df.write_to_table(T).overwrite_partitions().await,
            "overwritePartitions_empty" => {
                let none = s
                    .sql("SELECT 9L AS id, 'a' AS p, 1 AS q WHERE false")
                    .await?;
                none.write_to_table(T).overwrite_partitions().await
            }
            "overwrite_p" => df.write_to_table(T).overwrite("p = 'a'").await,
            "overwrite_true" => df.write_to_table(T).overwrite("true").await,
            "overwrite_part_of_file" => df.write_to_table(T).overwrite("id = 1").await,
            "insertInto" => into(&df).insert_into(T).await,
            "insertInto_dynamic_option" => {
                into(&df)
                    .option("overwrite-mode", "dynamic")
                    .insert_into(T)
                    .await
            }
            "insertInto_partition_option" => {
                into(&df)
                    .option("partitionOverwriteMode", "dynamic")
                    .insert_into(T)
                    .await
            }
            other => panic!("no writer call {other}"),
        }
    })
}

/// The error class Krishiv answers where Spark answered `error`: its own, except for the Java
/// exception of a condition that matches part of a file, which has no Spark class.
fn class_of(error: &str) -> &str {
    if error.starts_with("org.apache.iceberg.exceptions.ValidationException: Cannot delete file") {
        return "KRISHIV_ICEBERG_OVERWRITE_PARTIAL_FILE";
    }
    let (class, _) = error.trim_start_matches('[').split_once(']').unwrap();
    class
}

/// Runs one case and says how it differs from Spark's answer; empty when it does not.
fn difference(case: &Value) -> String {
    let dir = tempfile::tempdir().unwrap();
    let table = empty_table(dir.path(), case["layout"].as_str().unwrap());
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, SEED).unwrap();
    s.conf()
        .set(
            "spark.sql.sources.partitionOverwriteMode",
            case["mode"].as_str().unwrap(),
        )
        .unwrap();
    let done = match case["sql"].as_str() {
        Some(sql) => run(&s, &sql.replace("cat.", "lake.")),
        None => call(&s, case["name"].as_str().unwrap()),
    };
    let left = rows(
        &s,
        "SELECT id, concat(coalesce(p, 'NULL'), '/', q) FROM lake.db.t",
    );
    let commits = operations(&server);
    let got = (
        done.as_ref().err().map(|e| e.error_class().name()),
        left,
        commits.last().map(String::as_str),
        Some(commits.len() as u64),
    );
    let mut spark_rows: Vec<(i64, String)> = case["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let p = r[1].as_str().unwrap_or("NULL");
            (r[0].as_i64().unwrap(), format!("{p}/{}", r[2]))
        })
        .collect();
    spark_rows.sort();
    let spark = (
        case["error"].as_str().map(class_of),
        spark_rows,
        case["operation"].as_str(),
        case["snapshots"].as_u64(),
    );
    if got == spark {
        return String::new();
    }
    format!(
        "{}/{}/{}: {}\n  got   {got:?} {}\n  Spark {spark:?}",
        case["layout"],
        case["mode"],
        case["name"],
        case["sql"],
        done.err().map(|e| e.to_string()).unwrap_or_default(),
    )
}

fn check(layout: &str) {
    let all = cases(GOLDENS[0]);
    let of_layout: Vec<_> = all.iter().filter(|c| c["layout"] == layout).collect();
    assert_eq!(of_layout.len(), 82);
    let wrong: Vec<_> = of_layout
        .into_iter()
        .map(difference)
        .filter(|d| !d.is_empty())
        .collect();
    assert!(
        wrong.is_empty(),
        "{} cases differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn overwrites_of_an_unpartitioned_table_are_those_of_spark() {
    check("plain");
}

#[test]
fn overwrites_of_an_identity_partition_are_those_of_spark() {
    check("one");
}

#[test]
fn overwrites_of_two_identity_partitions_are_those_of_spark() {
    check("two");
}

#[test]
fn overwrites_of_a_bucketed_table_are_those_of_spark() {
    check("bucket");
}

#[test]
fn overwrites_of_a_truncated_partition_are_those_of_spark() {
    check("truncate");
}

#[test]
fn overwrites_of_an_identity_and_a_bucket_are_those_of_spark() {
    check("mixed");
}

/// The tests above run the 4.1.0 file; the other two hold the same answers, messages aside.
#[test]
fn every_spark_version_overwrites_the_same() {
    let answers = |golden: &str| -> Vec<Value> {
        let mut cases = cases(golden);
        for c in &mut cases {
            // Spark 3.5 gives this refusal no SQLSTATE.
            if c["name"] == "columns_static" {
                c.as_object_mut().unwrap().remove("sqlState");
            }
            if let Some(class) = c["error"].as_str().map(|e| class_of(e).to_owned()) {
                c["error"] = class.into();
            }
        }
        cases
    };
    let newest = answers(GOLDENS[0]);
    let mut classes: Vec<_> = newest.iter().filter_map(|c| c["error"].as_str()).collect();
    classes.sort_unstable();
    classes.dedup();
    assert_eq!(
        classes,
        [
            "CAST_INVALID_INPUT",
            "DUPLICATE_KEY",
            "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
            "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
            "KRISHIV_ICEBERG_OVERWRITE_PARTIAL_FILE",
            "NON_PARTITION_COLUMN",
            "STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST",
            "UNSUPPORTED_FEATURE.INSERT_PARTITION_SPEC_IF_NOT_EXISTS",
        ]
    );
    for older in &GOLDENS[1..] {
        assert_eq!(answers(older), newest);
    }
}

/// A static partition value is rendered into a condition and parsed again: values that differ only
/// in their number of backslashes keep naming their own partition, under both parser settings.
#[test]
fn a_backslash_in_a_static_partition_value_names_that_partition_only() {
    // With escapes on, `\\` in a literal is one backslash; with them off, a literal is read as
    // written. The values are the same two: one backslash and two.
    for (escaped, one, two) in [
        ("false", r"'a\\b'", r"'a\\\\b'"),
        ("true", r"'a\b'", r"'a\\b'"),
    ] {
        for (target, expected) in [
            (one, [(2, r"a\\b/2"), (9, r"a\b/9")]),
            (two, [(1, r"a\b/1"), (9, r"a\\b/9")]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let table = empty_table(dir.path(), "one");
            let (server, _lake) = catalog(&table, &[]);
            let s = writable(&server);
            s.conf()
                .set("spark.sql.parser.escapedStringLiterals", escaped)
                .unwrap();
            run(
                &s,
                &format!("INSERT INTO lake.db.t VALUES (1L,{one},1),(2L,{two},2)"),
            )
            .unwrap();
            run(
                &s,
                &format!("INSERT OVERWRITE lake.db.t PARTITION (p = {target}) SELECT 9L, 9"),
            )
            .unwrap();
            let left = rows(&s, "SELECT id, concat(p, '/', q) FROM lake.db.t");
            let expected = expected.map(|(id, row)| (id, row.to_owned()));
            assert_eq!(left, expected, "escapedStringLiterals={escaped} {target}");
        }
    }
}

/// A static value of a typed column is one value, whatever characters it holds and however the
/// session reads literals: text that is no number fails the cast and no row is replaced.
#[test]
fn a_quote_or_backslash_in_a_typed_static_value_fails_the_cast() {
    for escaped in ["false", "true"] {
        let dir = tempfile::tempdir().unwrap();
        let table = empty_table(dir.path(), "two");
        let (server, _lake) = catalog(&table, &[]);
        let s = writable(&server);
        s.conf()
            .set("spark.sql.parser.escapedStringLiterals", escaped)
            .unwrap();
        run(&s, "INSERT INTO lake.db.t VALUES (1L,'a',1),(2L,'a',2)").unwrap();
        for value in [
            r#""1' AS INT) + CAST('1""#,
            r#""1'""#,
            r"'1\\'",
            r#""\' AS INT) -- ""#,
        ] {
            let sql =
                format!("INSERT OVERWRITE lake.db.t PARTITION (p = 'a', q = {value}) SELECT 9L");
            let e = run(&s, &sql).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::CastInvalidInput,
                "escapedStringLiterals={escaped} {value}: {e}"
            );
        }
        assert_eq!(
            rows(
                &s,
                "SELECT id, concat(p, '/', q) FROM lake.db.t ORDER BY id"
            ),
            [(1, "a/1".to_owned()), (2, "a/2".to_owned())]
        );
    }
}

/// `__HIVE_DEFAULT_PARTITION__` written for a partition column that is not a string is cast as any
/// other text, so it never names the NULL partition by itself; `LEGACY` makes it NULL.
#[test]
fn the_default_partition_name_is_cast_for_a_column_that_is_not_a_string() {
    const WRITES: [&str; 2] = [
        "INSERT OVERWRITE lake.db.t PARTITION (p = 'a', q = '__HIVE_DEFAULT_PARTITION__') SELECT 9L",
        "INSERT INTO lake.db.t PARTITION (p = 'a', q = '__HIVE_DEFAULT_PARTITION__') SELECT 9L",
    ];
    let row = |id, text: &str| (id, text.to_owned());
    for (sql, legacy_rows) in WRITES.into_iter().zip([
        vec![row(2, "1"), row(9, "NULL")],
        vec![row(1, "NULL"), row(2, "1"), row(9, "NULL")],
    ]) {
        for legacy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let table = empty_table(dir.path(), "two");
            let (server, _lake) = catalog(&table, &[]);
            let s = writable(&server);
            run(
                &s,
                "INSERT INTO lake.db.t VALUES (1L, 'a', NULL), (2L, 'a', 1)",
            )
            .unwrap();
            if legacy {
                run(&s, "SET spark.sql.storeAssignmentPolicy=LEGACY").unwrap();
            }
            let written = run(&s, sql);
            let left = rows(
                &s,
                "SELECT id, coalesce(CAST(q AS STRING), 'NULL') FROM lake.db.t ORDER BY id",
            );
            if legacy {
                written.unwrap();
                assert_eq!(left, legacy_rows, "{sql}");
            } else {
                let e = written.expect_err(sql);
                assert_eq!(e.error_class().name(), "CAST_INVALID_INPUT", "{sql}: {e}");
                assert_eq!(left, [row(1, "NULL"), row(2, "1")], "{sql}");
                assert_eq!(operations(&server), ["append"], "{sql}");
            }
        }
    }
}

/// Decides columns: of the table `t` only the column `self.0` may be read, and everything may be
/// written.
struct ReadsOneColumn(&'static str);

impl AccessPolicy for ReadsOneColumn {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn column_level(&self) -> bool {
        true
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let readable = match securable {
            Securable::Table(t) => t.name != "t",
            Securable::Column { table, column } => table.name != "t" || column == self.0,
            _ => true,
        };
        let decision = if readable || privilege != Privilege::Select {
            AccessDecision::Allow
        } else {
            AccessDecision::Deny {
                reason: "not granted".to_owned(),
            }
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// Under a policy that decides columns, a static `PARTITION` overwrite reads no column of its
/// target, and a written condition needs the right to read the columns it names, and only those.
#[test]
fn an_overwrite_asks_only_for_the_columns_its_condition_reads() {
    let replace = |condition: &str| {
        format!("INSERT INTO lake.db.t REPLACE WHERE {condition} SELECT 9L, 'a', 1")
    };
    for (sql, allowed) in [
        (
            "INSERT OVERWRITE lake.db.t PARTITION (p = 'a') SELECT 9L, 1".to_owned(),
            true,
        ),
        (
            "INSERT OVERWRITE lake.db.t SELECT 9L, 'a', 1".to_owned(),
            true,
        ),
        (replace("true"), true),
        (replace("p = 'a'"), true),
        (replace("q = 1"), false),
        (replace("Q = 1"), false),
        (replace("p = 'a' AND (q = 1 OR q IS NULL)"), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = empty_table(dir.path(), "two");
        let (server, _lake) = catalog(&table, &[]);
        run(&writable(&server), SEED).unwrap();
        let s = writable_under(&server, Some(std::sync::Arc::new(ReadsOneColumn("p"))));
        let written = run(&s, &sql);
        if allowed {
            written.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(operations(&server).len(), 2, "{sql}");
        } else {
            let e = written.expect_err(&sql);
            let class = e.error_class().name();
            assert_eq!(class, "KRISHIV_INSUFFICIENT_PERMISSIONS", "{sql}: {e}");
            assert_eq!(operations(&server), ["append"], "{sql}");
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let table = empty_table(dir.path(), "two");
    let (server, _lake) = catalog(&table, &[]);
    run(&writable(&server), SEED).unwrap();
    let s = writable_under(&server, Some(std::sync::Arc::new(ReadsOneColumn("p"))));
    let overwrite = |condition: &'static str| {
        block_on(async {
            let df = s.sql("SELECT 9L AS id, 'a' AS p, 1 AS q").await?;
            df.write_to_table("lake.db.t").overwrite(condition).await
        })
    };
    let e = overwrite("q = 1").unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(operations(&server), ["append"]);
    overwrite("p = 'a'").unwrap();
    assert_eq!(operations(&server).len(), 2);
}

#[derive(Default)]
struct Denials(std::sync::Mutex<Vec<AuditEventKind>>);

impl EventSink for Denials {
    fn name(&self) -> &str {
        "denials"
    }

    fn deliver(&self, batch: &[std::sync::Arc<EngineEvent>]) {
        for e in batch {
            if let EngineEvent::Audit(a) = &**e
                && matches!(a.kind, AuditEventKind::AccessDenied { .. })
            {
                self.0.lock().unwrap().push(a.kind.clone());
            }
        }
    }
}

/// A condition refused for a column it reads is audited once, as any refusal.
#[test]
fn a_refused_overwrite_condition_is_audited_once() {
    for api in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let table = empty_table(dir.path(), "two");
        let (server, _lake) = catalog(&table, &[]);
        run(&writable(&server), SEED).unwrap();
        let s = writable_under(&server, Some(std::sync::Arc::new(ReadsOneColumn("p"))));
        let sink = std::sync::Arc::new(Denials::default());
        let events = s.runtime().events();
        events.register(std::sync::Arc::clone(&sink) as std::sync::Arc<dyn EventSink>);
        let written = if api {
            block_on(async {
                let df = s.sql("SELECT 9L AS id, 'a' AS p, 1 AS q").await?;
                df.write_to_table("lake.db.t").overwrite("q = 1").await
            })
        } else {
            run(
                &s,
                "INSERT INTO lake.db.t REPLACE WHERE q = 1 SELECT 9L, 'a', 1",
            )
        };
        let e = written.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
        events.shutdown(std::time::Duration::from_secs(5));
        let seen = sink.0.lock().unwrap().clone();
        let [
            AuditEventKind::AccessDenied {
                securable,
                privilege,
                ..
            },
        ] = seen.as_slice()
        else {
            panic!("api {api}: {seen:?}");
        };
        assert!(securable.contains('q'), "{securable}");
        assert_eq!(privilege, "SELECT");
    }
}
