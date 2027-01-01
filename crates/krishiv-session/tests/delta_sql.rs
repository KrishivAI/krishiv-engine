// SPDX-License-Identifier: Apache-2.0
//! delta-spark's own statements in a session with Delta (feature `delta`; design `0.4-delta-D1.md`
//! §2): which sessions read them (`spark.sql.extensions`), their class and what they need, and that a
//! session refuses to run the ones it cannot yet.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::{Session, StatementClass};

const EXTENSION: &str = "io.delta.sql.DeltaSparkSessionExtension";

/// A session with `spark.sql.extensions` as given.
fn session(extensions: Option<&str>) -> Session {
    let s = Session::builder();
    let s = match extensions {
        Some(e) => s.config("spark.sql.extensions", e),
        None => s,
    };
    let s = s.build().unwrap();
    block_on(s.sql("CREATE TABLE t (a INT)")).unwrap();
    s
}

fn class(s: &Session, sql: &str) -> Result<StatementClass, String> {
    block_on(s.analyze(sql))
        .map(|a| a.info.class)
        .map_err(|e| e.error_class().name().to_owned())
}

#[test]
fn the_grammar_follows_spark_sql_extensions() {
    for on in [
        None,
        Some(EXTENSION),
        Some("a.B, io.delta.sql.DeltaSparkSessionExtension"),
    ] {
        let s = session(on);
        assert_eq!(
            class(&s, "VACUUM t DRY RUN"),
            Ok(StatementClass::Write),
            "{on:?}"
        );
        assert_eq!(
            class(&s, "DESCRIBE HISTORY t LIMIT 5"),
            Ok(StatementClass::Read),
            "{on:?}"
        );
        assert_eq!(
            class(&s, "DESC DETAIL t"),
            Ok(StatementClass::Read),
            "{on:?}"
        );
    }
    for off in [Some(""), Some("org.example.Other")] {
        let s = session(off);
        assert_eq!(
            class(&s, "VACUUM t"),
            Err("PARSE_SYNTAX_ERROR".to_owned()),
            "{off:?}"
        );
    }
}

/// A statement hidden from Spark's grammar by a nested comment is the one that would run, so it is the
/// one the read-only check sees.
#[test]
fn the_read_only_check_sees_the_statement_that_runs() {
    let sql = "/* /* */ VACUUM t --*/ SELECT 1";
    let a = block_on(session(None).analyze(sql)).unwrap();
    assert_eq!(a.info.class, StatementClass::Write);
    assert!(a.check_read_only().is_err());
    let a = block_on(session(Some("")).analyze(sql)).unwrap();
    assert!(a.check_read_only().is_ok());
}

#[test]
fn the_commands_are_refused_by_name_until_they_run() {
    let s = session(None);
    for (sql, name) in [
        ("VACUUM t USING INVENTORY i", "USING INVENTORY"),
        ("DESCRIBE HISTORY t", "DESCRIBE HISTORY"),
        ("DESCRIBE DETAIL t", "DESCRIBE DETAIL"),
    ] {
        let e = block_on(s.sql(sql)).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}"
        );
        assert!(e.to_string().contains(name), "{sql}: {e}");
    }
}
