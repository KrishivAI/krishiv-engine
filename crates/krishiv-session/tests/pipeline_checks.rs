// SPDX-License-Identifier: Apache-2.0

//! Pipeline data checks: each action, NULL handling and the quarantine table.

#![cfg(test)]

use std::collections::BTreeMap;

use krishiv_common::error::ErrorClass;
use krishiv_session::pipelines::checks::{
    CheckAction, CheckContext, CheckDef, CheckRun, Checked, apply, checks_from_properties,
};
use krishiv_session::{DataFrame, Session};

fn session(warehouse: &std::path::Path) -> Session {
    Session::builder()
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()
        .unwrap()
}

async fn input(s: &Session) -> DataFrame {
    s.sql(
        "SELECT * FROM VALUES (1, 10, 'a'), (2, -5, 'b'), (3, NULL, 'c'), (4, 7, NULL) \
         AS t(id, amount, note)",
    )
    .await
    .unwrap()
}

async fn ids(rows: &DataFrame) -> Vec<i32> {
    let mut out = Vec::new();
    for batch in rows.collect().await.unwrap() {
        let column = std::sync::Arc::clone(batch.column(0));
        let column = column
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        out.extend(column.values().iter().copied());
    }
    out.sort_unstable();
    out
}

fn counts(runs: &[CheckRun]) -> Vec<(&str, u64, u64)> {
    runs.iter()
        .map(|r| (r.name.as_str(), r.passed, r.failed))
        .collect()
}

#[test]
fn warn_keeps_every_row_and_drop_leaves_out_false_and_null() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        let checks = [
            CheckDef::new("has_note", "note IS NOT NULL", CheckAction::Warn),
            CheckDef::new("positive", "amount > 0", CheckAction::Drop),
        ];
        let checked = apply(input(&s).await, CheckContext::new("d", "r1"), &checks)
            .await
            .unwrap();
        let Checked::Passed(passed) = checked else {
            panic!("no fail check");
        };
        assert_eq!(
            counts(&passed.checks),
            [("has_note", 3, 1), ("positive", 2, 2)]
        );
        assert_eq!(ids(&passed.rows).await, [1, 4]);
        passed.release().await.unwrap();
    });
}

#[test]
fn fail_writes_nothing_and_keeps_a_sample() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        let checks = [
            CheckDef::new("positive", "amount > 0", CheckAction::Fail),
            CheckDef::new("has_note", "note IS NOT NULL", CheckAction::Quarantine),
        ];
        let checked = apply(input(&s).await, CheckContext::new("d", "r1"), &checks)
            .await
            .unwrap();
        let Checked::Failed(failed) = checked else {
            panic!("the fail check fails");
        };
        assert_eq!(
            failed.error.error_class(),
            ErrorClass::KrishivPipelineCheckFailed
        );
        assert_eq!(
            counts(&failed.checks),
            [("positive", 2, 2), ("has_note", 3, 1)]
        );
        let rows: usize = failed
            .sample
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 2);
        // No quarantine table: a failed dataset writes nothing.
        assert!(s.sql("SELECT * FROM d__quarantine").await.is_err());
    });
}

#[test]
fn passing_fail_check_and_no_checks_write_every_row() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        for checks in [
            vec![CheckDef::new("has_id", "id IS NOT NULL", CheckAction::Fail)],
            Vec::new(),
        ] {
            let checked = apply(input(&s).await, CheckContext::new("d", "r1"), &checks)
                .await
                .unwrap();
            let Checked::Passed(passed) = checked else {
                panic!("every row passes");
            };
            assert_eq!(ids(&passed.rows).await, [1, 2, 3, 4]);
            passed.release().await.unwrap();
        }
    });
}

#[cfg(feature = "delta")]
#[test]
fn quarantine_appends_failing_rows_once_per_run() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        let checks = [
            CheckDef::new("positive", "amount > 0", CheckAction::Quarantine),
            CheckDef::new("has_note", "note IS NOT NULL", CheckAction::Drop),
        ];
        // The second apply of r1 is a retry; r2 is another run.
        for run in ["r1", "r1", "r2"] {
            let checked = apply(input(&s).await, CheckContext::new("d", run), &checks)
                .await
                .unwrap();
            let Checked::Passed(passed) = checked else {
                panic!("no fail check");
            };
            assert_eq!(ids(&passed.rows).await, [1]);
            passed.release().await.unwrap();
        }
        let got = s
            .sql(
                "SELECT concat_ws(' ', id, _run_id, concat_ws(',', _failed_checks)) \
                 FROM d__quarantine ORDER BY 1",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let got: Vec<String> = got
            .iter()
            .flat_map(|b| {
                let c = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
                let c = c
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                c.iter().flatten().map(str::to_owned).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            got,
            [
                "2 r1 positive",
                "2 r2 positive",
                "3 r1 positive",
                "3 r2 positive"
            ]
        );
    });
}

/// The checks and the rows read one run of the query.
#[test]
fn the_rows_returned_are_the_rows_checked() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        let checks = [CheckDef::new("low", "id < 50", CheckAction::Drop)];
        for _ in 0..8 {
            let query = "SELECT CAST(rand() * 100 AS INT) AS id FROM range(64)";
            let rows = s.sql(query).await.unwrap();
            let checked = apply(rows, CheckContext::new("d", "r1"), &checks)
                .await
                .unwrap();
            let Checked::Passed(passed) = checked else {
                panic!("no fail check");
            };
            let found = ids(&passed.rows).await;
            assert!(found.iter().all(|id| *id < 50), "{found:?}");
            assert_eq!(found.len() as u64, passed.checks[0].passed);
            assert_eq!(found, ids(&passed.rows).await);
            passed.release().await.unwrap();
        }
    });
}

#[cfg(feature = "delta")]
#[test]
fn a_source_changed_after_the_checks_changes_no_row() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        for text in [
            "CREATE TABLE src (id INT) USING delta",
            "INSERT INTO src VALUES (1), (2)",
        ] {
            s.sql(text).await.unwrap().collect().await.unwrap();
        }
        let checks = [CheckDef::new("small", "id < 10", CheckAction::Drop)];
        let rows = s.sql("SELECT id FROM src").await.unwrap();
        let checked = apply(rows, CheckContext::new("d", "r1"), &checks)
            .await
            .unwrap();
        let Checked::Passed(passed) = checked else {
            panic!("no fail check");
        };
        let more = s.sql("INSERT INTO src VALUES (3), (30)").await.unwrap();
        more.collect().await.unwrap();
        assert_eq!(ids(&passed.rows).await, [1, 2]);
        passed.release().await.unwrap();
    });
}

/// `release` frees what `apply` holds and nothing the caller cached.
#[test]
fn release_keeps_the_callers_cache() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        let query = "SELECT CAST(rand() * 1000000 AS INT) AS id FROM range(16)";
        let rows = s.sql(query).await.unwrap();
        let rows = rows.cache();
        let before = ids(&rows).await;
        let checks = [CheckDef::new("has_id", "id IS NOT NULL", CheckAction::Warn)];
        let checked = apply(rows.clone(), CheckContext::new("d", "r1"), &checks)
            .await
            .unwrap();
        let Checked::Passed(passed) = checked else {
            panic!("no fail check");
        };
        assert_eq!(ids(&passed.rows).await, before);
        passed.release().await.unwrap();
        assert_eq!(ids(&rows).await, before);
    });
}

#[test]
fn a_check_is_a_boolean_expression_over_one_row() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        for text in [
            "missing > 0",
            "no_such_function(id)",
            "id",
            "*",
            "count(*) > 1",
            "sum(id) OVER () > 1",
            "explode(array(true))",
            "EXISTS (SELECT 1)",
            "rand() < 2",
            "TIMESTAMP 'now' IS NOT NULL",
            "DATE 'today' IS NOT NULL",
            "CURRENT_TIMESTAMP IS NOT NULL",
            "CURRENT_DATE > DATE '2020-01-01'",
            "to_unix_timestamp() > 0",
        ] {
            let checks = [CheckDef::new("c", text, CheckAction::Warn)];
            let error = apply(input(&s).await, CheckContext::new("d", "r1"), &checks)
                .await
                .expect_err(text);
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivPipelineCheckInvalid,
                "{text}: {error}"
            );
        }
    });
}

#[test]
fn quarantine_refuses_a_dataset_with_its_own_columns() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let s = session(dir.path());
        for column in ["_failed_checks", "_RUN_ID"] {
            let query = format!("SELECT 1 AS id, 'mine' AS {column}");
            for (action, refused) in [(CheckAction::Quarantine, true), (CheckAction::Drop, false)] {
                let checks = [CheckDef::new("c", "id > 1", action)];
                let rows = s.sql(&query).await.unwrap();
                let checked = apply(rows, CheckContext::new("d", "r1"), &checks).await;
                assert_eq!(checked.is_err(), refused, "{column} {action:?}");
                if let Err(error) = checked {
                    assert_eq!(error.error_class(), ErrorClass::KrishivPipelineCheckInvalid);
                }
            }
        }
    });
}

#[test]
fn table_properties_declare_checks() {
    let properties = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>()
    };
    let found = checks_from_properties(
        "d",
        &properties(&[
            ("delta.appendOnly", "true"),
            ("krishiv.check.a.b.expr", "amount > 0"),
            ("krishiv.check.a.b.action", "DROP"),
        ]),
        false,
    )
    .unwrap();
    assert_eq!(
        found,
        [CheckDef::new("a.b", "amount > 0", CheckAction::Drop)]
    );

    for (pairs, cdc) in [
        (vec![("krishiv.check.x.expr", "a > 0")], false),
        (vec![("krishiv.check.x.action", "warn")], false),
        (vec![("krishiv.check.x.level", "warn")], false),
        (
            vec![
                ("krishiv.check.x.expr", "a >"),
                ("krishiv.check.x.action", "warn"),
            ],
            false,
        ),
        (
            vec![
                ("krishiv.check.x.expr", "a > 0"),
                ("krishiv.check.x.action", "stop"),
            ],
            false,
        ),
        (
            vec![
                ("krishiv.check.x.expr", "a > rand()"),
                ("krishiv.check.x.action", "warn"),
            ],
            false,
        ),
        (
            vec![
                ("krishiv.check.x.expr", "t < current_timestamp()"),
                ("krishiv.check.x.action", "warn"),
            ],
            false,
        ),
        (
            vec![
                ("krishiv.check.x.expr", "a > 0"),
                ("krishiv.check.x.action", "drop"),
            ],
            true,
        ),
    ] {
        let error = checks_from_properties("d", &properties(&pairs), cdc).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivPipelineCheckInvalid,
            "{pairs:?}"
        );
    }
}
