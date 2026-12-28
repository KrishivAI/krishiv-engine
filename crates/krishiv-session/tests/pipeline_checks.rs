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
