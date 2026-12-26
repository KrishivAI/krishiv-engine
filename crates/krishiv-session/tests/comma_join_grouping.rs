// SPDX-License-Identifier: Apache-2.0
//! `FROM a, b JOIN c` groups as Spark groups it (SC-01), against real Spark 4.2.0 and 3.5.9 runs:
//! `tests/fixtures/spark-*/comma-join-grouping.json` (`tests/scripts/gen_comma_join_grouping_goldens.py`). Every
//! join kind, `NATURAL`, `USING`, `LATERAL`, `PIVOT` and `UNPIVOT` after a comma item, with ANSI mode and
//! `spark.sql.ansi.relationPrecedence` on and off. Each case holds the column names and rows, or the error class.
#![cfg(test)]

use std::path::Path;

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::{Value, json};

fn fixture(version: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/spark-{version}/comma-join-grouping.json"
    ));
    serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).expect("valid JSON")
}

/// The column names and sorted rows of `sql` as the fixture writes them, or the error class.
fn run(s: &Session, sql: &str) -> Value {
    let result = block_on(async {
        let df = s.sql(sql).await?;
        let schema = df.schema().await?;
        Ok::<_, krishiv_common::error::KrishivError>((schema, df.collect().await?))
    });
    let (schema, batches) = match result {
        Ok(ok) => ok,
        Err(e) => return json!({ "error_class": e.error_class().name() }),
    };
    let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let options = FormatOptions::new();
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for b in &batches {
        let cells: Vec<ArrayFormatter<'_>> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c, &options).expect("formatter"))
            .collect();
        for i in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .zip(&cells)
                    .map(|(c, f)| (!c.is_null(i)).then(|| f.value(i).to_string()))
                    .collect(),
            );
        }
    }
    rows.sort();
    json!({ "columns": columns, "rows": rows })
}

/// The one case that differs, with ANSI mode and `relationPrecedence` both on: Spark 3.5.9 refuses the lateral
/// subquery's reference to `a` (`CORRELATED_REFERENCE`), Krishiv returns the row Spark 4.x does.
const KNOWN_GAP: (&str, &str) = (
    "3.5.9",
    "SELECT * FROM a, LATERAL (SELECT a.x + 1 AS l) JOIN c ON a.x = c.z",
);

fn check(version: &str, profile: SparkProfile) {
    let fixture = fixture(version);
    let s = Session::builder()
        .profile(profile)
        .build()
        .expect("session");
    let set = |sql: &str| {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    for sql in fixture["setup"].as_array().expect("setup") {
        set(sql.as_str().expect("statement"));
    }
    let mut wrong = Vec::new();
    let mut gaps = 0;
    for case in fixture["cases"].as_array().expect("cases") {
        let sql = case["sql"].as_str().expect("sql");
        set(&format!("SET spark.sql.ansi.enabled={}", case["ansi"]));
        set(&format!(
            "SET spark.sql.ansi.relationPrecedence={}",
            case["relation_precedence"]
        ));
        let got = run(&s, sql);
        let same = match case.get("error_class") {
            // Spark's own failed `require` has no error class; the query must fail here too.
            Some(Value::Null) => got.get("error_class").is_some(),
            Some(class) => got["error_class"] == *class,
            None => got["columns"] == case["columns"] && got["rows"] == case["rows"],
        };
        let both_on = case["ansi"] == true && case["relation_precedence"] == true;
        if both_on && (version, sql) == KNOWN_GAP {
            assert!(!same, "now as Spark {version}, remove KNOWN_GAP: {sql}");
            gaps += 1;
            continue;
        }
        if !same {
            wrong.push(format!("want {case}\n got {got}"));
        }
    }
    assert_eq!(gaps, usize::from(version == KNOWN_GAP.0), "KNOWN_GAP cases");
    assert!(
        wrong.is_empty(),
        "{} cases differ from Spark {version}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn comma_items_group_as_spark_4_2() {
    check("4.2.0", SparkProfile::V4_2);
}

#[test]
fn comma_items_group_as_spark_3_5() {
    check("3.5.9", SparkProfile::V3_5);
}

/// A view groups by the settings of its `CREATE` or its last `ALTER VIEW .. AS`, never the reader's, permanent or
/// temporary (`spark-sql` runs on 4.2.0 and 3.5.9 on 2026-12-22 gave the same counts: 2 where both settings were on
/// at creation, 1 elsewhere, under all four reader settings).
#[test]
fn a_view_keeps_the_grouping_of_its_create() {
    const QUERY: &str = "SELECT count(*) AS n FROM VALUES (1), (2) AS a(x), VALUES (1) AS b(y) \
                         RIGHT JOIN VALUES (2) AS c(z) ON y = z";
    const MODES: [(bool, bool); 4] = [(true, true), (true, false), (false, true), (false, false)];
    let dir = tempfile::tempdir().expect("warehouse");
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.path().to_str().expect("path"),
        )
        .build()
        .expect("session");
    let exec = |sql: &str| {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    let set = |(ansi, precedence): (bool, bool)| {
        exec(&format!("SET spark.sql.ansi.enabled={ansi}"));
        exec(&format!(
            "SET spark.sql.ansi.relationPrecedence={precedence}"
        ));
    };
    let mut views = vec![("v_def".to_owned(), "1"), ("v_alt".to_owned(), "2")];
    exec(&format!("CREATE VIEW v_def AS {QUERY}"));
    exec(&format!("CREATE VIEW v_alt AS {QUERY}"));
    for mode in MODES {
        set(mode);
        let want = if mode == (true, true) { "2" } else { "1" };
        for (prefix, kind) in [("v", "VIEW"), ("t", "TEMPORARY VIEW")] {
            let name = format!("{prefix}_{}_{}", mode.0, mode.1);
            exec(&format!("CREATE {kind} {name} AS {QUERY}"));
            views.push((name, want));
        }
    }
    set((true, true));
    exec(&format!("ALTER VIEW v_alt AS {QUERY}"));
    for reader in MODES {
        set(reader);
        for (view, want) in &views {
            let got = run(&s, &format!("SELECT n FROM {view}"));
            assert_eq!(
                got["rows"],
                json!([[want]]),
                "{view} read under {reader:?}: {got}"
            );
        }
    }
}
