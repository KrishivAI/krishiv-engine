// SPDX-License-Identifier: Apache-2.0
//! The implicit-coercion matrix against Spark 4.2 (P2-T071d unit 1): for
//! every form (binary arithmetic, comparisons, `IN`, `CASE`, `IF`,
//! `COALESCE`, `NVL`, `NULLIF`, `greatest`, `least`, `concat`, `elt`,
//! `array(...)`, `map(...)` and `UNION ALL` columns) and every pair of
//! operand types in both ANSI modes, the analyzer must resolve the
//! expression to Spark's result type, or fail with Spark's analysis error
//! class and message parameters. The ground truth is
//! `tests/fixtures/spark-4.2.0/coercion-matrix.json` (generated from a real
//! Spark 4.2 run by `tests/scripts/gen_coercion_matrix.py`); `typeof` is
//! analysis-transparent, so the test resolves the inner expression (the
//! `UNION ALL` query itself for `union` rows). The rows the analyzer cannot
//! express yet (types or functions the engine lacks, or a rendering it does
//! not match) are listed, each with a reason, in
//! `tests/fixtures/analysis/coercion-matrix/` (one file per form); the list must
//! match the failures and their reasons exactly, so a fix shrinks it and a
//! regression fails. Rows need the engine (P2-T074): this checks analysis
//! only.
//!
//! `KRISHIV_UPDATE_MANIFEST=1` rewrites the manifest from the failures.
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_common::error::KrishivError;
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf};
use krishiv_sql::{ParserOptions, parse_and_lower};
use krishiv_testkit::manifest_dir::{
    decode_file_name, encode_file_name, read_json_dir, sync_json_dir,
};
use serde_json::{Value, json};

const FIXTURE: &str = "fixtures/spark-4.2.0/coercion-matrix.json";
/// One file per form (`add`, `case`, `union`, ...) holding that form's failing rows.
const MANIFEST_DIR: &str = "fixtures/analysis/coercion-matrix";

/// Manifest file format version this test reads and writes.
const FORMAT_VERSION: u64 = 1;

/// The form of a row id (`add/INT/STRING/ansi_on` is `add`).
fn form_of(id: &str) -> &str {
    id.split('/').next().unwrap_or(id)
}

/// The listed failures (`id -> reason`) across the per-form files. Each file
/// holds `{"format_version", "form", "entries": [{id, reason}]}`; the file name
/// is the [`encode_file_name`] encoding of the form.
fn load_listed(dir: &Path) -> BTreeMap<String, String> {
    let mut listed = BTreeMap::new();
    for (rel, text) in read_json_dir(dir).unwrap() {
        let stem = rel
            .to_str()
            .unwrap()
            .strip_suffix(".json")
            .unwrap_or_default();
        let file: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            file["format_version"].as_u64(),
            Some(FORMAT_VERSION),
            "{}: bad format_version",
            rel.display()
        );
        let form = file["form"].as_str().unwrap().to_owned();
        assert_eq!(
            decode_file_name(stem).as_deref(),
            Some(form.as_str()),
            "{}: file name does not match its form",
            rel.display()
        );
        for e in file["entries"].as_array().unwrap() {
            let id = e["id"].as_str().unwrap().to_owned();
            let reason = e["reason"].as_str().unwrap().to_owned();
            assert_eq!(form_of(&id), form, "{id} is listed under `{form}`");
            assert!(
                listed.insert(id.clone(), reason).is_none(),
                "{id} is listed twice"
            );
        }
    }
    listed
}

/// One matrix row: what Spark resolved the query to.
struct Row {
    id: String,
    sql: String,
    query: String,
    ansi: bool,
    want_type: Option<String>,
    want_class: Option<String>,
    want_params: BTreeMap<String, String>,
}

/// The fixture rows: `SELECT <expr>` for expression rows (the `UNION ALL`
/// query itself for `union` rows).
fn rows(root: &std::path::Path) -> Vec<Row> {
    let doc: Value =
        serde_json::from_str(&std::fs::read_to_string(root.join(FIXTURE)).unwrap()).unwrap();
    assert_eq!(doc["format_version"], 1);
    assert_eq!(doc["spark_version"], "4.2.0");
    doc["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let text = |k: &str| r[k].as_str().unwrap().to_owned();
            let query = match r.get("expr") {
                Some(e) => format!("SELECT {}", e.as_str().unwrap()),
                None => text("sql"),
            };
            Row {
                id: text("id"),
                sql: text("sql"),
                query,
                ansi: r["mode"].as_str().unwrap() == "ansi_on",
                want_type: r.get("type").and_then(|t| t.as_str()).map(str::to_owned),
                want_class: r
                    .get("error_class")
                    .and_then(|t| t.as_str())
                    .map(str::to_owned),
                want_params: r
                    .get("message_parameters")
                    .and_then(|p| p.as_object())
                    .map(|o| {
                        o.iter()
                            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
                            .collect()
                    })
                    .unwrap_or_default(),
            }
        })
        .collect()
}

/// An error: its class and its message parameters, sorted.
type Failure = (String, BTreeMap<String, String>);

fn failure(e: &KrishivError) -> Failure {
    (
        e.error_class().name().to_owned(),
        e.message_parameters()
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

/// Our analysis of a row's query: the result type, or the error.
fn analyze(query: &str, ansi: bool) -> Result<String, Failure> {
    let plan = parse_and_lower(query, &ParserOptions::default(), SourceId(0))
        .map_err(|e| failure(&e.error))?;
    let conf = ResolutionConf {
        ansi,
        ..ResolutionConf::default()
    };
    let catalog = MemoryCatalog::new("spark_catalog");
    let a = block_on(DefaultAnalyzer.analyze(&plan, &context(catalog, conf)))
        .map_err(|e| failure(&e.error))?;
    a.output
        .first()
        .map(|c| c.data_type.simple_string())
        .ok_or_else(|| ("KRISHIV_NO_OUTPUT".to_owned(), BTreeMap::new()))
}

/// Why a row fails, or `None` when it passes.
fn verdict(row: &Row) -> Option<String> {
    let got = analyze(&row.query, row.ansi);
    match (&row.want_type, &row.want_class, got) {
        (Some(want), None, Ok(have)) if have == *want => None,
        (Some(want), None, Ok(have)) => Some(format!("resolves to {have} where Spark has {want}")),
        (Some(want), None, Err((class, params))) => {
            Some(format!("{class} {params:?} where Spark resolves to {want}"))
        }
        (None, Some(class), Err((have, params))) if have == *class && params == row.want_params => {
            None
        }
        (None, Some(class), Err((have, params))) => Some(format!(
            "{have} {params:?} where Spark has {class} {:?}",
            row.want_params
        )),
        (None, Some(class), Ok(have)) => {
            Some(format!("resolves to {have} where Spark has {class}"))
        }
        _ => Some("row is neither a type nor an error".to_owned()),
    }
}

#[test]
fn coercion_matrix_analyzes_as_spark_does() {
    let root = krishiv_testkit::tests_dir();
    let rows = rows(&root);
    let mut failures: BTreeMap<String, String> = BTreeMap::new();
    for row in &rows {
        if let Some(why) = verdict(row) {
            failures.insert(row.id.clone(), format!("{} | {why}", row.sql));
        }
    }
    let (total, passed) = (rows.len(), rows.len() - failures.len());
    // Of 15,038 matrix rows, 13,163 resolve as Spark resolves them (319 more
    // since interval literals and arithmetic, P2-T001b; 87 more since a
    // string beside a number is a `double` with ANSI off and `sum`/`avg` take
    // a timestamp; 270 more since comparisons, `IN` and `CASE` coerce a
    // string implicitly with ANSI off, R1-Q-3; 336 more since an equality
    // over maps is named `=` and `nullif` shows Spark's rewritten comparison).
    assert_eq!((total, passed), (15038, 13221));
    let dir = root.join(MANIFEST_DIR);
    if std::env::var_os("KRISHIV_UPDATE_MANIFEST").is_some() {
        let mut by_form: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
        for (id, reason) in &failures {
            by_form
                .entry(form_of(id))
                .or_default()
                .push(json!({"id": id, "reason": reason}));
        }
        let wanted: BTreeMap<PathBuf, String> = by_form
            .into_iter()
            .map(|(form, entries)| {
                let doc =
                    json!({"format_version": FORMAT_VERSION, "form": form, "entries": entries});
                (
                    PathBuf::from(format!("{}.json", encode_file_name(form))),
                    serde_json::to_string_pretty(&doc).unwrap() + "\n",
                )
            })
            .collect();
        sync_json_dir(&dir, &wanted).unwrap();
    }
    let listed = load_listed(&dir);
    let new: Vec<_> = failures
        .iter()
        .filter(|(k, _)| !listed.contains_key(*k))
        .collect();
    let fixed: Vec<_> = listed
        .keys()
        .filter(|k| !failures.contains_key(*k))
        .collect();
    // A listed row that now fails otherwise: the reason changed.
    let changed: Vec<_> = failures
        .iter()
        .filter(|(k, why)| listed.get(*k).is_some_and(|was| was != *why))
        .map(|(k, why)| (k, &listed[k], why))
        .collect();
    assert!(
        new.is_empty() && fixed.is_empty() && changed.is_empty(),
        "unlisted failures: {new:#?}\nlisted but passing: {fixed:#?}\n\
         failing for another reason (listed, now): {changed:#?}"
    );
}

/// Spark 4.2.0 with `spark.sql.ansi.enabled=false` (`BooleanEqualityTypeCoercion`): `=` and `<=>` between a
/// boolean and a number cast the boolean to the number's type, and a comparison with a numeric literal 1 or
/// 0 is the boolean itself (`b = 1` is `b`, `0 <=> b` is `((b IS NOT NULL) AND (NOT b))`), which the column
/// name shows. Names and rows from a run of the 4.2.0 oracle.
#[test]
fn boolean_equality_with_ansi_off_is_spark_boolean_equality()
-> Result<(), Box<dyn std::error::Error>> {
    let s = krishiv_session::Session::new()?;
    futures::executor::block_on(s.sql("SET spark.sql.ansi.enabled=false"))?;
    let run = |sql: &str| -> Result<(Vec<String>, Vec<String>), Box<dyn std::error::Error>> {
        let batches =
            futures::executor::block_on(futures::executor::block_on(s.sql(sql))?.collect())?;
        let names = batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut rows = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                let row: String = b
                    .columns()
                    .iter()
                    .map(|c| {
                        match (
                            arrow_array::Array::is_null(c, r),
                            arrow_array::cast::AsArray::as_boolean(c).value(r),
                        ) {
                            (true, _) => 'n',
                            (false, true) => 't',
                            (false, false) => 'f',
                        }
                    })
                    .collect();
                rows.push(row);
            }
        }
        Ok((names, rows))
    };
    let cases: [(&str, &[&str], &[&str]); 6] = [
        (
            "SELECT b = n, n <=> b, b <> n FROM VALUES (true, 1), (true, 2), (false, 0), (false, -1), (NULL, 1), \
             (true, NULL) AS t(b, n)",
            &["(b = n)", "(n <=> b)", "(NOT (b = n))"],
            &["ttf", "fft", "ttf", "fft", "nfn", "nfn"],
        ),
        (
            "SELECT b = d, d <=> b FROM VALUES (true, 1.0D), (true, 0.5D), (false, 0.0D), (NULL, 0.0D) AS t(b, d)",
            &["(b = d)", "(d <=> b)"],
            &["tt", "ff", "tt", "nf"],
        ),
        (
            "SELECT b = CAST(1.00 AS DECIMAL(10,2)), b <=> CAST(0 AS DECIMAL(10,2)) FROM VALUES (true), (false), \
             (NULL) AS t(b)",
            &[
                "(b = CAST(1.00 AS DECIMAL(10,2)))",
                "(b <=> CAST(0 AS DECIMAL(10,2)))",
            ],
            &["tf", "ft", "nf"],
        ),
        (
            "SELECT 1 = b, 0 = b, b <=> 1, 0.0D = b, b = 2.5D, b = CAST(NULL AS INT) FROM VALUES (true), (false), \
             (NULL) AS t(b)",
            &[
                "b",
                "(NOT b)",
                "((b IS NOT NULL) AND b)",
                "(NOT b)",
                "(b = 2.5)",
                "(b = CAST(NULL AS INT))",
            ],
            &["tftffn", "ftftfn", "nnfnnn"],
        ),
        (
            "SELECT true = 1, false = 0, true = 2, true <=> 1, false <=> 0, CAST(NULL AS BOOLEAN) <=> 1, \
             CAST(NULL AS BOOLEAN) = 0, 1.0 = true",
            &[
                "true",
                "(NOT false)",
                "(true = 2)",
                "((true IS NOT NULL) AND true)",
                "((false IS NOT NULL) AND (NOT false))",
                "((CAST(NULL AS BOOLEAN) IS NOT NULL) AND CAST(NULL AS BOOLEAN))",
                "(NOT CAST(NULL AS BOOLEAN))",
                "true",
            ],
            &["ttfttfnt"],
        ),
        (
            "SELECT true = 1.0D, true = 1.0F, false = -0.0D, true = 1.00BD, false = 0.00, true <> 1, false <> 0, \
             1 = false",
            &[
                "true",
                "true",
                "(NOT false)",
                "true",
                "(NOT false)",
                "(NOT true)",
                "(NOT (NOT false))",
                "false",
            ],
            &["tttttfff"],
        ),
    ];
    for (sql, names, rows) in cases {
        let (got_names, got_rows) = run(sql)?;
        assert_eq!(got_names, names, "{sql}");
        assert_eq!(got_rows, rows, "{sql}");
    }
    let (_, rows) = run("SELECT b FROM VALUES (true), (false), (NULL) AS t(b) WHERE b = 1")?;
    assert_eq!(rows, ["t"]);
    // The rule is ANSI off only.
    futures::executor::block_on(s.sql("SET spark.sql.ansi.enabled=true"))?;
    let err = futures::executor::block_on(s.sql("SELECT true = 1"))
        .map(|_| ())
        .unwrap_err();
    assert!(err.to_string().contains("BINARY_OP_DIFF_TYPES"), "{err}");
    Ok(())
}
