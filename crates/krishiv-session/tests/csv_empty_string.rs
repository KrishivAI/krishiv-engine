// SPDX-License-Identifier: Apache-2.0
//! CSV empty string vs NULL round trip, as Spark 4.2.0 does it (CDX-3). The writer
//! emits `""` for an empty string and nothing for NULL, but under the default
//! options (`nullValue` and `emptyValue` both empty) the reader reads both back as
//! NULL (golden `tests/fixtures/spark-4.2.0/csv.json`, case `defaults`: `2,,"",x`
//! reads `NULL, NULL`). A distinct `nullValue` keeps the two apart.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

fn written(out: &std::path::Path) -> String {
    let mut files: Vec<_> = std::fs::read_dir(out)
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "csv"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|p| std::fs::read_to_string(p).unwrap())
        .collect()
}

fn round_trip(
    session: &Session,
    header: bool,
    null_value: Option<&str>,
) -> (String, Vec<(i32, Option<String>)>) {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let df =
        block_on(session.sql(
            "SELECT * FROM VALUES (1, ''), (2, CAST(NULL AS STRING)), (3, 'x') AS t(id, text)",
        ))
        .unwrap();
    let mut w = df.write().option("header", &header.to_string());
    if let Some(n) = null_value {
        w = w.option("nullValue", n);
    }
    block_on(w.csv(out.to_str().unwrap())).unwrap();
    let text = written(&out);
    let mut r = session
        .read()
        .schema_ddl("id INT, text STRING")
        .unwrap()
        .option("header", &header.to_string());
    if let Some(n) = null_value {
        r = r.option("nullValue", n);
    }
    let back = r.format("csv").load([out.to_str().unwrap()]);
    let mut rows = Vec::new();
    for b in block_on(back.collect()).unwrap() {
        let ids = b.column(0).as_primitive::<arrow_array::types::Int32Type>();
        let t = b.column(1);
        for i in 0..b.num_rows() {
            let v = (!t.is_null(i)).then(|| t.as_string_view().value(i).to_owned());
            rows.push((ids.value(i), v));
        }
    }
    rows.sort();
    (text, rows)
}

#[test]
fn default_options_read_an_empty_string_back_as_null_as_spark() {
    let s = Session::new().unwrap();
    let (text, rows) = round_trip(&s, true, None);
    assert_eq!(text, "id,text\n1,\"\"\n2,\n3,x\n");
    assert_eq!(rows, vec![(1, None), (2, None), (3, Some("x".into()))]);
}

#[test]
fn a_distinct_null_value_keeps_an_empty_string_apart() {
    let s = Session::new().unwrap();
    let (text, rows) = round_trip(&s, true, Some("__NULL__"));
    assert_eq!(text, "id,text\n1,\"\"\n2,__NULL__\n3,x\n");
    assert_eq!(
        rows,
        vec![(1, Some(String::new())), (2, None), (3, Some("x".into()))]
    );
}
