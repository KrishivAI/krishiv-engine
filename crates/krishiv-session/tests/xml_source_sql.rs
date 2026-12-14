// SPDX-License-Identifier: Apache-2.0
//! The `xml` source through SQL (`CREATE TABLE … USING xml`) and its limits on hostile input: an external entity
//! or DTD is never fetched, and nested entities do not expand without bound.
#![cfg(test)]
use crate::literal_path;
use literal_path::sql_path;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

fn strings(s: &Session, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for b in block_on(async { s.sql(sql).await.unwrap().collect().await }).unwrap() {
        let c = b.column(0);
        if let Some(v) = c.as_string_opt::<i32>() {
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        } else {
            let v = c.as_string_view();
            out.extend((0..v.len()).map(|i| v.value(i).to_owned()));
        }
    }
    out
}

#[test]
fn a_table_using_xml_reads_its_row_tag() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("f.xml"),
        "<r><row><a>x</a></row><row><a>y</a></row></r>",
    )
    .unwrap();
    let s = Session::new().unwrap();
    block_on(s.sql(&format!(
        "CREATE TABLE t (a STRING) USING xml OPTIONS (rowTag 'row') LOCATION '{}'",
        sql_path(dir.path())
    )))
    .unwrap();
    assert_eq!(strings(&s, "SELECT a FROM t ORDER BY a"), ["x", "y"]);
}

#[test]
fn an_external_entity_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.txt");
    std::fs::write(&secret, "CANARY-DO-NOT-READ").unwrap();
    let doc = dir.path().join("f.xml");
    std::fs::write(
        &doc,
        format!(
            "<!DOCTYPE r [<!ENTITY e SYSTEM \"file://{}\">]><r><row><v>&e;</v></row></r>",
            secret.display()
        ),
    )
    .unwrap();
    let s = Session::new().unwrap();
    let df = s
        .read()
        .format("xml")
        .option("rowTag", "row")
        .load([doc.to_str().unwrap()]);
    match block_on(df.collect()) {
        Ok(batches) => {
            let text = format!("{batches:?}");
            assert!(!text.contains("CANARY"), "the entity was resolved: {text}");
        }
        Err(e) => assert!(!e.to_string().contains("CANARY")),
    }
}

#[test]
fn nested_entities_do_not_expand_without_bound() {
    let dir = tempfile::tempdir().unwrap();
    let mut dtd = String::from("<!ENTITY l0 \"lollollollollollollollollollol\">");
    for i in 1..10 {
        let prev = format!("&l{};", i - 1).repeat(10);
        dtd.push_str(&format!("<!ENTITY l{i} \"{prev}\">"));
    }
    let doc = dir.path().join("f.xml");
    std::fs::write(
        &doc,
        format!("<!DOCTYPE r [{dtd}]><r><row><v>&l9;</v></row></r>"),
    )
    .unwrap();
    let s = Session::new().unwrap();
    let df = s
        .read()
        .format("xml")
        .option("rowTag", "row")
        .load([doc.to_str().unwrap()]);
    // Either outcome is acceptable; what matters is that this returns, small, instead of building ~10 GB.
    if let Ok(batches) = block_on(df.collect()) {
        let bytes: usize = batches
            .iter()
            .map(arrow_array::RecordBatch::get_array_memory_size)
            .sum();
        assert!(bytes < 64 << 20, "{bytes} bytes");
    }
}

#[test]
fn a_read_without_a_row_tag_is_xml_row_tag_missing() {
    let dir = tempfile::tempdir().unwrap();
    let doc = dir.path().join("f.xml");
    std::fs::write(&doc, "<r><row><a>x</a></row></r>").unwrap();
    let s = Session::new().unwrap();
    let df = s.read().format("xml").load([doc.to_str().unwrap()]);
    let err = block_on(df.collect()).unwrap_err().to_string();
    assert!(err.contains("XML_ROW_TAG_MISSING"), "{err}");
}
