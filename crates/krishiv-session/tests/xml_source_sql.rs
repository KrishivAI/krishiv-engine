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
use std::path::Path;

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
    let text = format!(
        "<!DOCTYPE r [<!ENTITY e SYSTEM \"file://{}\">]><r><row><v>&e;</v></row></r>",
        secret.display()
    );
    let doc = put(&dir, "f.xml", text.as_bytes());
    let s = Session::new().unwrap();
    // Spark: the entity is not defined for the record, so it is one bad record (a row of NULLs with the corrupt text).
    let rows = read_rows(
        &s,
        &doc,
        Some("v STRING, _corrupt_record STRING"),
        &[],
        None,
    )
    .unwrap();
    assert_eq!(rows, [vec![None, some(&text)]]);
    // Without a schema only the corrupt column is inferred.
    let mut r = s.read().format("xml").option("rowTag", "row");
    r = r.option("mode", "PERMISSIVE");
    let schema = block_on(r.load([doc.to_str().unwrap()]).schema()).unwrap();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["_corrupt_record"]);
}

#[test]
fn nested_entities_do_not_expand_without_bound() {
    let dir = tempfile::tempdir().unwrap();
    let mut dtd = String::from("<!ENTITY l0 \"lollollollollollollollollollol\">");
    for i in 1..10 {
        let prev = format!("&l{};", i - 1).repeat(10);
        dtd.push_str(&format!("<!ENTITY l{i} \"{prev}\">"));
    }
    let text = format!("<!DOCTYPE r [{dtd}]><r><row><v>&l9;</v></row></r>");
    let doc = put(&dir, "f.xml", text.as_bytes());
    let s = Session::new().unwrap();
    // The record is refused (entities past the bound, as an undefined one is): one bad record, quickly and small, instead of ~10 GB.
    let rows = read_rows(
        &s,
        &doc,
        Some("v STRING, _corrupt_record STRING"),
        &[],
        None,
    )
    .unwrap();
    assert_eq!(rows, [vec![None, some(&text)]]);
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

// ---------------------------------------------------------------------------
// Files that are not well-formed, projections, sessions and writes (the Opus review of #1280).
// ---------------------------------------------------------------------------

type Rows = Vec<Vec<Option<String>>>;

/// The rows of `file` read with `ddl` (or inferred) under `options`, each cell as text.
fn read_rows(
    s: &Session,
    file: &Path,
    ddl: Option<&str>,
    options: &[(&str, &str)],
    select: Option<&[&str]>,
) -> Result<Rows, krishiv_common::error::KrishivError> {
    let mut r = s.read().format("xml").option("rowTag", "row");
    if let Some(d) = ddl {
        r = r.schema_ddl(d)?;
    }
    for (k, v) in options {
        r = r.option(k, v);
    }
    let mut df = r.load([file.to_str().unwrap()]);
    if let Some(cols) = select {
        block_on(df.create_or_replace_temp_view("xml_rows"))?;
        df = block_on(s.sql(&format!("SELECT {} FROM xml_rows", cols.join(", "))))?;
    }
    let batches = block_on(df.collect())?;
    let mut rows = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            rows.push(
                (0..b.num_columns())
                    .map(|c| {
                        let a = b.column(c);
                        (!a.is_null(i))
                            .then(|| arrow_cast::display::array_value_to_string(a, i).unwrap())
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

fn some(s: &str) -> Option<String> {
    Some(s.to_owned())
}

fn put(dir: &tempfile::TempDir, name: &str, bytes: &[u8]) -> std::path::PathBuf {
    let p = dir.path().join(name);
    std::fs::write(&p, bytes).unwrap();
    p
}

const CUT: &str = "<r><row><a>1</a></row><row><a>2</a></row><row><a>3";
const DDL: &str = "a INT, _corrupt_record STRING";

#[test]
fn a_file_cut_off_inside_a_row_is_one_bad_record_in_every_mode() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(&dir, "f.xml", CUT.as_bytes());
    let s = Session::new().unwrap();
    assert_eq!(
        read_rows(&s, &f, Some(DDL), &[], None).unwrap(),
        [
            vec![some("1"), None],
            vec![some("2"), None],
            vec![None, some(CUT)],
        ]
    );
    assert_eq!(
        read_rows(&s, &f, Some(DDL), &[("mode", "DROPMALFORMED")], None).unwrap(),
        [vec![some("1"), None], vec![some("2"), None]]
    );
    let err = read_rows(&s, &f, Some("a INT"), &[("mode", "FAILFAST")], None).unwrap_err();
    assert!(err.to_string().contains("FAILED_READ_FILE"), "{err}");
}

#[test]
fn a_mismatched_end_tag_is_one_bad_record_and_the_file_ends_there() {
    let dir = tempfile::tempdir().unwrap();
    let text = "<r><row><a>1</a></row><row><a>2</b></row><row><a>3</a></row></r>";
    let f = put(&dir, "f.xml", text.as_bytes());
    let s = Session::new().unwrap();
    // Spark 4.2.0: the rows before the break, one bad row with the whole
    // file's text, nothing after it.
    assert_eq!(
        read_rows(&s, &f, Some(DDL), &[], None).unwrap(),
        [vec![some("1"), None], vec![None, some(text)]]
    );
}

#[test]
fn inference_sees_a_broken_record_as_the_mode_says() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(&dir, "f.xml", CUT.as_bytes());
    let s = Session::new().unwrap();
    let cols = |o: &[(&str, &str)]| {
        let mut r = s.read().format("xml").option("rowTag", "row");
        for (k, v) in o {
            r = r.option(k, v);
        }
        let schema = block_on(r.load([f.to_str().unwrap()]).schema()).unwrap();
        schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(cols(&[]), ["_corrupt_record", "a"]);
    assert_eq!(cols(&[("mode", "DROPMALFORMED")]), ["a"]);
}

#[test]
fn a_column_the_query_does_not_read_cannot_change_the_ones_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(&dir, "f.xml", b"<r><row><a>oops</a><b>keep</b></row></r>");
    let s = Session::new().unwrap();
    for options in [&[][..], &[("mode", "DROPMALFORMED")][..]] {
        assert_eq!(
            read_rows(&s, &f, Some("a INT, b STRING"), options, Some(&["b"])).unwrap(),
            [vec![some("keep")]]
        );
    }
    // The bad column read: PERMISSIVE gives NULL, DROPMALFORMED drops the row.
    assert_eq!(
        read_rows(&s, &f, Some("a INT, b STRING"), &[], Some(&["a"])).unwrap(),
        [vec![None]]
    );
    assert!(
        read_rows(
            &s,
            &f,
            Some("a INT, b STRING"),
            &[("mode", "DROPMALFORMED")],
            Some(&["a"])
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn dropmalformed_drops_rows_when_the_schema_names_the_corrupt_column() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(
        &dir,
        "f.xml",
        b"<r><row><a>1</a></row><row><a>oops</a></row><row><a>3</a></row></r>",
    );
    let s = Session::new().unwrap();
    assert_eq!(
        read_rows(&s, &f, Some(DDL), &[("mode", "DROPMALFORMED")], None).unwrap(),
        [vec![some("1"), None], vec![some("3"), None]]
    );
}

#[test]
fn a_byte_order_mark_and_a_declared_charset_are_followed() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let mut bom = vec![0xEF, 0xBB, 0xBF];
    bom.extend_from_slice("<r><row><a>é</a></row><row><a>ü</a></row></r>".as_bytes());
    let f = put(&dir, "bom.xml", &bom);
    assert_eq!(
        read_rows(&s, &f, Some("a STRING"), &[], None).unwrap(),
        [vec![some("é")], vec![some("ü")]]
    );
    let mut latin = b"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><r><row><a>caf".to_vec();
    latin.extend_from_slice(&[0xE9]);
    latin.extend_from_slice(b"</a></row></r>");
    let f = put(&dir, "latin.xml", &latin);
    assert_eq!(
        read_rows(&s, &f, Some("a STRING"), &[], None).unwrap(),
        [vec![some("café")]]
    );
    // Bytes that are not UTF-8 are an error, not U+FFFD.
    let f = put(&dir, "bad.xml", b"<r><row><a>caf\xE9</a></row></r>");
    assert!(read_rows(&s, &f, Some("a STRING"), &[], None).is_err());
}

#[test]
fn a_namespaced_row_is_read_with_ignore_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(
        &dir,
        "f.xml",
        b"<r xmlns:p=\"urn:p\"><p:row><a>1</a></p:row></r>",
    );
    let s = Session::new().unwrap();
    assert_eq!(
        read_rows(&s, &f, Some("a INT"), &[("ignoreNamespace", "true")], None).unwrap(),
        [vec![some("1")]]
    );
}

#[test]
fn the_row_tag_is_trimmed_and_cannot_be_empty_or_hold_brackets() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(
        &dir,
        "f.xml",
        b"<r><row><a>1</a></row><row><a>2</a></row></r>",
    );
    let s = Session::new().unwrap();
    let read = |tag: &str| {
        let df = s
            .read()
            .format("xml")
            .option("rowTag", tag)
            .schema_ddl("a INT")
            .unwrap()
            .load([f.to_str().unwrap()]);
        block_on(df.collect())
    };
    assert_eq!(
        read(" row ")
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
    assert!(read("").is_err());
    assert!(read("<row>").is_err());
}

#[test]
fn options_this_source_does_not_implement_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(&dir, "f.xml", b"<r><row><a>1</a></row></r>");
    let s = Session::new().unwrap();
    for (k, v) in [("singleVariantColumn", "v"), ("samplingRatio", "0.5")] {
        let err = read_rows(&s, &f, None, &[(k, v)], None)
            .unwrap_err()
            .to_string();
        assert!(err.contains(k), "{err}");
    }
    // `en-US` is Spark's default locale.
    assert_eq!(
        read_rows(&s, &f, Some("a INT"), &[("locale", "en-US")], None).unwrap(),
        [vec![some("1")]]
    );
}

#[test]
fn timestamps_read_and_write_in_the_session_zone() {
    let dir = tempfile::tempdir().unwrap();
    let f = put(
        &dir,
        "f.xml",
        b"<r><row><t>2020-01-02 03:04:05</t></row></r>",
    );
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.session.timeZone = America/New_York")).unwrap();
    block_on(s.sql(&format!(
        "CREATE TABLE tz (t TIMESTAMP) USING xml OPTIONS (rowTag 'row') LOCATION '{}'",
        sql_path(dir.path())
    )))
    .unwrap();
    assert_eq!(
        strings(&s, "SELECT CAST(CAST(t AS BIGINT) AS STRING) FROM tz"),
        ["1577952245"]
    );
    let out = dir.path().join("out");
    let df = block_on(s.sql("SELECT TIMESTAMP '2020-01-02 03:04:05' AS t")).unwrap();
    block_on(
        df.write()
            .format("xml")
            .option("rowTag", "row")
            .save(out.to_str().unwrap()),
    )
    .unwrap();
    let text = part_text(&out);
    assert!(
        text.contains("<t>2020-01-02T03:04:05.000-05:00</t>"),
        "{text}"
    );
    drop(f);
}

/// The text of the one part file under `dir`.
fn part_text(dir: &Path) -> String {
    let mut parts: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_string_lossy().contains(".xml"))
        .collect();
    assert_eq!(parts.len(), 1, "{parts:?}");
    String::from_utf8(std::fs::read(parts.pop().unwrap()).unwrap()).unwrap()
}

fn write_text(sql: &str, options: &[(&str, &str)]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    let df = block_on(s.sql(sql)).unwrap();
    let mut w = df.write().format("xml").option("rowTag", "row");
    for (k, v) in options {
        w = w.option(k, v);
    }
    block_on(w.save(out.to_str().unwrap())).unwrap();
    part_text(&out)
}

#[test]
fn a_value_with_a_line_break_is_written_as_it_is() {
    let text = write_text("SELECT 'l1\nl2' AS s, 'x' AS k", &[]);
    assert!(text.contains("<s>l1\nl2</s>"), "{text:?}");
    assert!(text.contains("\n    <row>"), "{text:?}");
}

#[test]
fn the_indent_sets_the_level_of_the_row() {
    let two = write_text("SELECT 1 AS a", &[("indent", "  ")]);
    assert!(
        two.contains("\n  <row>\n    <a>1</a>\n  </row>\n</ROWS>"),
        "{two:?}"
    );
    let none = write_text("SELECT 1 AS a", &[("indent", "")]);
    assert!(none.contains("\n<row><a>1</a></row>\n</ROWS>"), "{none:?}");
}

#[test]
fn the_root_tag_may_carry_attributes() {
    let text = write_text("SELECT 1 AS a", &[("rootTag", "books foo='bar'")]);
    assert!(text.contains("<books foo=\"bar\">"), "{text:?}");
    assert!(text.trim_end().ends_with("</books>"), "{text:?}");
}

#[test]
fn a_write_of_no_rows_is_an_empty_file() {
    let text = write_text("SELECT 1 AS a WHERE false", &[]);
    assert_eq!(text, "");
}

#[test]
fn a_gzip_write_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT 1 AS a UNION ALL SELECT 2")).unwrap();
    block_on(
        df.write()
            .format("xml")
            .option("rowTag", "row")
            .option("compression", "gzip")
            .save(out.to_str().unwrap()),
    )
    .unwrap();
    let gz: Vec<_> = std::fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_string_lossy().ends_with(".xml.gz"))
        .collect();
    assert!(!gz.is_empty());
    let mut rows = Vec::new();
    for f in &gz {
        rows.extend(read_rows(&s, f, Some("a INT"), &[], None).unwrap());
        // And inferred.
        assert!(!read_rows(&s, f, None, &[], None).unwrap().is_empty());
    }
    rows.sort();
    assert_eq!(rows, [vec![some("1")], vec![some("2")]]);
}

#[test]
fn the_first_markup_error_is_one_bad_record_in_every_mode() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    // (file, rows before the error) as Spark 4.2.0 reads them: the rows before
    // the break, then one bad row whose text is the whole file, then nothing.
    let files = [
        (
            "<r><g><row><a>1</b></row></g><g><row><a>2</a></row></g><x></y><row><a>3</a></row></r>",
            None,
        ),
        (
            "<r><row><a>1</a></row><x></y><row><a>2</a></row></r>",
            Some("1"),
        ),
        (
            "<r><row><a></b><row><a>9</a></row></row><row><a>3</a></row></r>",
            None,
        ),
        (
            "<r><x a=\"1></x><row><a>2</a></row><row><a>3</a></row></r>",
            None,
        ),
        ("<row><a>1</a></row><row><a>2</a></row>", Some("1")),
        (
            "<r><row><a>1</a></row><x>&foo;</x><row><a>2</a></row></r>",
            Some("1"),
        ),
        (
            "<r><row><a>1</a></row></r><r><row><a>2</a></row></r>",
            Some("1"),
        ),
        (
            "<?xml version=\"1.0\"?><!DOCTYPE r [<!ENTITY e \"z\">]><r><row><a>1</a></row><x>&e;</x><row><a>2</a></row></r>",
            Some("1"),
        ),
        (
            "<r><row><a>1</a></row><x>a < b</x><row><a>2</a></row></r>",
            Some("1"),
        ),
        (
            "<r><row><a>1</a></row><row x=\"a<b\"><a>2</a></row><row><a>3</a></row></r>",
            Some("1"),
        ),
        ("<r><row><a>1</a></row></r>junk", Some("1")),
        ("junk<r><row><a>1</a></row></r>", None),
    ];
    for (n, (text, before)) in files.iter().enumerate() {
        let f = put(&dir, &format!("g{n}.xml"), text.as_bytes());
        let mut want = Vec::new();
        if let Some(a) = before {
            want.push(vec![some(a), None]);
        }
        let kept = want.clone();
        want.push(vec![None, some(text)]);
        assert_eq!(
            read_rows(&s, &f, Some(DDL), &[], None).unwrap(),
            want,
            "{text}"
        );
        assert_eq!(
            read_rows(&s, &f, Some(DDL), &[("mode", "DROPMALFORMED")], None).unwrap(),
            kept,
            "{text}"
        );
        let err = read_rows(&s, &f, Some("a INT"), &[("mode", "FAILFAST")], None).unwrap_err();
        assert!(err.to_string().contains("FAILED_READ_FILE"), "{err}");
    }
}

#[test]
fn a_large_file_of_good_records_is_read_in_full_batches() {
    let dir = tempfile::tempdir().unwrap();
    let mut text = String::from("<r>");
    for i in 0..9000 {
        text.push_str(&format!("<row><a>{i}</a></row>"));
    }
    text.push_str("</r>");
    assert!(text.len() > 64 << 10);
    let f = put(&dir, "big.xml", text.as_bytes());
    let s = Session::new().unwrap();
    let df = s
        .read()
        .format("xml")
        .option("rowTag", "row")
        .schema_ddl("a INT")
        .unwrap()
        .load([f.to_str().unwrap()]);
    let sizes: Vec<usize> = block_on(df.collect())
        .unwrap()
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .collect();
    assert_eq!(sizes.iter().sum::<usize>(), 9000);
    assert!(sizes.len() <= 3, "{sizes:?}");
}

#[test]
fn inference_over_files_gives_time_under_the_4_3_gate() {
    use krishiv_plan::analyzer::SparkProfile;
    let dir = tempfile::tempdir().unwrap();
    let doc = dir.path().join("f.xml");
    std::fs::write(&doc, "<r><row><t>14:30:45</t></row></r>").unwrap();
    for (enabled, time) in [(false, false), (true, true)] {
        let s = Session::builder()
            .profile(SparkProfile::V4_3)
            .build()
            .unwrap();
        block_on(s.sql(&format!("SET spark.sql.timeType.enabled = {enabled}"))).unwrap();
        let df = s.read().format("xml").option("rowTag", "row");
        let schema = block_on(df.load([doc.to_str().unwrap()]).schema()).unwrap();
        let ty = schema.field(0).data_type().clone();
        assert_eq!(
            matches!(ty, arrow_schema::DataType::Time64(_)),
            time,
            "{enabled}: {ty}"
        );
    }
}

#[test]
fn a_write_trims_its_row_tag_as_a_read_does() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT 'x' AS a")).unwrap();
    block_on(
        df.write()
            .option("rowTag", " book ")
            .xml(out.to_str().unwrap()),
    )
    .unwrap();
    let r = s.read().format("xml").option("rowTag", "book");
    let batches = block_on(r.load([out.to_str().unwrap()]).collect()).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
}

#[test]
fn case_sensitivity_is_the_sessions_as_in_spark() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("f.xml");
    std::fs::write(&file, "<ROWS><ROW><a>1</a></ROW><ROW><A>x</A></ROW></ROWS>").unwrap();
    // Spark 4.2.0: the session setting decides; a read option of that name is ignored.
    for (session, option, expected) in [
        ("false", "true", &["a"][..]),
        ("true", "false", &["A", "a"][..]),
    ] {
        let s = Session::new().unwrap();
        block_on(s.sql(&format!("SET spark.sql.caseSensitive={session}"))).unwrap();
        let r = s
            .read()
            .format("xml")
            .option("rowTag", "ROW")
            .option("spark.sql.caseSensitive", option);
        let schema = block_on(r.load([file.to_str().unwrap()]).schema()).unwrap();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, expected, "caseSensitive={session}");
        let ddl = strings(&s, "SELECT schema_of_xml('<r><a>1</a><A>x</A></r>')");
        let merged = if session == "true" {
            "STRUCT<A: STRING, a: BIGINT>"
        } else {
            "STRUCT<a: ARRAY<STRING>>"
        };
        assert_eq!(ddl, [merged]);
    }
}
