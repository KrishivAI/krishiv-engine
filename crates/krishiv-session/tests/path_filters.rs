// SPDX-License-Identifier: Apache-2.0
//! The file-source options `pathGlobFilter`, `modifiedBefore` and `modifiedAfter` choose the files a
//! read keeps (QA S2-1: they were accepted and ignored). Expected rows from Spark 4.3.0 runs over the
//! same layout (`~/krishiv-data/tmp/opus1-glob/t.scala`, `t2.scala`, outputs `out.txt`, `out2.txt`).
#![expect(clippy::unwrap_used, reason = "test code")]

use std::fs;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_session::{DataFrame, Session};

fn write(path: &Path, text: &str, epoch_seconds: u64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
    let file = fs::File::options().write(true).open(path).unwrap();
    file.set_modified(UNIX_EPOCH + Duration::from_secs(epoch_seconds))
        .unwrap();
}

/// 2000-01-01T00:00:00Z, 2020-06-01T12:00:00Z, 2030-01-01T00:00:00Z.
const Y2000: u64 = 946_684_800;
const JUNE_2020_NOON: u64 = 1_591_012_800;
const Y2030: u64 = 1_893_456_000;

/// `d/old.csv` (2000, row 1), `d/new.csv` (2030, row 2), `d/x.data` (2020-06-01 noon, row 3),
/// `d/sub/old.csv` (2000, row 4); `p/k=1/a.csv` (row 1), `p/k=x/b.csv` (row 2).
fn layout(root: &Path) {
    let d = root.join("d");
    write(&d.join("old.csv"), "a\n1\n", Y2000);
    write(&d.join("new.csv"), "a\n2\n", Y2030);
    write(&d.join("x.data"), "a\n3\n", JUNE_2020_NOON);
    write(&d.join("sub/old.csv"), "a\n4\n", Y2000);
    write(&root.join("p/k=1/a.csv"), "a\n1\n", Y2000);
    write(&root.join("p/k=x/b.csv"), "a\n2\n", Y2000);
}

fn csv(s: &Session, path: &Path, options: &[(&str, &str)]) -> DataFrame {
    let mut r = s
        .read()
        .format("csv")
        .option("header", "true")
        .option("timeZone", "UTC");
    for (k, v) in options {
        r = r.option(k, v);
    }
    r.load([path.to_str().unwrap()])
}

fn text(a: &dyn Array, r: usize) -> String {
    match a.data_type() {
        DataType::Utf8View => a.as_string_view().value(r).to_owned(),
        DataType::Int32 => a
            .as_primitive::<arrow_array::types::Int32Type>()
            .value(r)
            .to_string(),
        _ => a.as_string::<i32>().value(r).to_owned(),
    }
}

/// The schema as `name:type` and the sorted rows joined by `|`.
fn read(df: &DataFrame) -> (Vec<String>, Vec<String>) {
    let schema = block_on(df.schema()).unwrap();
    let names = schema
        .fields()
        .iter()
        .map(|f| format!("{}:{}", f.name(), f.data_type()))
        .collect();
    let mut rows = Vec::new();
    for b in block_on(df.collect()).unwrap() {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b.columns().iter().map(|c| text(c, r)).collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort();
    (names, rows)
}

fn rows(df: &DataFrame) -> Vec<String> {
    read(df).1
}

fn error_class(df: &DataFrame) -> (String, String) {
    let e = block_on(df.schema())
        .err()
        .or_else(|| block_on(df.collect()).err())
        .unwrap();
    (e.error_class().name().to_owned(), e.to_string())
}

#[test]
fn path_glob_filter_keeps_the_matching_file_names() {
    let dir = tempfile::tempdir().unwrap();
    layout(dir.path());
    let s = Session::new().unwrap();
    let d = dir.path().join("d");
    assert_eq!(rows(&csv(&s, &d, &[("pathGlobFilter", "old*")])), ["1"]);
    assert_eq!(
        rows(&csv(&s, &d, &[("pathGlobFilter", "{old,x}.*")])),
        ["1", "3"]
    );
    assert_eq!(
        rows(&csv(&s, &d, &[("pathGlobFilter", "[!o]*")])),
        ["2", "3"]
    );
    assert_eq!(
        rows(&csv(&s, &d, &[("pathGlobFilter", "*.c?v")])),
        ["1", "2"]
    );
    assert_eq!(rows(&csv(&s, &d, &[("PATHGLOBFILTER", "old*")])), ["1"]);
    // Names only: the directory part of a file is not matched; `recursiveFileLookup` reads `sub/old.csv`.
    assert_eq!(
        rows(&csv(
            &s,
            &d,
            &[("pathGlobFilter", "old*"), ("recursiveFileLookup", "true")]
        )),
        ["1", "4"]
    );
    // Nothing left to infer from.
    for (options, path) in [
        (vec![("pathGlobFilter", "zz*")], d.clone()),
        (vec![("pathGlobFilter", "OLD*")], d.clone()),
        (vec![("pathGlobFilter", "")], d.clone()),
        (vec![("pathGlobFilter", "new*")], d.join("old.csv")),
    ] {
        let (class, msg) = error_class(&csv(&s, &path, &options));
        assert_eq!(class, "UNABLE_TO_INFER_SCHEMA", "{options:?}: {msg}");
    }
    let (class, msg) = error_class(&csv(&s, &d, &[("pathGlobFilter", "{a")]));
    assert_eq!(class, "KRISHIV_INVALID_FORMAT_OPTION_VALUE", "{msg}");
    assert!(
        msg.contains("Illegal file pattern: error parsing regexp: Unclosed group at pos 2: `{a`"),
        "{msg}"
    );
}

#[test]
fn partition_discovery_sees_the_filtered_directories() {
    let dir = tempfile::tempdir().unwrap();
    layout(dir.path());
    let s = Session::new().unwrap();
    let p = dir.path().join("p");
    // `k=x` holds no kept file, yet `k` is typed from it: STRING, as in Spark.
    let (schema, rows) = read(&csv(&s, &p, &[("pathGlobFilter", "a*")]));
    assert_eq!(schema.len(), 2, "{schema:?}");
    assert!(schema[1].starts_with("k:"), "{schema:?}");
    assert_eq!(
        schema_type(&schema, 1),
        schema_type(&schema, 0),
        "{schema:?}"
    );
    assert_eq!(rows, ["1|1"]);
    let (_, rows) = read(&csv(&s, &p, &[("pathGlobFilter", "b*")]));
    assert_eq!(rows, ["2|x"]);
}

/// The type text of column `i` of `schema` (`name:type`): string columns may be `Utf8` or `Utf8View`.
fn schema_type(schema: &[String], i: usize) -> String {
    schema[i].split_once(':').unwrap().1.to_owned()
}

#[test]
fn modified_before_and_after_compare_the_modification_time() {
    let dir = tempfile::tempdir().unwrap();
    layout(dir.path());
    let s = Session::new().unwrap();
    let d = dir.path().join("d");
    let r = |options: &[(&str, &str)]| rows(&csv(&s, &d, options));
    assert_eq!(r(&[("modifiedBefore", "2020-01-01T00:00:00")]), ["1"]);
    assert_eq!(r(&[("modifiedAfter", "2020-01-01T00:00:00")]), ["2", "3"]);
    assert_eq!(r(&[("modifiedAfter", "2020-06-01T12:00:00")]), ["2"]);
    assert_eq!(r(&[("modifiedBefore", "2020-06-01T12:00:00")]), ["1"]);
    assert_eq!(
        r(&[("modifiedBefore", "2020-06-01T12:00:00.001")]),
        ["1", "3"]
    );
    assert_eq!(
        r(&[
            ("modifiedBefore", "2025-01-01"),
            ("modifiedAfter", "2001-01-01"),
            ("pathGlobFilter", "*.data")
        ]),
        ["3"]
    );
    // Outside UTC Spark shifts the file's time to the zone's wall clock too: the boundary for a
    // file at 12:00Z read in Los Angeles (UTC-7) is 22:00 the day before.
    let la = |k: &str, t: &str| r(&[(k, t), ("timeZone", "America/Los_Angeles")]);
    assert_eq!(la("modifiedBefore", "2020-05-31T22:00:00.001"), ["1", "3"]);
    assert_eq!(la("modifiedBefore", "2020-05-31T22:00:00"), ["1"]);
    assert_eq!(la("modifiedAfter", "2020-05-31T21:59:59.999"), ["2", "3"]);
    // The session zone applies without the option.
    s.conf()
        .set("spark.sql.session.timeZone", "America/Los_Angeles")
        .unwrap();
    let mut no_zone = s.read().format("csv").option("header", "true");
    no_zone = no_zone.option("modifiedBefore", "2020-05-31T22:00:00.001");
    assert_eq!(rows(&no_zone.load([d.to_str().unwrap()])), ["1", "3"]);
}

#[test]
fn a_bad_time_is_sparks_error() {
    let dir = tempfile::tempdir().unwrap();
    layout(dir.path());
    let s = Session::new().unwrap();
    let d = dir.path().join("d");
    let (class, msg) = error_class(&csv(&s, &d, &[("modifiedAfter", "garbage")]));
    assert_eq!(class, "_LEGACY_ERROR_TEMP_1294", "{msg}");
    assert!(
        msg.contains("The timestamp provided for the 'modifiedafter' option is invalid. The expected format is 'YYYY-MM-DDTHH:mm:ss', but the provided timestamp: garbage."),
        "{msg}"
    );
    let (class, msg) = error_class(&csv(
        &s,
        &d,
        &[("modifiedBefore", "2020-06-01"), ("timeZone", "Foo/Bar")],
    ));
    assert_eq!(class, "INVALID_TIMEZONE", "{msg}");
}

#[test]
fn parquet_reads_filter_too() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = dir.path().join("pq");
    let out = root.to_str().unwrap();
    block_on(s.sql(&format!(
        "CREATE TABLE src USING parquet LOCATION '{out}' AS SELECT 1 AS id"
    )))
    .and_then(|df| block_on(df.collect()))
    .unwrap();
    let df = s
        .read()
        .option("pathGlobFilter", "*.parquet")
        .parquet([out]);
    assert_eq!(rows(&df), ["1"]);
    let df = s.read().option("pathGlobFilter", "*.csv").parquet([out]);
    assert_eq!(error_class(&df).0, "UNABLE_TO_INFER_SCHEMA");
}
