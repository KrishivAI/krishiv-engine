// SPDX-License-Identifier: Apache-2.0
//! Local paths whose names object paths used to percent-encode (`~`, `%`, `#`,
//! `^`, `|`, `<`, `>`, `"`, non-ASCII text): a write lands in the directory the
//! path names and a read reads it back, as Spark does. An 8.3 Windows temp
//! directory (`RUNNER~1`) was read as `RUNNER%7E1`.
#![expect(clippy::unwrap_used, reason = "test code")]

use arrow_array::{Array, Int64Array};
use futures::executor::block_on;
use krishiv_session::Session;

/// Names with no glob character (`*`, `?`, `[`, `{` are globs in a read path).
const NAMES: [&str; 8] = [
    "RUNNER~1",
    "a%7Eb",
    "p=a%3Ab",
    "jos\u{e9}",
    "a#b",
    "x^y|z",
    "<q>\"",
    "a b",
];

/// [`NAMES`] a file system can hold: Windows refuses `<`, `>`, `"` and `|` in a name.
fn names() -> Vec<&'static str> {
    NAMES
        .into_iter()
        .filter(|n| !(cfg!(windows) && n.contains(['<', '>', '"', '|'])))
        .collect()
}

/// `path` as SQL text takes it: `/` for `\` (a backslash in a string literal is an escape).
fn sql_text(path: &std::path::Path) -> String {
    path.display().to_string().replace('\\', "/")
}

fn count(s: &Session, sql: &str) -> i64 {
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(c.len(), 1);
    c.value(0)
}

#[test]
fn a_write_and_a_read_use_the_directory_the_path_names() {
    let base = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    for name in names() {
        let dir = base.path().join(name).join("t");
        let path = dir.display().to_string();
        let df = block_on(s.sql("SELECT id FROM range(0, 50, 1, 2)")).unwrap();
        block_on(df.write().parquet(&path)).unwrap();
        let written = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".parquet")
            })
            .count();
        assert!(written > 0, "{name}: no data file in {path}");
        assert_eq!(
            count(
                &s,
                &format!("SELECT count(*) FROM parquet.`{}`", sql_text(&dir))
            ),
            50,
            "{name}"
        );
        // A path relative to the parent with `..` reaches the same directory.
        let dotted = base.path().join(name).join("t").join("..").join("t");
        let dotted = sql_text(&dotted);
        assert_eq!(
            count(&s, &format!("SELECT sum(id) FROM parquet.`{dotted}`")),
            (0..50).sum::<i64>(),
            "{name}"
        );
    }
    // Nothing was written under an encoded name beside them.
    let names: Vec<String> = std::fs::read_dir(base.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !names
            .iter()
            .any(|n| n.contains("%7E1") || n.contains("%25")),
        "{names:?}"
    );
}

#[test]
fn a_table_located_below_such_a_directory_takes_inserts_and_reads_them() {
    let base = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    for (i, name) in names().iter().enumerate() {
        let dir = base.path().join(name).join("loc");
        let path = dir.display().to_string();
        let t = format!("t{i}");
        block_on(s.sql(&format!(
            "CREATE TABLE {t} (id BIGINT) USING parquet LOCATION '{}'",
            sql_text(&dir).replace('\'', "\\'")
        )))
        .unwrap();
        block_on(
            block_on(s.sql(&format!("INSERT INTO {t} SELECT id FROM range(7)")))
                .unwrap()
                .collect(),
        )
        .unwrap();
        block_on(
            block_on(s.sql(&format!("INSERT INTO {t} SELECT id FROM range(3)")))
                .unwrap()
                .collect(),
        )
        .unwrap();
        assert_eq!(
            count(&s, &format!("SELECT count(*) FROM {t}")),
            10,
            "{name}"
        );
        assert!(
            std::fs::read_dir(&dir).unwrap().count() > 0,
            "{name}: {path}"
        );
    }
}

/// The names of the plain files below `dir`, relative to it.
#[cfg(unix)]
fn files_below(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let name = e.file_name().to_string_lossy().into_owned();
        if e.file_type().unwrap().is_dir() {
            out.extend(
                files_below(&e.path())
                    .into_iter()
                    .map(|n| format!("{name}/{n}")),
            );
        } else {
            out.push(name);
        }
    }
    out
}

/// A data file whose name ends in `#<digits>` is a data file to Spark 4.2.0: a directory read, a
/// path and a glob read it; names starting with `.` or `_` stay hidden.
#[cfg(unix)]
#[test]
fn a_file_named_hash_digits_is_read() {
    let base = tempfile::tempdir().unwrap();
    let dir = base.path().join("in");
    std::fs::create_dir(&dir).unwrap();
    for (name, v) in [
        ("x#123", 1),
        ("y.csv", 2),
        (".h#1", 3),
        ("_u#1", 4),
        ("a#b#2", 5),
    ] {
        std::fs::write(dir.join(name), format!("{v}\n")).unwrap();
    }
    let s = Session::new().unwrap();
    let sum = |path: &std::path::Path| {
        count(
            &s,
            &format!(
                "SELECT sum(CAST(_c0 AS BIGINT)) FROM csv.`{}`",
                sql_text(path)
            ),
        )
    };
    assert_eq!(sum(&dir), 8);
    assert_eq!(sum(&dir.join("x#123")), 1);
    assert_eq!(sum(&dir.join("x#*")), 1);
}

/// Spark 4.2.0: a static overwrite replaces `x#1` as any file; a dynamic one keeps the `x#2` of a
/// partition it does not write and replaces the `x#1` of the one it does, whatever their age.
#[cfg(unix)]
#[test]
fn an_overwrite_treats_a_file_named_hash_digits_as_data() {
    for (mode, kept) in [("dynamic", true), ("static", false)] {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("t");
        for (part, name) in [("p=1", "x#1"), ("p=2", "x#2"), ("p=2", ".notes#2")] {
            std::fs::create_dir_all(dir.join(part)).unwrap();
            let file = dir.join(part).join(name);
            std::fs::write(&file, "7\n").unwrap();
            // Older than the grace of the sweep of unfinished uploads.
            std::fs::File::options()
                .write(true)
                .open(&file)
                .unwrap()
                .set_modified(
                    std::time::SystemTime::now() - std::time::Duration::from_secs(3 * 3600),
                )
                .unwrap();
        }
        let s = Session::new().unwrap();
        block_on(s.sql(&format!(
            "SET spark.sql.sources.partitionOverwriteMode = {mode}"
        )))
        .unwrap();
        let df = block_on(s.sql("SELECT 5 AS id, 1 AS p")).unwrap();
        block_on(
            df.write()
                .mode("overwrite")
                .partition_by(["p"])
                .csv(&dir.display().to_string()),
        )
        .unwrap();
        let left = files_below(&dir);
        assert!(!left.iter().any(|n| n == "p=1/x#1"), "{mode}: {left:?}");
        assert_eq!(
            left.iter().any(|n| n == "p=2/x#2"),
            kept,
            "{mode}: {left:?}"
        );
        assert_eq!(
            left.iter().any(|n| n == "p=2/.notes#2"),
            kept,
            "{mode}: {left:?}"
        );
    }
}
