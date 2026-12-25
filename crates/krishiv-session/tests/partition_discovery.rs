// SPDX-License-Identifier: Apache-2.0
//! Partition discovery for reads by path (P2-T082b, design §2.5): the
//! `name=value` directories the partitioned writer makes read back as
//! columns, typed as Spark infers them.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{DurationMicrosecondType, IntervalYearMonthType};
use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_session::Session;

/// Rows of `sql` with every column cast to a string by the query, sorted.
fn rows(s: &Session, sql: &str) -> Vec<Vec<String>> {
    let df = block_on(s.sql(sql)).unwrap();
    let mut out = Vec::new();
    for b in block_on(df.collect()).unwrap() {
        for r in 0..b.num_rows() {
            out.push(
                b.columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(r) {
                            "NULL".to_owned()
                        } else {
                            match c.data_type() {
                                DataType::Utf8View => c.as_string_view().value(r).to_owned(),
                                _ => c.as_string::<i32>().value(r).to_owned(),
                            }
                        }
                    })
                    .collect(),
            );
        }
    }
    out.sort();
    out
}

/// A table `t(id, year INT, region STRING)` written partitioned by
/// `(year, region)`; returns the root.
fn written(s: &Session, dir: &std::path::Path, years: &[i32], regions: &[Option<&str>]) -> String {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("year", DataType::Int32, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let ids: Vec<i32> = (1..).take(years.len()).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(years.to_vec())),
            Arc::new(StringArray::from(regions.to_vec())),
        ],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    // The tests add files the way another engine would; a log would hide them.
    s.conf()
        .set("krishiv.sql.files.commitProtocol", "NONE")
        .unwrap();
    let root = dir.join("t");
    let root = root.to_str().unwrap().to_owned();
    block_on(
        s.table("t")
            .write()
            .partition_by(["year", "region"])
            .parquet(&root),
    )
    .unwrap();
    root
}

#[test]
fn partition_columns_read_back_typed_and_after_the_data_columns() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(
        &s,
        dir.path(),
        &[2020, 2020, 2021, 2021],
        &[Some("eu"), Some("us"), Some("eu"), None],
    );
    let schema = block_on(s.read().parquet([root.as_str()]).schema()).unwrap();
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().to_string()))
        .collect();
    assert_eq!(
        fields,
        [
            ("id".to_owned(), "Int32".to_owned()),
            ("year".to_owned(), "Int32".to_owned()),
            ("region".to_owned(), "Utf8View".to_owned()),
        ]
    );
    let all = rows(
        &s,
        &format!("SELECT CAST(id AS STRING), CAST(year AS STRING), region FROM parquet.`{root}`"),
    );
    assert_eq!(
        all,
        [
            ["1", "2020", "eu"],
            ["2", "2020", "us"],
            ["3", "2021", "eu"],
            ["4", "2021", "NULL"],
        ]
    );
}

#[test]
fn a_filter_on_a_partition_column_keeps_the_matching_rows() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(
        &s,
        dir.path(),
        &[2020, 2020, 2021, 2021],
        &[Some("eu"), Some("us"), Some("eu"), None],
    );
    let q = |pred: &str| {
        rows(
            &s,
            &format!("SELECT CAST(id AS STRING) FROM parquet.`{root}` WHERE {pred}"),
        )
    };
    assert_eq!(q("year = 2021"), [["3"], ["4"]]);
    assert_eq!(q("region = 'eu' AND id > 1"), [["3"]]);
    assert_eq!(q("region IS NULL"), [["4"]]);
    assert_eq!(q("year = 2020 OR region IS NULL"), [["1"], ["2"], ["4"]]);
    // Only partition columns are read.
    assert_eq!(
        rows(
            &s,
            &format!("SELECT CAST(count(*) AS STRING) FROM parquet.`{root}` WHERE year = 2020")
        ),
        [["2"]]
    );
    assert_eq!(
        rows(
            &s,
            &format!("SELECT DISTINCT CAST(year AS STRING) FROM parquet.`{root}`")
        ),
        [["2020"], ["2021"]]
    );
}

#[test]
fn files_at_different_depths_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    std::fs::copy(
        std::fs::read_dir(format!("{root}/year=2020/region=eu"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "parquet"))
            .unwrap(),
        format!("{root}/year=2020/loose.parquet"),
    )
    .unwrap();
    // One base path, two column lists: Spark 4.2.0 names the lists (`read-user-schema.json`, "partition
    // directories of two depths").
    let e = block_on(s.read().parquet([root.as_str()]).schema()).unwrap_err();
    assert_eq!(e.error_class().name(), "CONFLICTING_PARTITION_COLUMN_NAMES");
}

#[test]
fn a_directory_that_is_not_name_value_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020], &[Some("eu")]);
    std::fs::create_dir(format!("{root}/plain")).unwrap();
    std::fs::copy(
        std::fs::read_dir(format!("{root}/year=2020/region=eu"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "parquet"))
            .unwrap(),
        format!("{root}/plain/f.parquet"),
    )
    .unwrap();
    // Spark 4.2.0: a plain subdirectory beside partition directories is a conflict.
    let e = block_on(s.read().parquet([root.as_str()]).schema()).unwrap_err();
    assert_eq!(e.error_class().name(), "CONFLICTING_DIRECTORY_STRUCTURES");
}

#[test]
fn escaped_values_read_back_unescaped() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(
        &s,
        dir.path(),
        &[2020, 2021],
        &[Some("a/b=c%d"), Some("a%2Fb")],
    );
    assert!(std::path::Path::new(&format!("{root}/year=2020/region=a%2Fb%3Dc%25d")).is_dir());
    let all = rows(&s, &format!("SELECT region FROM parquet.`{root}`"));
    assert_eq!(all, [["a%2Fb"], ["a/b=c%d"]]);
}

#[test]
fn a_csv_read_gets_the_partition_columns_from_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    let csv = dir.path().join("c");
    let csv = csv.to_str().unwrap().to_owned();
    block_on(
        s.table("t")
            .write()
            .partition_by(["year"])
            .format("csv")
            .save(&csv),
    )
    .unwrap();
    let all = rows(
        &s,
        &format!("SELECT _c0, _c1, CAST(year AS STRING) FROM csv.`{csv}`"),
    );
    assert_eq!(all, [["1", "eu", "2020"], ["2", "us", "2021"]]);
    drop(root);
}

#[test]
fn recursive_file_lookup_reads_every_file_without_partition_columns() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    let df = s
        .read()
        .option("recursiveFileLookup", "true")
        .parquet([root.as_str()]);
    let names: Vec<String> = block_on(df.schema())
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert!(!names.contains(&"year".to_owned()), "{names:?}");
    assert!(names.contains(&"id".to_owned()), "{names:?}");
}

#[test]
fn base_path_keeps_partition_columns_of_a_subdirectory() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    let sub = format!("{root}/year=2020");
    let df = s
        .read()
        .option("basePath", root.as_str())
        .parquet([sub.as_str()]);
    let names: Vec<String> = block_on(df.schema())
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert!(names.contains(&"year".to_owned()), "{names:?}");
    assert!(names.contains(&"region".to_owned()), "{names:?}");
    // A basePath that is not a parent of the path is refused.
    let other = tempfile::tempdir().unwrap();
    let df = s
        .read()
        .option("basePath", other.path().to_str().unwrap())
        .parquet([sub.as_str()]);
    let e = block_on(df.schema()).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

#[test]
fn nested_and_repeated_projections_keep_the_column_layout() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    let root = dir.path().join("nested");
    let root = root.to_str().unwrap().to_owned();
    let df = block_on(s.sql("SELECT id, year, named_struct('a', id, 'b', id * 10) AS s FROM t"))
        .unwrap();
    block_on(df.write().partition_by(["year"]).parquet(&root)).unwrap();
    let q = |select: &str| rows(&s, &format!("SELECT {select} FROM parquet.`{root}`"));
    // Two paths of one struct, with the partition column between them.
    assert_eq!(
        q("CAST(s.a AS STRING), CAST(year AS STRING), CAST(s.b AS STRING)"),
        [["1", "2020", "10"], ["2", "2021", "20"]]
    );
    assert_eq!(
        q("CAST(id AS STRING), CAST(id AS STRING), CAST(year AS STRING), CAST(year AS STRING)"),
        [["1", "1", "2020", "2020"], ["2", "2", "2021", "2021"]]
    );
}

#[test]
fn a_glob_reads_each_match_as_its_own_root() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(
        &s,
        dir.path(),
        &[2020, 2020, 2021],
        &[Some("eu"), Some("us"), Some("eu")],
    );
    // A matched directory is a root of its own, so `year` is not a column.
    let ids = rows(
        &s,
        &format!("SELECT CAST(id AS STRING), region FROM parquet.`{root}/year=2020`"),
    );
    assert_eq!(ids, [["1", "eu"], ["2", "us"]]);
    // Two matches each with partition directories are two base paths: Spark 4.2.0 refuses them
    // (`read-user-schema.json`, "a glob over partition directories").
    let globbed = block_on(
        s.read()
            .parquet([format!("{root}/year=202{{0,1}}")])
            .schema(),
    )
    .unwrap_err();
    assert_eq!(
        globbed.error_class().name(),
        "CONFLICTING_DIRECTORY_STRUCTURES"
    );
    let star = rows(
        &s,
        &format!("SELECT CAST(id AS STRING) FROM parquet.`{root}/year=2021/region=e?`"),
    );
    assert_eq!(star, [["3"]]);
    let e = block_on(s.sql(&format!("SELECT * FROM parquet.`{root}/year=1999*`")));
    let e = match e {
        Ok(df) => block_on(df.collect()).unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(e.error_class().name(), "PATH_NOT_FOUND");
}

#[test]
fn merge_schema_unions_the_columns_of_the_files() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = dir.path().join("merged");
    let root = root.to_str().unwrap().to_owned();
    let one = block_on(s.sql("SELECT 1 AS a, 'x' AS b")).unwrap();
    block_on(one.write().parquet(&format!("{root}/p1"))).unwrap();
    let two = block_on(s.sql("SELECT 2 AS a, 3.5D AS c")).unwrap();
    block_on(two.write().parquet(&format!("{root}/p2"))).unwrap();
    let df = s
        .read()
        .option("mergeSchema", "true")
        .option("recursiveFileLookup", "true")
        .parquet([root.as_str()]);
    let mut names: Vec<String> = block_on(df.schema())
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    names.sort();
    assert_eq!(names, ["a", "b", "c"]);
    // A row reads the columns its file lacks as NULL.
    let picked = df
        .select_expr(["CAST(a AS STRING)", "b", "CAST(c AS STRING)"])
        .unwrap();
    let mut got = Vec::new();
    for b in block_on(picked.collect()).unwrap() {
        for r in 0..b.num_rows() {
            got.push(
                (0..3)
                    .map(|c| {
                        let col = b.column(c);
                        if col.is_null(r) {
                            "NULL".to_owned()
                        } else if let Some(v) = col.as_string_opt::<i32>() {
                            v.value(r).to_owned()
                        } else {
                            col.as_string_view().value(r).to_owned()
                        }
                    })
                    .collect::<Vec<_>>(),
            );
        }
    }
    got.sort();
    assert_eq!(got, [["1", "x", "NULL"], ["2", "NULL", "3.5"]]);
    // A column with two types cannot be merged.
    let bad = block_on(s.sql("SELECT 'text' AS a")).unwrap();
    block_on(bad.write().parquet(&format!("{root}/p3"))).unwrap();
    let df = s
        .read()
        .option("mergeSchema", "true")
        .option("recursiveFileLookup", "true")
        .parquet([root.as_str()]);
    let e = block_on(df.schema()).unwrap_err();
    assert_eq!(e.error_class().name(), "CANNOT_MERGE_SCHEMAS");
}

fn parameters(e: &krishiv_common::error::KrishivError) -> [String; 2] {
    ["left", "right"].map(|name| {
        e.message_parameters()
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    })
}

/// Spark 3.5.9 to 4.3.0: `CANNOT_MERGE_SCHEMAS` names the schema merged so far and the file's,
/// and its cause names the types of the top-level column, however deep the mismatch.
#[test]
fn a_schema_merge_refusal_names_both_schemas_and_the_top_level_types() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let format = "parquet";
    for (name, one, two, schemas, types) in [
        (
            "column",
            "SELECT CAST(NULL AS INT) AS a, CAST(NULL AS INT) AS b",
            "SELECT CAST(NULL AS INT) AS a, CAST(NULL AS STRING) AS b",
            [
                "\"STRUCT<a: INT, b: INT>\"",
                "\"STRUCT<a: INT, b: STRING>\"",
            ],
            ["\"INT\"", "\"STRING\""],
        ),
        (
            "deep",
            "SELECT named_struct('x', CAST(NULL AS INT)) AS s",
            "SELECT named_struct('x', CAST(NULL AS BOOLEAN)) AS s",
            [
                "\"STRUCT<s: STRUCT<x: INT> NOT NULL>\"",
                "\"STRUCT<s: STRUCT<x: BOOLEAN> NOT NULL>\"",
            ],
            ["\"STRUCT<x: INT>\"", "\"STRUCT<x: BOOLEAN>\""],
        ),
    ] {
        let root = dir.path().join(format!("{format}_{name}"));
        let root = root.to_str().unwrap().to_owned();
        for (part, sql) in [("d=1", one), ("d=2", two)] {
            let df = block_on(s.sql(sql)).unwrap();
            block_on(df.write().format(format).save(&format!("{root}/{part}"))).unwrap();
        }
        let df = s
            .read()
            .option("mergeSchema", "true")
            .format(format)
            .load([root.as_str()]);
        let e = block_on(df.schema()).unwrap_err();
        assert_eq!(e.error_class().name(), "CANNOT_MERGE_SCHEMAS", "{e}");
        assert_eq!(parameters(&e), schemas, "{format} {name}");
        let cause = e.cause().unwrap();
        assert_eq!(
            cause.error_class().name(),
            "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE"
        );
        assert_eq!(parameters(cause), types, "{format} {name}");
    }
}

/// Spark 3.5.9 to 4.3.0: decimals of one scale merge to the larger precision and both files read.
#[test]
fn merge_schema_widens_decimals_of_one_scale() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let format = "parquet";
    for (name, small, large) in [("long", 10, 12), ("int_long", 9, 12), ("wide", 10, 20)] {
        let root = dir.path().join(format!("{format}_{name}"));
        let root = root.to_str().unwrap().to_owned();
        for (part, value, precision) in [("d=1", 1, small), ("d=2", 2, large)] {
            let sql = format!("SELECT CAST({value} AS DECIMAL({precision}, 2)) AS c");
            let df = block_on(s.sql(&sql)).unwrap();
            block_on(df.write().format(format).save(&format!("{root}/{part}"))).unwrap();
        }
        let df = s
            .read()
            .option("mergeSchema", "true")
            .format(format)
            .load([root.as_str()]);
        let picked = df.select_expr(["CAST(c AS STRING)", "typeof(c)"]).unwrap();
        let mut got = Vec::new();
        for b in block_on(picked.collect()).unwrap() {
            for r in 0..b.num_rows() {
                got.push(
                    (0..2)
                        .map(|c| b.column(c).as_string_view().value(r).to_owned())
                        .collect::<Vec<_>>(),
                );
            }
        }
        got.sort();
        let t = format!("decimal({large},2)");
        assert_eq!(
            got,
            [["1.00".to_owned(), t.clone()], ["2.00".to_owned(), t]],
            "{format} {name}"
        );
    }
}

#[test]
fn merge_schema_merges_the_element_types_of_collections() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = dir.path().join("merged");
    let root = root.to_str().unwrap().to_owned();
    let one = block_on(
        s.sql("SELECT array(named_struct('a', 1)) AS x, map('k', named_struct('m', 1)) AS y"),
    )
    .unwrap();
    block_on(one.write().parquet(&format!("{root}/p1"))).unwrap();
    let two = block_on(s.sql("SELECT array(named_struct('a', 2, 'b', 's')) AS x, map('k', named_struct('m', 2, 'n', 't')) AS y")).unwrap();
    block_on(two.write().parquet(&format!("{root}/p2"))).unwrap();
    let df = s
        .read()
        .option("mergeSchema", "true")
        .option("recursiveFileLookup", "true")
        .parquet([root.as_str()]);
    let schema = block_on(df.schema()).unwrap();
    let text = format!("{schema:?}");
    // Both the array's struct and the map's value struct have the fields of both files.
    for field in ["\"b\"", "\"n\""] {
        assert!(text.contains(field), "{field} missing from {text}");
    }
}

/// A late fetch (design P2-T063) reads a data column back by row id and takes
/// the partition column from the narrow scan: a partition column isn't in the
/// files.
#[test]
fn a_late_fetch_over_partition_directories_returns_the_plain_rows() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let years: Vec<i32> = (2000..2012).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("year", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let payloads: Vec<String> = years.iter().map(|y| format!("payload-{y}")).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from_iter_values(years.iter().map(|y| 3000 - y))),
            Arc::new(Int32Array::from(years.clone())),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    let root = dir.path().join("t");
    let root = root.to_str().unwrap().to_owned();
    block_on(s.table("t").write().partition_by(["year"]).parquet(&root)).unwrap();
    let query = format!(
        "SELECT payload, CAST(year AS STRING), CAST(id AS STRING) \
         FROM (SELECT * FROM parquet.`{root}` ORDER BY id LIMIT 2)"
    );
    let on = rows(&s, &query);
    assert_eq!(
        on,
        [
            ["payload-2010", "2010", "990"],
            ["payload-2011", "2011", "989"],
        ]
    );
    let explain = block_on(s.sql(&format!("EXPLAIN {query}"))).unwrap();
    let explain = block_on(explain.collect()).unwrap();
    let text = format!("{explain:?}");
    assert!(text.contains("LateFetch"), "{text}");
    block_on(s.sql("SET krishiv.exec.lateFetch.maxRows = 0")).unwrap();
    assert_eq!(rows(&s, &query), on);
}

#[test]
fn overlapping_glob_roots_read_each_file_once() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = written(&s, dir.path(), &[2020, 2021], &[Some("eu"), Some("us")]);
    // `year=2020` and `year=2020/region=eu` overlap: the file under the second is also under the first.
    let both = rows(
        &s,
        &format!("SELECT CAST(id AS STRING) FROM parquet.`{root}/year=2020{{,/region=eu}}`"),
    );
    assert_eq!(both, [["1"]]);
    // The file keeps the nearest root's partition values: the outer root's `region` is not a column.
    let df = s
        .read()
        .parquet([format!("{root}/year=2020{{,/region=eu}}").as_str()]);
    let names: Vec<String> = block_on(df.schema())
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["id"]);
}

#[test]
fn merge_schema_matches_names_without_regard_to_case_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = dir.path().join("merged");
    let root = root.to_str().unwrap().to_owned();
    block_on(
        block_on(s.sql("SELECT 1 AS id"))
            .unwrap()
            .write()
            .parquet(&format!("{root}/p1")),
    )
    .unwrap();
    block_on(
        block_on(s.sql("SELECT 2 AS ID"))
            .unwrap()
            .write()
            .parquet(&format!("{root}/p2")),
    )
    .unwrap();
    let read = |s: &Session| {
        let df = s
            .read()
            .option("mergeSchema", "true")
            .option("recursiveFileLookup", "true")
            .parquet([root.as_str()]);
        block_on(df.schema()).unwrap().fields().len()
    };
    // `id` and `ID` are one column under the default `spark.sql.caseSensitive=false`...
    assert_eq!(read(&s), 1);
    // ...and two when names are case sensitive.
    s.conf().set("spark.sql.caseSensitive", "true").unwrap();
    assert_eq!(read(&s), 2);
}

/// Spark 4.2.0 `sql-on-files`: an empty location is `INVALID_EMPTY_LOCATION` (not the working directory), and an
/// `http(s)` one is `FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM` naming Hadoop's HTTP file system and `listStatus`.
#[test]
fn sql_on_files_refuses_an_empty_location_and_http() {
    let s = Session::new().unwrap();
    let err = |q: &str| block_on(async { s.sql(q).await?.collect().await }).unwrap_err();
    for format in ["parquet", "orc", "csv", "json"] {
        let e = err(&format!("SELECT * FROM {format}.``"));
        assert_eq!(
            e.error_class().name(),
            "INVALID_EMPTY_LOCATION",
            "{format}: {e}"
        );
        assert_eq!(e.sql_state(), Some("42K05"));
    }
    let url = "https://raw.githubusercontent.com/apache/spark/refs/heads/master/examples/src/main/resources/employees.json";
    let e = err(&format!("SELECT * FROM json.`{url}`"));
    assert_eq!(
        e.error_class().name(),
        "FAILED_READ_FILE.UNSUPPORTED_FILE_SYSTEM",
        "{e}"
    );
    assert_eq!(e.sql_state(), Some("KD001"));
    let param = |n: &str| {
        e.message_parameters()
            .iter()
            .find(|(k, _)| *k == n)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(
        param("fileSystemClass").as_deref(),
        Some("org.apache.hadoop.fs.http.HttpsFileSystem")
    );
    assert_eq!(param("method").as_deref(), Some("listStatus"));
    assert_eq!(param("path").as_deref(), Some(url));
    let e = err("SELECT * FROM csv.`http://example.com/a.csv`");
    assert_eq!(
        param_of(&e, "fileSystemClass"),
        "org.apache.hadoop.fs.http.HttpFileSystem"
    );
}

fn param_of(e: &krishiv_common::error::KrishivError, name: &str) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

/// A DataFrame read of an empty location is `INVALID_EMPTY_LOCATION` too (Spark 4.2 raises a plain
/// `IllegalArgumentException` there; the point is that it is an error, not a read of the working directory).
#[test]
fn a_dataframe_read_of_an_empty_location_is_refused() {
    let s = Session::new().unwrap();
    let e = block_on(async { s.read().parquet([""]).collect().await }).unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_EMPTY_LOCATION", "{e}");
}

/// Spark 4.2.0, 4.3.0 and 3.5.9: `mergeSchema` over interval columns of different ranges reads
/// them as the range covering both, whichever file comes first.
#[test]
fn merge_schema_widens_interval_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let written = |name: &str, format: &str, parts: [&str; 2]| {
        let root = dir.path().join(format!("{format}-{name}"));
        let root = root.to_str().unwrap().to_owned();
        for (i, part) in parts.into_iter().enumerate() {
            let df = block_on(s.sql(&format!("SELECT {part} AS c"))).unwrap();
            block_on(df.write().format(format).save(&format!("{root}/d={i}"))).unwrap();
        }
        root
    };
    let format = "parquet";
    {
        for (name, parts, want, values) in [
            (
                "ym",
                ["INTERVAL '1' YEAR", "INTERVAL '2' MONTH"],
                "INTERVAL YEAR TO MONTH",
                [2, 12],
            ),
            (
                "dt",
                ["INTERVAL '2' SECOND", "INTERVAL '1' DAY"],
                "INTERVAL DAY TO SECOND",
                [2_000_000, 86_400_000_000],
            ),
            (
                "nested",
                [
                    "named_struct('x', INTERVAL '1:02' HOUR TO MINUTE)",
                    "named_struct('x', INTERVAL '3' DAY)",
                ],
                "STRUCT<x: INTERVAL DAY TO MINUTE>",
                [3_720_000_000, 259_200_000_000],
            ),
        ] {
            let root = written(name, format, parts);
            let df = s
                .read()
                .option("mergeSchema", "true")
                .format(format)
                .load([root.as_str()]);
            let schema = block_on(df.schema()).unwrap();
            let got = krishiv_types::DataType::from_arrow_field(schema.field(0)).unwrap();
            assert_eq!(got.sql(), want, "{format} {name}");
            let mut read: Vec<i64> = block_on(df.collect())
                .unwrap()
                .iter()
                .flat_map(|b| interval_values(b.column(0)))
                .collect();
            read.sort_unstable();
            assert_eq!(read, values, "{format} {name}");
        }
    }
}

/// The months or microseconds of an interval column, or of the one field of a struct of one.
fn interval_values(column: &ArrayRef) -> Vec<i64> {
    match column.data_type() {
        DataType::Struct(_) => interval_values(column.as_struct().column(0)),
        DataType::Interval(_) => column
            .as_primitive::<IntervalYearMonthType>()
            .values()
            .iter()
            .map(|v| i64::from(*v))
            .collect(),
        _ => column
            .as_primitive::<DurationMicrosecondType>()
            .values()
            .to_vec(),
    }
}
