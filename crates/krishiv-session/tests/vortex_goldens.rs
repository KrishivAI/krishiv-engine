// SPDX-License-Identifier: Apache-2.0
//! `vortex` as a data source of the session (feature `vortex`), against vortex-spark 0.97.0 on Spark 4.2.0 and 4.3.0:
//! the steps of `tests/scripts/gen_vortex_spark_session.py`, in its order, each compared with
//! `tests/fixtures/vortex-spark-0.97.0/spark-*/session.json` by schema, rows, error class and files left; and the
//! `vortex.write.compact` option, with a file Spark wrote (`gen_vortex_spark_compact.py`, `compact.json`); and the
//! types a column can be declared as (`gen_vortex_spark_declared.py`, `declared.json`); and the
//! columns of DuckDB's files that Spark cannot read (`gen_vortex_duckdb.py`, `tests/fixtures/vortex-duckdb-2.0.1`).
#![cfg(test)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::{DataFrame, Session};
use krishiv_types::DataType;
use serde_json::{Map, Value};

/// Errors Spark raises without an error class, and the class they have here.
const UNCLASSED: &[(&str, &str)] = &[
    ("Cannot merge the schema of", "CANNOT_MERGE_SCHEMAS"),
    (
        "vortex.mergeSchema must be true or false",
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
    ),
    (
        "vortex.write.compact must be true or false",
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
    ),
    ("Unsupported Arrow", "KRISHIV_UNSUPPORTED_FEATURE"),
    (
        "Arrow Time type has no Spark",
        "KRISHIV_UNSUPPORTED_FEATURE",
    ),
];

fn fixtures(spark: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/vortex-spark-0.97.0")
        .join(format!("spark-{spark}"))
}

struct Run {
    session: Session,
    root: tempfile::TempDir,
    golden: Value,
    differs: Vec<String>,
    checked: BTreeSet<String>,
}

type Outcome = Result<Option<DataFrame>, KrishivError>;

impl Run {
    fn new(spark: &str, profile: SparkProfile, golden: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let golden = std::fs::read(fixtures(spark).join(golden)).unwrap();
        let golden: Value = serde_json::from_slice(&golden).unwrap();
        let session = Session::builder()
            .config(
                "spark.sql.warehouse.dir",
                format!("{}/wh", root.path().display()),
            )
            .profile(profile)
            .build()
            .unwrap();
        Self {
            session,
            root,
            golden: golden["steps"].clone(),
            differs: Vec::new(),
            checked: BTreeSet::new(),
        }
    }

    fn path(&self, folder: &str) -> String {
        format!("{}/{folder}", self.root.path().display())
    }

    fn query(&self, sql: &str) -> DataFrame {
        block_on(self.session.sql(sql)).unwrap()
    }

    /// Runs SQL in which `ROOT` stands for the test's folder.
    fn sql(&mut self, step: &str, sql: &str, folder: Option<&str>) {
        let sql = sql.replace("ROOT", self.path("").trim_end_matches('/'));
        let ran = block_on(self.session.sql(&sql)).map(Some);
        self.check(step, ran, folder);
    }

    fn write(&mut self, step: &str, query: &str, folder: &str, mode: Option<&str>, by: &[&str]) {
        let ran = self.save(query, folder, mode, by);
        self.check(step, ran.map(|()| None), Some(folder));
    }

    fn save(
        &self,
        query: &str,
        folder: &str,
        mode: Option<&str>,
        by: &[&str],
    ) -> Result<(), KrishivError> {
        let df = block_on(self.session.sql(query))?;
        let mut w = df.write().format("vortex");
        if let Some(mode) = mode {
            w = w.mode(mode);
        }
        if !by.is_empty() {
            w = w.partition_by(by);
        }
        block_on(w.save(&self.path(folder)))
    }

    fn read(&mut self, step: &str, folder: &str, ddl: Option<&str>, options: &[(&str, &str)]) {
        let mut r = self.session.read().format("vortex");
        for (k, v) in options {
            r = r.option(k, v);
        }
        if let Some(ddl) = ddl {
            r = r.schema_ddl(ddl).unwrap();
        }
        let df = r.load([self.path(folder)]);
        self.check(step, Ok(Some(df)), None);
    }

    /// A folder of one-row files, named so that they are listed in the order given.
    fn merged(&self, names: &[&str]) -> String {
        let folder = format!("merge_{}", names.join("_"));
        std::fs::create_dir_all(self.path(&folder)).unwrap();
        for (at, name) in names.iter().enumerate() {
            let query = match *name {
                "left" => "SELECT 1 AS id, 'l' AS l",
                "right" => "SELECT 2 AS id, 'r' AS r",
                "wide" => "SELECT 3000000000 AS id",
                "other" => "SELECT 'x' AS id",
                "upper" => "SELECT 4 AS ID",
                "dec5" => "SELECT 1.25BD AS d",
                "dec7" => "SELECT 12345.25BD AS d",
                "sa" => "SELECT named_struct('a', 1) AS s",
                "sb" => "SELECT named_struct('b', 2) AS s",
                "ai" => "SELECT array(1) AS a",
                "al" => "SELECT array(1L) AS a",
                other => panic!("{other}"),
            };
            let one = format!("one_{name}");
            self.save(query, &one, Some("overwrite"), &[]).unwrap();
            let written = self.files(&one);
            let file = written.iter().find(|f| f.ends_with(".vortex")).unwrap();
            let to = self.path(&format!("{folder}/{at}.vortex"));
            std::fs::copy(self.path(file), to).unwrap();
        }
        folder
    }

    fn read_merged(&mut self, step: &str, names: &[&str], options: &[(&str, &str)]) {
        let folder = self.merged(names);
        self.read(step, &folder, None, options);
    }

    /// The files below `folder`, relative to the test's folder.
    fn files(&self, folder: &str) -> Vec<String> {
        let mut found = Vec::new();
        let mut open = vec![folder.to_owned()];
        while let Some(at) = open.pop() {
            let Ok(entries) = std::fs::read_dir(self.path(&at)) else {
                continue;
            };
            for entry in entries {
                let entry = entry.unwrap();
                let path = format!("{at}/{}", entry.file_name().to_string_lossy());
                if entry.file_type().unwrap().is_dir() {
                    open.push(path);
                } else {
                    found.push(path);
                }
            }
        }
        found
    }

    fn check(&mut self, step: &str, ran: Outcome, folder: Option<&str>) {
        let golden = self.golden[step].clone();
        assert!(golden.is_object(), "no step {step} in the golden");
        self.checked.insert(step.to_owned());
        let mut differs = Vec::new();
        match ran.and_then(|df| df.map(|df| rows(&df)).transpose()) {
            Err(e) => {
                let ours = e.error_class().name().to_owned();
                if expected_class(&golden).as_deref() != Some(&ours) {
                    differs.push(format!("{ours}: {e}, Spark {golden}"));
                }
            }
            Ok(got) => {
                if golden.get("exception").is_some() {
                    differs.push(format!("no error, Spark {}", golden["message"]));
                } else if let Some((schema, rows)) = got {
                    // A command's result has no columns in Spark.
                    if golden["schema"] != "struct<>" && golden["schema"] != schema {
                        differs.push(format!("{schema}, Spark {}", golden["schema"]));
                    }
                    let spark = golden["rows"].as_array().unwrap().iter();
                    let spark: Vec<Value> = sorted(
                        spark
                            .map(|r| serde_json::from_str(r.as_str().unwrap()).unwrap())
                            .collect(),
                    );
                    if rows != spark {
                        differs.push(format!("{rows:?}, Spark {spark:?}"));
                    }
                }
            }
        }
        if let Some(folder) = folder {
            let ours = shape(self.files(folder).iter().map(String::as_str));
            let spark = golden["files"].as_array().unwrap();
            let spark = shape(spark.iter().map(|f| f.as_str().unwrap()));
            if ours != spark {
                differs.push(format!("files {ours:?}, Spark {spark:?}"));
            }
        }
        self.differs
            .extend(differs.into_iter().map(|d| format!("{step}: {d}")));
    }
}

/// The folder and extension of each data file, and the marker files. Hadoop's
/// checksum files are not written here, and Spark knows no `_krishiv_log`
/// (docs/concepts/known-differences.md).
fn shape<'a>(files: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut out: Vec<String> = files
        .filter(|f| !f.ends_with(".crc") && !f.contains("/_krishiv_log/"))
        .map(|f| match f.rsplit_once('/') {
            Some((folder, name)) if name.starts_with("part-") => {
                let extension = name.rsplit_once('.').map_or("", |(_, e)| e);
                format!("{folder}/part.{extension}")
            }
            _ => f.to_owned(),
        })
        .collect();
    out.sort();
    out
}

fn expected_class(golden: &Value) -> Option<String> {
    if let Some(class) = golden["condition"].as_str() {
        return Some(class.to_owned());
    }
    let message = golden["message"].as_str()?;
    if let Some((_, class)) = UNCLASSED.iter().find(|(m, _)| message.contains(m)) {
        return Some((*class).to_owned());
    }
    let class = message.split_once('[')?.1.split_once(']')?.0;
    Some(class.to_owned())
}

/// The schema as Spark's `simpleString` and the rows as JSON objects, without their NULL columns.
fn rows(df: &DataFrame) -> Result<(String, Vec<Value>), KrishivError> {
    let schema = block_on(df.schema())?;
    let columns = schema.fields().iter().map(|f| {
        let spark = DataType::from_arrow_field(f).unwrap();
        format!("{}:{}", f.name(), spark.simple_string())
    });
    let simple = format!("struct<{}>", columns.collect::<Vec<_>>().join(","));
    if schema.fields().is_empty() {
        block_on(df.collect())?;
        return Ok((simple, Vec::new()));
    }
    let json = df.select_expr(["to_json(struct(*)) AS j"])?;
    let mut out = Vec::new();
    for batch in block_on(json.collect())? {
        let j = as_text(batch.column(0));
        let j = j.as_string::<i32>();
        out.extend((0..j.len()).map(|i| serde_json::from_str(j.value(i)).unwrap()));
    }
    Ok((simple, sorted(out)))
}

fn as_text(column: &dyn Array) -> ArrayRef {
    arrow_cast::cast(column, &arrow_schema::DataType::Utf8).unwrap()
}

fn sorted(rows: Vec<Value>) -> Vec<Value> {
    let mut rows: Vec<Value> = rows
        .into_iter()
        .map(|r| match r {
            Value::Object(o) => Value::Object(
                o.into_iter()
                    .filter(|(_, v)| !v.is_null())
                    .collect::<Map<_, _>>(),
            ),
            other => other,
        })
        .collect();
    rows.sort_by_key(ToString::to_string);
    rows
}

const TWO: &str = "SELECT id, concat('n', id) AS name FROM range(0, 4, 1, 1)";
const THREE: &str = "SELECT id, concat('n', id) AS name, id % 2 AS p FROM range(0, 4, 1, 1)";

fn save_modes(r: &mut Run) {
    let first = format!("{TWO} LIMIT 1");
    let empty = format!("{TWO} WHERE id < 0");
    r.write("write", TWO, "a", None, &[]);
    r.write("write_again", TWO, "a", None, &[]);
    r.write("write_ignore", TWO, "a", Some("ignore"), &[]);
    r.write("write_append", TWO, "a", Some("append"), &[]);
    r.read("read_appended", "a", None, &[]);
    r.write("write_overwrite", &first, "a", Some("overwrite"), &[]);
    r.read("read_overwritten", "a", None, &[]);
    let upper = r.session.read().format("VORTEX").load([r.path("a")]);
    r.check("read_upper_case_name", Ok(Some(upper)), None);
    r.write("write_append_new", TWO, "new_append", Some("append"), &[]);
    r.write("write_ignore_new", TWO, "new_ignore", Some("ignore"), &[]);
    r.write("write_append_other_schema", THREE, "a", Some("append"), &[]);
    r.read("read_other_schema", "a", None, &[]);
    r.write("write_partitioned", THREE, "part", None, &["p"]);
    r.read("read_partitioned", "part", None, &[]);
    let part = r.session.read().format("vortex").load([r.path("part")]);
    r.check(
        "read_partition_filter",
        part.filter_expr("p = 1").map(Some),
        None,
    );
    r.write("write_empty", &empty, "empty", None, &[]);
    r.read("read_empty", "empty", None, &[]);
    r.read("read_missing", "missing", None, &[]);
    r.read("read_glob", "part/p=*", None, &[]);
    r.read("read_schema_subset", "new_append", Some("name STRING"), &[]);
    r.read(
        "read_schema_extra",
        "new_append",
        Some("id BIGINT, more INT"),
        &[],
    );
    r.read(
        "read_schema_other_type",
        "new_append",
        Some("id STRING"),
        &[],
    );
    r.read("read_unknown_option", "new_append", None, &[("nope", "1")]);
    let two = block_on(r.session.sql(TWO)).unwrap().write();
    let saved = block_on(
        two.format("vortex")
            .option("nope", "1")
            .save(&r.path("opt")),
    );
    r.check("write_unknown_option", saved.map(|()| None), Some("opt"));
    let new = r
        .session
        .read()
        .format("vortex")
        .load([r.path("new_append")]);
    let name = new.select_expr(["_metadata.file_name"]).map(Some);
    r.check("read_metadata_column", name, None);
}

fn merging(r: &mut Run) {
    const NOT: &[(&str, &str)] = &[("vortex.mergeSchema", "false")];
    r.read_merged("read_merged", &["left", "right"], &[]);
    r.read_merged("read_merged_reversed", &["right", "left"], &[]);
    r.read_merged("read_merged_int_bigint", &["left", "wide"], &[]);
    r.read_merged("read_merged_bigint_int", &["wide", "left"], &[]);
    r.read_merged("read_merged_int_string", &["left", "other"], &[]);
    r.read_merged("read_merged_case", &["left", "upper"], &[]);
    r.read_merged("read_merged_decimals", &["dec5", "dec7"], &[]);
    r.read_merged("read_merged_structs", &["sa", "sb"], &[]);
    r.read_merged("read_merged_arrays", &["ai", "al"], &[]);
    r.read_merged("read_not_merged", &["left", "right"], NOT);
    r.read_merged("read_not_merged_reversed", &["right", "left"], NOT);
    r.read_merged("read_not_merged_other_type", &["left", "wide"], NOT);
    let declared = r.merged(&["left", "wide"]);
    r.read(
        "read_declared_schema_merge",
        &declared,
        Some("id BIGINT"),
        &[],
    );
    let (both, upper) = (["left", "right"], [("VORTEX.MERGESCHEMA", "FALSE")]);
    r.read_merged(
        "read_merge_schema_option",
        &both,
        &[("mergeSchema", "false")],
    );
    r.read_merged("read_merge_option_case", &both, &upper);
    r.read_merged(
        "read_merge_option_bad",
        &both,
        &[("vortex.mergeSchema", "maybe")],
    );
    let folder = r.merged(&both);
    r.query(&format!(
        "CREATE TABLE m USING vortex OPTIONS ('vortex.mergeSchema' = 'false') LOCATION '{}'",
        r.path(&folder)
    ));
    r.sql("sql_merge_option", "SELECT * FROM m", None);
    r.query("SET spark.sql.caseSensitive = true");
    r.read_merged("read_merged_case_sensitive", &["left", "upper"], &[]);
    r.query("SET spark.sql.caseSensitive = false");
}

fn tables(r: &mut Run) {
    for (step, sql, folder) in [
        ("sql_path", "SELECT * FROM vortex.`ROOT/new_append`", None),
        (
            "sql_view",
            "CREATE TEMPORARY VIEW v USING vortex OPTIONS (path 'ROOT/new_append')",
            None,
        ),
        ("sql_view_read", "SELECT * FROM v", None),
        (
            "sql_create",
            "CREATE TABLE t (id BIGINT, name STRING) USING vortex",
            Some("wh/t"),
        ),
        (
            "sql_insert",
            "INSERT INTO t VALUES (1, 'x'), (2, NULL)",
            Some("wh/t"),
        ),
        ("sql_select", "SELECT * FROM t", None),
        (
            "sql_insert_overwrite",
            "INSERT OVERWRITE t VALUES (3, 'y')",
            Some("wh/t"),
        ),
        ("sql_select_overwritten", "SELECT * FROM t", None),
        (
            "sql_ctas",
            "CREATE TABLE c USING vortex AS SELECT id, id * 2 AS d FROM range(0, 3, 1, 1)",
            Some("wh/c"),
        ),
        ("sql_ctas_select", "SELECT * FROM c", None),
        (
            "sql_ctas_part",
            "CREATE TABLE cp USING vortex PARTITIONED BY (p) AS SELECT id, id % 2 AS p FROM range(0, 3, 1, 1)",
            Some("wh/cp"),
        ),
        ("sql_ctas_part_select", "SELECT * FROM cp", None),
        (
            "sql_location",
            "CREATE TABLE l USING vortex LOCATION 'ROOT/new_append'",
            None,
        ),
        ("sql_location_select", "SELECT * FROM l", None),
        (
            "sql_create_interval",
            "CREATE TABLE ti (i INTERVAL) USING vortex",
            None,
        ),
        (
            "sql_create_day_interval",
            "CREATE TABLE td (i INTERVAL DAY) USING vortex",
            None,
        ),
        (
            "sql_create_variant",
            "CREATE TABLE tv (v VARIANT) USING vortex",
            None,
        ),
        (
            "sql_create_upper_case",
            "CREATE TABLE tu (id INT) USING VORTEX",
            None,
        ),
    ] {
        r.sql(step, sql, folder);
    }
    let saved = block_on(r.query(TWO).write().format("vortex").save_as_table("s"));
    r.check("save_as_table", saved.map(|()| None), Some("wh/s"));
    r.sql("save_as_table_select", "SELECT * FROM s", None);
}

fn refused_writes(r: &mut Run) {
    r.write(
        "write_interval",
        "SELECT INTERVAL '1' DAY AS i",
        "bad_i",
        None,
        &[],
    );
    r.write(
        "write_variant",
        "SELECT parse_json('1') AS v",
        "bad_v",
        None,
        &[],
    );
    r.write("write_void", "SELECT NULL AS n", "bad_n", None, &[]);
    r.write(
        "write_duplicate_columns",
        "SELECT 1 AS a, 2 AS a",
        "bad_d",
        None,
        &[],
    );
    let none = r.query(TWO).select_expr(Vec::<String>::new());
    let saved = none.and_then(|df| {
        block_on(df.write().format("vortex").save(&r.path("bad_e")))?;
        Ok(None)
    });
    r.check("write_no_columns", saved, Some("bad_e"));
}

#[test]
fn a_session_treats_vortex_as_spark_does() {
    for (spark, profile) in [("4.2.0", SparkProfile::V4_2), ("4.3.0", SparkProfile::V4_3)] {
        let mut run = Run::new(spark, profile, "session.json");
        save_modes(&mut run);
        merging(&mut run);
        tables(&mut run);
        refused_writes(&mut run);
        let steps: BTreeSet<String> = run.golden.as_object().unwrap().keys().cloned().collect();
        assert_eq!(run.checked, steps, "steps of the golden that did not run");
        assert!(
            run.differs.is_empty(),
            "{spark}:\n{}",
            run.differs.join("\n")
        );
    }
}

/// The rows of `gen_vortex_spark_compact.py`.
const COMPACT_ROWS: &str = "SELECT id, id * 1.1D + (id * id) % 97 / 7D AS d, \
    concat('order ', id * 7919 % 100003, ' shipped to customer ', id * 104729 % 99991) AS s, \
    CAST(concat('payload-', id * 15485863 % 1000003, '-', id) AS BINARY) AS b FROM range(0, 5000, 1, 1)";

impl Run {
    /// The size of the one file a write with `options` leaves.
    fn written(&self, folder: &str, options: &[(&str, &str)]) -> Result<u64, KrishivError> {
        let mut w = self.query(COMPACT_ROWS).write().format("vortex");
        for (k, v) in options {
            w = w.option(k, v);
        }
        block_on(w.save(&self.path(folder)))?;
        Ok(self.size(folder))
    }

    fn size(&self, folder: &str) -> u64 {
        let mut files = self.files(folder);
        files.retain(|f| f.ends_with(".vortex"));
        assert_eq!(files.len(), 1, "{files:?}");
        std::fs::metadata(self.path(&files[0])).unwrap().len()
    }

    /// The row count and a checksum over every value, as text.
    fn checksum(&self, path: &str) -> (String, String) {
        let sql = format!(
            "SELECT CAST(count(*) AS STRING), \
             CAST(sum(CAST(xxhash64(id, d, s, b) AS DECIMAL(38,0))) AS STRING) FROM vortex.`{path}`"
        );
        let batches = block_on(self.query(&sql).collect()).unwrap();
        let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
        let text = |i: usize| {
            let c = arrow_cast::cast(batch.column(i), &arrow_schema::DataType::Utf8).unwrap();
            c.as_string::<i32>().value(0).to_owned()
        };
        (text(0), text(1))
    }
}

#[test]
fn the_compact_option_is_read_and_checked_as_in_spark() {
    const KEY: &str = "vortex.write.compact";
    for (spark, profile) in [("4.2.0", SparkProfile::V4_2), ("4.3.0", SparkProfile::V4_3)] {
        let run = Run::new(spark, profile, "compact.json");
        let golden = std::fs::read(fixtures(spark).join("compact.json")).unwrap();
        let golden: Value = serde_json::from_slice(&golden).unwrap();
        let checksum = golden["checksum"].as_str().unwrap().to_owned();
        let rows = (golden["rows"].to_string(), checksum);
        let theirs = fixtures(spark).join("compact.vortex");
        assert_eq!(run.checksum(theirs.to_str().unwrap()), rows, "Spark's file");

        let plain = run.written("plain", &[]).unwrap();
        let compact = run.written("true", &[(KEY, "true")]).unwrap();
        assert!(compact < plain, "compact {compact} bytes, default {plain}");
        assert_eq!(run.checksum(&run.path("true")), rows, "our compact file");
        assert_eq!(run.checksum(&run.path("plain")), rows, "our default file");

        let steps = run.golden.as_object().unwrap();
        for (at, (step, spark)) in steps.iter().enumerate() {
            let folder = format!("step{at}");
            let size = match step.as_str() {
                "key in upper case" => run.written(&folder, &[("VORTEX.WRITE.COMPACT", "true")]),
                "key compact" => run.written(&folder, &[("compact", "true")]),
                "table option" => {
                    run.query(&format!(
                        "CREATE TABLE t USING vortex OPTIONS ('{KEY}' 'true') AS {COMPACT_ROWS}"
                    ));
                    Ok(run.size("wh/t"))
                }
                "session conf" => {
                    run.query(&format!("SET {KEY} = true"));
                    let size = run.written(&folder, &[]);
                    run.query(&format!("RESET {KEY}"));
                    size
                }
                value => run.written(&folder, &[(KEY, value.strip_prefix("value ").unwrap())]),
            };
            match size {
                Ok(size) => {
                    let expected = match spark.as_str() {
                        Some("compact") => compact,
                        Some("default") => plain,
                        _ => panic!("{step}: no error, Spark {spark}"),
                    };
                    assert_eq!(size, expected, "{step}: Spark {spark}");
                }
                Err(e) => assert_eq!(
                    Some(e.error_class().name().to_owned()),
                    expected_class(spark),
                    "{step}: {e}, Spark {spark}"
                ),
            }
        }
    }
}

/// Inferring the schema of such a file fails. A declared schema without the column reads the rest, and one with it fails
/// in the scan.
#[test]
fn columns_spark_cannot_read_fail_as_in_spark() {
    let files =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/vortex-duckdb-2.0.1");
    for (spark, profile) in [("4.2.0", SparkProfile::V4_2), ("4.3.0", SparkProfile::V4_3)] {
        let golden = std::fs::read(files.join(format!("spark-{spark}.json"))).unwrap();
        let golden: Value = serde_json::from_slice(&golden).unwrap();
        let session = Session::builder().profile(profile).build().unwrap();
        let mut declared = 0;
        for (name, case) in golden["cases"].as_object().unwrap() {
            if case.get("failed").is_none() {
                continue;
            }
            let path = files.join(format!("{name}.vortex")).display().to_string();
            let read = || session.read().format("vortex");
            let e = block_on(read().load([path.as_str()]).schema()).unwrap_err();
            let class = e.error_class().name().to_owned();
            assert_eq!(Some(class), expected_class(case), "{name}: {e}");
            for (ddl, spark_read) in case["declared"].as_object().unwrap() {
                declared += 1;
                let df = read().schema_ddl(ddl).unwrap().load([path.as_str()]);
                match (rows(&df), spark_read["values"].as_array()) {
                    (Ok((_, ours)), Some(first)) => {
                        assert_eq!(ours.len(), 40, "{name}, {ddl}");
                        for id in first {
                            let id: i64 = id[0].as_str().unwrap().parse().unwrap();
                            assert!(
                                ours.contains(&serde_json::json!({"id": id})),
                                "{name}, {ddl}: no row {id}"
                            );
                        }
                    }
                    (Err(e), None) => assert_eq!(
                        Some(e.error_class().name().to_owned()),
                        expected_class(spark_read),
                        "{name}, {ddl}: {e}"
                    ),
                    (ours, _) => panic!("{name}, {ddl}: {ours:?}, Spark {spark_read}"),
                }
            }
        }
        assert_eq!(declared, 18, "Spark {spark}");
    }
}

/// Every file of one type read as every declared type: the values Spark reads, or its error.
#[test]
fn a_declared_type_reads_as_in_spark() {
    for (spark, profile) in [("4.2.0", SparkProfile::V4_2), ("4.3.0", SparkProfile::V4_3)] {
        let golden = std::fs::read(fixtures(spark).join("declared.json")).unwrap();
        let golden: Value = serde_json::from_slice(&golden).unwrap();
        let session = Session::builder()
            .config("spark.sql.session.timeZone", "UTC")
            .profile(profile)
            .build()
            .unwrap();
        let mut differs = Vec::new();
        for (name, types) in golden["cases"].as_object().unwrap() {
            let path = fixtures(spark).join(format!("{name}.vortex"));
            for (ddl, theirs) in types.as_object().unwrap() {
                let shown = match ddl.as_str() {
                    nested if nested.contains('<') => "to_json(named_struct('v', v))",
                    "BINARY" => "hex(v)",
                    _ => "CAST(v AS STRING)",
                };
                let read = session.read().format("vortex");
                let read = read.schema_ddl(&format!("id BIGINT, v {ddl}")).unwrap();
                let ours = match first_values(&read.load([path.to_str().unwrap()]), shown) {
                    Ok(values) => Value::from(values),
                    Err(e) => e.error_class().name().into(),
                };
                let theirs = theirs.get("class").unwrap_or(theirs);
                if ours != *theirs {
                    differs.push(format!("{name} as {ddl}: {ours}, Spark {theirs}"));
                }
            }
        }
        assert!(differs.is_empty(), "{spark}:\n{}", differs.join("\n"));
    }
}

/// `shown` of the four rows with the lowest `id`.
fn first_values(df: &DataFrame, shown: &str) -> Result<Vec<Option<String>>, KrishivError> {
    let df = df.select_expr(["lpad(id, 4, '0') AS id".to_owned(), format!("{shown} AS v")])?;
    let mut rows = Vec::new();
    for batch in block_on(df.collect())? {
        let text =
            |i: usize| arrow_cast::cast(batch.column(i), &arrow_schema::DataType::Utf8).unwrap();
        let (ids, values) = (text(0), text(1));
        let (ids, values) = (ids.as_string::<i32>(), values.as_string::<i32>());
        rows.extend((0..batch.num_rows()).map(|i| {
            let value = values.is_valid(i).then(|| values.value(i).to_owned());
            (ids.value(i).to_owned(), value)
        }));
    }
    rows.sort();
    rows.truncate(4);
    Ok(rows.into_iter().map(|(_, v)| v).collect())
}
