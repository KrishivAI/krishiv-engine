// SPDX-License-Identifier: Apache-2.0
//! File reads with a user schema (`spark.read.schema(..)`, KN-1) against Spark 4.2.0: every case of
//! `tests/fixtures/spark-4.2.0/read-user-schema.json` (generator `tests/scripts/gen_read_user_schema.py`, a real
//! Spark run) runs here on the same file tree and must give Spark's reported schema (names, types, nullability) and
//! rows (each column cast to STRING in UTC, sorted), or its error: the condition and message parameters, or, for a
//! failure Spark raises from a task, the condition chain. `KNOWN_GAPS` lists the cases not matched yet, each with
//! its reason; they must still differ, so a fix removes them from the list. `BY_DESIGN` lists the cases an ADR
//! decided to differ on; they must still differ too.
#![expect(clippy::unwrap_used, reason = "test code")]

use crate::file_url;
use file_url::file_url;
use std::collections::BTreeMap;
use std::path::Path;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{DataFrame, Session, functions::col};
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Value, json};

/// Cases not matched yet, with the reason; each must still differ from Spark.
const KNOWN_GAPS: &[(&str, &str)] = &[
    (
        "partition directory under a plain directory",
        "the error class matches Spark's CONFLICTING_DIRECTORY_STRUCTURES, but discoveredBasePaths names only the \
         root; Spark lists the plain directory's own base path (x) and the root",
    ),
    (
        "partition directory under a plain directory, ignoreInvalidPartitionPaths option",
        "with the option Spark skips the base-path check and reads both leaves and their partition values; the \
         engine skips the plain directory's files",
    ),
];

/// Cases that differ from Spark by decision, with the ADR.
const BY_DESIGN: &[(&str, &str)] = &[
    (
        "sql view partition value added after create",
        "ADR 0023 (update 2026-10-19): a file-backed temporary view lists its path again for every query; Spark's \
         `CreateTempViewUsing` keeps the listing of CREATE until REFRESH TABLE",
    ),
    (
        "sql view partition column added after create",
        "ADR 0023, as above: with the new listing discovery fails (CONFLICTING_PARTITION_COLUMN_NAMES)",
    ),
    (
        "sql view inferred, partition value added after create",
        "ADR 0023, as above",
    ),
    (
        "sql view file added to a partition after create",
        "ADR 0023, as above",
    ),
    (
        "sql view partition directory deleted after create",
        "ADR 0023, as above: the engine reads the files left; Spark fails with FAILED_READ_FILE.FILE_NOT_EXIST",
    ),
    (
        "dataframe view partition value added after create",
        "ADR 0023, as above: a DataFrame view over a read keeps listing too (Spark keeps the frame's file index)",
    ),
];

/// Cases Spark reads but the engine refuses with `KRISHIV_UNSUPPORTED_FEATURE` (checked: never another result).
const REFUSED: &[(&str, &str)] = &[
    (
        "typed parquet k=1.5 as DECIMAL(5,2)",
        "Parquet's vectorized reader shows the unscaled digits (0.15) but filters on the value (1.5): only a \
         decimal written at the column's scale reads alike both ways",
    ),
    ("typed parquet k=1,1.5,-12 as DECIMAL(5,2)", "as above"),
    ("typed parquet k=1,1.5,-12 as DECIMAL(10,0)", "as above"),
    (
        "typed parquet k=1.5 as DECIMAL(5,2), where k = 1.5",
        "as above: Spark keeps the row, shown as 0.15",
    ),
    (
        "typed parquet k=1.5 as DECIMAL(5,2), where k = 0.15",
        "as above: Spark drops the row",
    ),
    (
        "typed parquet k=2024 as DATE",
        "Spark reads a bare year as January 1st; date shapes other than yyyy-MM-dd are not pinned",
    ),
    (
        "typed parquet k=2024 as TIMESTAMP",
        "as above, and a readable timestamp needs the session zone at the scan",
    ),
];

fn fixture() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.2.0/read-user-schema.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn write_text(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// Writes the rows of `sql` as Parquet under `dir`.
fn parquet(s: &Session, sql: &str, dir: &Path) {
    let df = block_on(s.sql(sql)).unwrap();
    block_on(df.write().parquet(dir.to_str().unwrap())).unwrap();
}

/// The generator's tree, under `root`.
fn layout(s: &Session, root: &Path) {
    parquet(
        s,
        "SELECT 1 AS a, 'x' AS b, 10L AS c UNION ALL SELECT 2, 'y', 20L",
        &root.join("pq"),
    );
    parquet(s, "SELECT 1 AS a, 'x' AS B", &root.join("pqcase"));
    parquet(s, "SELECT 1 AS a, 'x' AS b", &root.join("pqnum"));
    for k in ["1", "2", "abc"] {
        parquet(
            s,
            &format!("SELECT 'v{k}' AS v"),
            &root.join(format!("pp/p/k={k}")),
        );
        parquet(
            s,
            &format!("SELECT 'v{k}' AS v, 'in{k}' AS k"),
            &root.join(format!("ppk/p/k={k}")),
        );
        write_text(
            &root.join(format!("pc/p/k={k}/f.csv")),
            &format!("v{k},{k}0\n"),
        );
    }
    for k in ["1", "2"] {
        parquet(
            s,
            &format!("SELECT 'v{k}' AS v"),
            &root.join(format!("pp1/p/k={k}")),
        );
        write_text(
            &root.join(format!("pc1/p/k={k}/f.csv")),
            &format!("v{k},{k}0\n"),
        );
    }
    let files = [
        (
            "js/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":2}\n{\"b\":\"z\",\"a\":3,\"extra\":9}\n",
        ),
        (
            "jbad/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":\"x\",\"b\":\"y\"}\n{\"a\":1.5,\"b\":\"z\"}\n{\"a\":4,\"b\":{\"q\":1}}\n",
        ),
        (
            "jbad1/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":\"x\",\"b\":\"y\"}\n",
        ),
        (
            "jbad2/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":1.5,\"b\":\"y\"}\n",
        ),
        (
            "jbad3/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":4,\"b\":{\"q\":1}}\n",
        ),
        (
            "jnest/a.json",
            "{\"a\":1,\"s\":{\"p\":1}}\n{\"a\":2}\n{\"a\":3,\"s\":{\"p\":2,\"q\":\"t\"}}\n",
        ),
        (
            "jcase/a.json",
            "{\"a\":1,\"b\":\"x\"}\n{\"a\":2,\"b\":\"y\"}\n",
        ),
        (
            "jmalformed/a.json",
            "{\"a\":1,\"b\":\"x\"}\nnot json\n{\"a\":3,\"b\":\"z\"}\n",
        ),
        ("csv/a.csv", "1,x\n2,y\n"),
        ("txt/a.txt", "line1\nline2\n"),
    ];
    for (path, text) in files {
        write_text(&root.join(path), text);
    }
    review_layout(s, root);
}

/// The trees of the review cases (section 7 of the generator).
fn review_layout(s: &Session, root: &Path) {
    for k in ["1", "2"] {
        let at = |tree: &str| root.join(format!("{tree}/p/k={k}"));
        parquet(
            s,
            &format!("SELECT 'in{k}' AS k, 'v{k}' AS v"),
            &at("kfirst"),
        );
        parquet(
            s,
            &format!("SELECT 'a{k}' AS a, 'in{k}' AS k, 'v{k}' AS v"),
            &at("kmid"),
        );
        parquet(
            s,
            &format!("SELECT 'in{k}' AS K, 'v{k}' AS v"),
            &at("kupper"),
        );
        write_text(
            &at("jkfirst").join("a.json"),
            &format!("{{\"k\":\"in{k}\",\"v\":\"v{k}\"}}\n"),
        );
        write_text(&at("tp").join("a.txt"), &format!("x{k}\n"));
    }
    for (tree, k) in [
        ("pyear", "2024"),
        ("pabc", "abc"),
        ("pdec2", "1.50"),
        ("pdec2", "-3.25"),
        ("pone", "1"),
    ] {
        parquet(s, "SELECT 'v' AS v", &root.join(format!("{tree}/p/k={k}")));
    }
    // Discovered base paths (CONFLICTING_DIRECTORY_STRUCTURES and its message).
    for (sql, dir) in [
        ("SELECT 'v1' AS v", "cdb/p/x/k=1"),
        ("SELECT 'v2' AS v", "cdb/p/k=2"),
        ("SELECT 'v1' AS v", "cda/p/k=1/j=1"),
        ("SELECT 'v2' AS v", "cda/p/k=2"),
        ("SELECT 'v0' AS v", "cdc/p"),
        ("SELECT 'v1' AS v", "cdc/p/k=1"),
        ("SELECT 1 AS a", "cdm/p"),
        ("SELECT 'v1' AS b", "cdm/p/k=1"),
        ("SELECT 'v1' AS v", "cde/a/k=1"),
        ("SELECT 'v2' AS v", "cde/b/k=2"),
        ("SELECT 'v1' AS v", "cdg/p/k=1/j=1"),
        ("SELECT 'v2' AS v", "cdg/p/k=2/j=1"),
        ("SELECT 'v1' AS v", "cdf/p/k=1"),
        ("SELECT 'v2' AS v", "cdf/p/j=2"),
    ] {
        parquet(s, sql, &root.join(dir));
    }
    // Non-ASCII directory names made by the file system, as Spark's writer leaves them on disk.
    std::fs::create_dir_all(root.join("cdu/p")).unwrap();
    for (sql, plain, dir) in [
        ("SELECT 'v1' AS v", "cdu/w1", "cdu/p/\u{c9}=1"),
        ("SELECT 'v2' AS v", "cdu/w2", "cdu/p/\u{e9}=2"),
    ] {
        parquet(s, sql, &root.join(plain));
        std::fs::rename(root.join(plain), root.join(dir)).unwrap();
    }
    for tree in ["pva", "pvb", "pvc", "pvd", "pve", "pvf", "pvg", "pvh"] {
        for k in ["1", "2"] {
            parquet(
                s,
                &format!("SELECT 'v{k}' AS v"),
                &root.join(format!("{tree}/p/k={k}")),
            );
        }
    }
    for (tree, k) in [
        ("pfrac", "1.5"),
        ("pspace", " 1"),
        ("pplus", "+1"),
        ("pzeros", "007"),
    ] {
        parquet(s, "SELECT 'v' AS v", &root.join(format!("{tree}/p/k={k}")));
    }
    let typed: [(&str, &[&str]); 5] = [
        ("pbool", &["true", "FALSE"]),
        ("pdate", &["2024-01-02"]),
        ("pdef", &["__HIVE_DEFAULT_PARTITION__", "1"]),
        ("pdec", &["1", "1.5", "-12"]),
        ("pdbl", &["1.5", "-2", "1e3"]),
    ];
    for (name, values) in typed {
        for k in values {
            parquet(
                s,
                &format!("SELECT 'v{k}' AS v"),
                &root.join(format!("{name}/p/k={k}")),
            );
            write_text(
                &root.join(format!("{name}c/p/k={k}/f.csv")),
                &format!("v{k}\n"),
            );
        }
    }
}

/// The review cases (section 7 of the generator), in its order.
fn review_cases(add: &mut impl FnMut(String, Read)) {
    for (tree, label) in [
        ("kfirst", "k first"),
        ("kmid", "k in the middle"),
        ("kupper", "K upper-case"),
    ] {
        add(
            format!("overlap parquet {label}, no schema"),
            no_schema("parquet", &format!("{tree}/p")),
        );
    }
    add(
        "overlap parquet K upper-case, no schema, caseSensitive=true".into(),
        no_schema("parquet", "kupper/p"),
    );
    add(
        "overlap json k first, no schema".into(),
        no_schema("json", "jkfirst/p"),
    );
    add(
        "overlap parquet k first, schema k,v".into(),
        read("parquet", "kfirst/p", "k STRING, v STRING"),
    );
    add(
        "user K upper-case, caseSensitive=true".into(),
        read("parquet", "pp1/p", "K BIGINT, v STRING"),
    );
    let typed = [
        ("pfrac", "k=1.5", "INT"),
        ("pspace", "k= 1", "INT"),
        ("pplus", "k=+1", "INT"),
        ("pzeros", "k=007", "INT"),
        ("pfrac", "k=1.5", "DOUBLE"),
        ("pfrac", "k=1.5", "DECIMAL(5,2)"),
        ("pbool", "k=true,FALSE", "BOOLEAN"),
        ("pone", "k=1", "BOOLEAN"),
        ("pdate", "k=2024-01-02", "DATE"),
        ("pone", "k=1", "DATE"),
        ("pdef", "k=default,1", "INT"),
        ("pdec", "k=1,1.5,-12", "DECIMAL(5,2)"),
        ("pdec", "k=1,1.5,-12", "DECIMAL(10,0)"),
        ("pdbl", "k=1.5,-2,1e3", "DOUBLE"),
        ("pdbl", "k=1.5,-2,1e3", "FLOAT"),
        ("pp1", "k=1,2", "BINARY"),
        ("pp1", "k=1,2", "TINYINT"),
        ("pone", "k=1", "TIMESTAMP"),
    ];
    for (tree, values, ty) in typed {
        add(
            format!("typed parquet {values} as {ty}"),
            read(
                "parquet",
                &format!("{tree}/p"),
                &format!("v STRING, k {ty}"),
            ),
        );
    }
    for (tree, values, ty) in [
        ("pdecc", "k=1,1.5,-12", "DECIMAL(5,2)"),
        ("pboolc", "k=true,FALSE", "BOOLEAN"),
        ("pdblc", "k=1.5,-2,1e3", "DOUBLE"),
    ] {
        add(
            format!("typed csv {values} as {ty}"),
            read("csv", &format!("{tree}/p"), &format!("v STRING, k {ty}")),
        );
    }
    add(
        "typed parquet k=abc as INT, validatePartitionColumns=false".into(),
        read("parquet", "pp/p", "v STRING, k INT"),
    );
    add(
        "typed parquet k=1.5 as INT, validatePartitionColumns=false".into(),
        read("parquet", "pfrac/p", "v STRING, k INT"),
    );
    for (tree, values, ty) in [
        ("pyear", "k=2024", "DATE"),
        ("pyear", "k=2024", "TIMESTAMP"),
        ("pabc", "k=abc", "DATE"),
        ("pabc", "k=abc", "TIMESTAMP"),
        ("pdec2", "k=1.50,-3.25", "DECIMAL(5,2)"),
    ] {
        add(
            format!("typed parquet {values} as {ty}"),
            read(
                "parquet",
                &format!("{tree}/p"),
                &format!("v STRING, k {ty}"),
            ),
        );
    }
    for (name, tree, condition) in [
        (
            "typed parquet k=1.5 as DECIMAL(5,2), where k = 1.5",
            "pfrac/p",
            "k = 1.5",
        ),
        (
            "typed parquet k=1.5 as DECIMAL(5,2), where k = 0.15",
            "pfrac/p",
            "k = 0.15",
        ),
        (
            "typed parquet k=1.50,-3.25 as DECIMAL(5,2), where k = 1.5",
            "pdec2/p",
            "k = 1.5",
        ),
    ] {
        add(
            name.into(),
            Read::Where(
                Box::new(read("parquet", tree, "v STRING, k DECIMAL(5,2)")),
                condition,
            ),
        );
    }
    add(
        "text partitioned, schema line".into(),
        read("text", "tp/p", "line STRING"),
    );
    add(
        "text partitioned, schema line,k".into(),
        read("text", "tp/p", "line STRING, k INT"),
    );
    add(
        "duplicate column".into(),
        read("parquet", "pp1/p", "v STRING, v STRING"),
    );
    add(
        "duplicate column, other case".into(),
        read("parquet", "pp1/p", "v STRING, V STRING"),
    );
    add(
        "duplicate column, other case, caseSensitive=true".into(),
        read("parquet", "pp1/p", "v STRING, V STRING"),
    );
    add(
        "parquet name case differs, both upper, caseSensitive=true".into(),
        read("parquet", "pqcase", "A INT, B STRING"),
    );
    // KN-1 merge review nit 2: a user schema still checks that the path exists.
    for fmt in ["parquet", "json", "csv", "text"] {
        add(
            format!("missing path {fmt}"),
            read(fmt, "missing", "a STRING"),
        );
    }
    add(
        "missing path sql view parquet".into(),
        Read::View {
            name: "v9",
            columns: "a STRING",
            format: "parquet",
            path: "missing",
        },
    );
    // KN-1 merge review nit 3: a partition directory added after CREATE.
    for (case, name, path, added) in [
        (
            "sql view partition value added after create",
            "v10",
            "pva/p",
            "pva/p/k=3",
        ),
        (
            "sql view partition column added after create",
            "v11",
            "pvb/p",
            "pvb/p/k=3/j=1",
        ),
    ] {
        add(
            case.to_owned(),
            Read::ViewThen {
                name,
                path,
                columns: "(v STRING, k INT) ",
                change: Change::Add(added),
                refresh: false,
            },
        );
    }
    // What else the listing of CREATE keeps, and REFRESH TABLE.
    let view = |name, path, columns, change, refresh| Read::ViewThen {
        name,
        path,
        columns,
        change,
        refresh,
    };
    let typed = "(v STRING, k INT) ";
    add(
        "sql view inferred, partition value added after create".into(),
        view("v12", "pvc/p", "", Change::Add("pvc/p/k=3"), false),
    );
    add(
        "sql view file added to a partition after create".into(),
        view("v13", "pvd/p", typed, Change::AddFile("pvd/p/k=1"), false),
    );
    add(
        "sql view refreshed after a partition value added".into(),
        view("v14", "pve/p", typed, Change::Add("pve/p/k=3"), true),
    );
    add(
        "sql view partition directory deleted after create".into(),
        view("v15", "pvf/p", typed, Change::Delete("pvf/p/k=2"), false),
    );
    add(
        "sql view refreshed after a partition column added".into(),
        view("v16", "pvg/p", typed, Change::Add("pvg/p/k=3/j=1"), true),
    );
    add(
        "dataframe view partition value added after create".into(),
        Read::FrameViewThenAdd {
            name: "v17",
            path: "pvh/p",
            added: "pvh/p/k=3",
        },
    );
    add(
        "partition directory under a plain directory".into(),
        Read::Files {
            format: "parquet",
            path: "cdb/p".into(),
            schema: None,
            built: false,
            options: Vec::new(),
        },
    );
    add(
        "partition directories of two depths".into(),
        Read::Files {
            format: "parquet",
            path: "cda/p".into(),
            schema: None,
            built: false,
            options: Vec::new(),
        },
    );
    let parquet_with = |paths: &[&str], options: &[(&'static str, &'static str)]| Read::Paths {
        format: "parquet",
        paths: paths.iter().map(|p| (*p).to_owned()).collect(),
        options: options.to_vec(),
    };
    let parquet_at = |paths: &[&str]| parquet_with(paths, &[]);
    add(
        "files at the root beside a partition directory".into(),
        parquet_at(&["cdc/p"]),
    );
    add(
        "two partitioned roots".into(),
        parquet_at(&["cde/a", "cde/b"]),
    );
    add(
        "a glob over partition directories".into(),
        parquet_at(&["cdg/p/k={1,2}"]),
    );
    add(
        "a glob matching one partition directory".into(),
        parquet_at(&["cdg/p/k={1,3}"]),
    );
    add(
        "partition column names differ".into(),
        parquet_at(&["cdf/p"]),
    );
    // `ignoreInvalidPartitionPaths` (option, else the conf) skips the base-path check only.
    let ignore = [("ignoreInvalidPartitionPaths", "true")];
    for (name, paths) in [
        ("two partitioned roots", &["cde/a", "cde/b"][..]),
        ("a glob over partition directories", &["cdg/p/k={1,2}"][..]),
        (
            "partition directory under a plain directory",
            &["cdb/p"][..],
        ),
        (
            "files at the root beside a partition directory",
            &["cdc/p"][..],
        ),
        ("partition column names differ", &["cdf/p"][..]),
    ] {
        add(
            format!("{name}, ignoreInvalidPartitionPaths option"),
            parquet_with(paths, &ignore),
        );
    }
    // The conf comes from the fixture's `conf`.
    add(
        "two partitioned roots, ignoreInvalidPartitionPaths conf".into(),
        parquet_at(&["cde/a", "cde/b"]),
    );
    add(
        "two partitioned roots, option false over conf true".into(),
        parquet_with(
            &["cde/a", "cde/b"],
            &[("ignoreInvalidPartitionPaths", "false")],
        ),
    );
    add(
        "files at the root beside a partition directory, mergeSchema".into(),
        parquet_with(&["cdm/p"], &[("mergeSchema", "true")]),
    );
    add(
        "partition column names differing in non-ASCII case".into(),
        parquet_at(&["cdu/p"]),
    );
}

/// What a case changes under a view's path after `CREATE TEMPORARY VIEW`.
#[derive(Clone, Copy)]
enum Change {
    /// A Parquet directory with `v = 'v3'` written here.
    Add(&'static str),
    /// A Parquet file with `v = 'v3'` moved into this directory.
    AddFile(&'static str),
    /// This directory deleted.
    Delete(&'static str),
}

/// How a case reads.
enum Read {
    /// `spark.read.schema(..).options(..).format(..).load(path)`; the schema as a DDL string, or as a struct type
    /// built in code when `built` is set; `None` reads without a schema.
    Files {
        format: &'static str,
        path: String,
        schema: Option<String>,
        built: bool,
        options: Vec<(&'static str, &'static str)>,
    },
    /// `spark.read.options(..).format(..).load(paths)`, no schema.
    Paths {
        format: &'static str,
        paths: Vec<String>,
        options: Vec<(&'static str, &'static str)>,
    },
    /// The read, then a filter.
    Where(Box<Read>, &'static str),
    /// `CREATE TEMPORARY VIEW v <columns>USING parquet OPTIONS (path ..)`, then `change`, then (with `refresh`)
    /// `REFRESH TABLE v`, then `SELECT * FROM v`.
    ViewThen {
        name: &'static str,
        path: &'static str,
        columns: &'static str,
        change: Change,
        refresh: bool,
    },
    /// `spark.read.parquet(path).createOrReplaceTempView(v)`, then a Parquet directory with `v = 'v3'` written to
    /// `added`, then `SELECT * FROM v`.
    FrameViewThenAdd {
        name: &'static str,
        path: &'static str,
        added: &'static str,
    },
    /// `CREATE TEMPORARY VIEW v (cols) USING format OPTIONS (path ..)` then `SELECT * FROM v`.
    View {
        name: &'static str,
        columns: &'static str,
        format: &'static str,
        path: &'static str,
    },
}

fn read(format: &'static str, path: &str, schema: &str) -> Read {
    Read::Files {
        format,
        path: path.to_owned(),
        schema: Some(schema.to_owned()),
        built: false,
        options: Vec::new(),
    }
}

fn with(r: Read, opts: &[(&'static str, &'static str)]) -> Read {
    match r {
        Read::Files {
            format,
            path,
            schema,
            built,
            ..
        } => Read::Files {
            format,
            path,
            schema,
            built,
            options: opts.to_vec(),
        },
        other => other,
    }
}

fn no_schema(format: &'static str, path: &str) -> Read {
    Read::Files {
        format,
        path: path.to_owned(),
        schema: None,
        built: false,
        options: Vec::new(),
    }
}

/// A JSON case: name, directory, schema and options.
type JsonCase = (
    &'static str,
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// The generator's cases, by name, in its order.
#[expect(clippy::too_many_lines, reason = "one table mirroring the generator")]
fn cases() -> Vec<(String, Read)> {
    let mut out: Vec<(String, Read)> = Vec::new();
    let mut add = |name: String, r: Read| out.push((name, r));
    let nn = "a INT NOT NULL, b STRING NOT NULL";
    for (fmt, path) in [("parquet", "pq"), ("json", "js"), ("csv", "csv")] {
        add(
            format!("nullability {fmt} StructType NOT NULL"),
            Read::Files {
                format: fmt,
                path: path.to_owned(),
                schema: Some(nn.to_owned()),
                built: true,
                options: Vec::new(),
            },
        );
        add(
            format!("nullability {fmt} DDL NOT NULL"),
            read(fmt, path, nn),
        );
    }
    add(
        "nullability json NOT NULL with a null in data".into(),
        with(read("json", "js", nn), &[("mode", "FAILFAST")]),
    );
    add(
        "nullability parquet NOT NULL, FAILFAST irrelevant".into(),
        read("parquet", "pq", "a INT NOT NULL"),
    );
    let ab = "a INT, b STRING";
    let abc = "a INT, b STRING, _corrupt_record STRING";
    let json_cases: [JsonCase; 17] = [
        ("json missing and extra fields", "js", ab, &[]),
        ("json wrong types PERMISSIVE", "jbad", ab, &[]),
        (
            "json wrong types PERMISSIVE with _corrupt_record",
            "jbad",
            abc,
            &[],
        ),
        (
            "json wrong types DROPMALFORMED",
            "jbad",
            ab,
            &[("mode", "DROPMALFORMED")],
        ),
        (
            "json wrong types FAILFAST",
            "jbad",
            ab,
            &[("mode", "FAILFAST")],
        ),
        ("json string for int PERMISSIVE", "jbad1", ab, &[]),
        (
            "json string for int with _corrupt_record",
            "jbad1",
            abc,
            &[],
        ),
        (
            "json string for int FAILFAST",
            "jbad1",
            ab,
            &[("mode", "FAILFAST")],
        ),
        ("json double for int PERMISSIVE", "jbad2", ab, &[]),
        (
            "json double for int with _corrupt_record",
            "jbad2",
            abc,
            &[],
        ),
        (
            "json double for int FAILFAST",
            "jbad2",
            ab,
            &[("mode", "FAILFAST")],
        ),
        ("json object for string PERMISSIVE", "jbad3", ab, &[]),
        (
            "json object for string FAILFAST",
            "jbad3",
            ab,
            &[("mode", "FAILFAST")],
        ),
        ("json malformed line PERMISSIVE", "jmalformed", ab, &[]),
        (
            "json malformed line with _corrupt_record",
            "jmalformed",
            abc,
            &[],
        ),
        (
            "json malformed line FAILFAST",
            "jmalformed",
            ab,
            &[("mode", "FAILFAST")],
        ),
        (
            "json nested struct field absent from data",
            "jnest",
            "a INT, s STRUCT<p: INT, q: STRING, r: INT>",
            &[],
        ),
    ];
    for (name, path, schema, opts) in json_cases {
        add(name.to_owned(), with(read("json", path, schema), opts));
    }
    add(
        "json schema column absent from all data".into(),
        read("json", "js", "a INT, zz STRING"),
    );
    add(
        "json name case differs, default caseSensitive".into(),
        read("json", "jcase", "A INT, B STRING"),
    );
    add(
        "json name case differs, caseSensitive=true".into(),
        read("json", "jcase", "A INT, B STRING"),
    );
    for (name, schema) in [
        ("parquet subset", "c BIGINT"),
        ("parquet reordered", "c BIGINT, a INT"),
        ("parquet absent column", "a INT, zz STRING"),
        (
            "parquet absent column NOT NULL",
            "a INT, zz STRING NOT NULL",
        ),
        ("parquet int read as string", "a STRING"),
        ("parquet int read as bigint", "a BIGINT"),
        ("parquet bigint read as int", "c INT"),
        ("parquet int read as decimal", "a DECIMAL(10,2)"),
        ("parquet string read as int", "b INT"),
        ("parquet int read as double", "a DOUBLE"),
    ] {
        add(name.into(), read("parquet", "pq", schema));
    }
    add(
        "parquet name case differs, default".into(),
        read("parquet", "pqcase", "A INT, b STRING"),
    );
    add(
        "parquet name case differs, caseSensitive=true".into(),
        read("parquet", "pqcase", "A INT, b STRING"),
    );
    for (fmt, tree, base) in [
        ("parquet", "pp", "v STRING"),
        ("csv", "pc", "v STRING, w STRING"),
    ] {
        let p = format!("{tree}/p");
        let w = if fmt == "csv" { ", w STRING" } else { "" };
        add(
            format!("partition {fmt} schema without k"),
            read(fmt, &p, base),
        );
        add(format!("partition {fmt} no schema"), no_schema(fmt, &p));
        add(
            format!("partition {fmt} k last"),
            read(fmt, &p, &format!("{base}, k STRING")),
        );
        add(
            format!("partition {fmt} k first"),
            read(fmt, &p, &format!("k STRING, {base}")),
        );
        add(
            format!("partition {fmt} k in the middle"),
            read(fmt, &p, &format!("v STRING, k STRING{w}")),
        );
        add(
            format!("partition {fmt} k int"),
            read(fmt, &p, &format!("{base}, k INT")),
        );
        add(
            format!("partition {fmt} k int FAILFAST"),
            with(
                read(fmt, &p, &format!("{base}, k INT")),
                &[("mode", "FAILFAST")],
            ),
        );
        add(
            format!("partition {fmt} k bigint NOT NULL"),
            read(fmt, &p, &format!("{base}, k BIGINT NOT NULL")),
        );
        add(format!("partition {fmt} only k"), read(fmt, &p, "k STRING"));
        add(format!("partition {fmt} basePath"), {
            let r = read(fmt, &format!("{tree}/p/k=1"), base);
            base_path(r, &p)
        });
        add(format!("partition {fmt} basePath, k in schema"), {
            let r = read(fmt, &format!("{tree}/p/k=1"), &format!("{base}, k STRING"));
            base_path(r, &p)
        });
        add(
            format!("partition {fmt} sub-directory without basePath"),
            read(fmt, &format!("{tree}/p/k=1"), base),
        );
    }
    for (fmt, tree, base) in [
        ("parquet", "pp1", "v STRING"),
        ("csv", "pc1", "v STRING, w STRING"),
    ] {
        let p = format!("{tree}/p");
        add(
            format!("partition {fmt} values 1,2 no schema"),
            no_schema(fmt, &p),
        );
        add(
            format!("partition {fmt} values 1,2 schema without k"),
            read(fmt, &p, base),
        );
        for (label, schema) in [
            ("k int last", format!("{base}, k INT")),
            ("k int first", format!("k INT, {base}")),
            ("k bigint NOT NULL", format!("{base}, k BIGINT NOT NULL")),
            ("k string NOT NULL", format!("{base}, k STRING NOT NULL")),
            ("k double", format!("{base}, k DOUBLE")),
        ] {
            add(
                format!("partition {fmt} values 1,2 {label}"),
                read(fmt, &p, &schema),
            );
        }
    }
    for (label, schema) in [
        ("schema without k", "v STRING"),
        ("k STRING", "v STRING, k STRING"),
        ("k INT", "v STRING, k INT"),
    ] {
        add(
            format!("partition parquet k also in data files, {label}"),
            read("parquet", "ppk/p", schema),
        );
    }
    add(
        "partition parquet k also in data files, no schema".into(),
        no_schema("parquet", "ppk/p"),
    );
    add(
        "text one column renamed".into(),
        read("text", "txt", "line STRING"),
    );
    add("text default schema".into(), no_schema("text", "txt"));
    add(
        "text two columns".into(),
        read("text", "txt", "a STRING, b STRING"),
    );
    add("text int column".into(), read("text", "txt", "line INT"));
    add(
        "text one column NOT NULL".into(),
        read("text", "txt", "line STRING NOT NULL"),
    );
    let views: [(&str, &str, &str, &str, &str); 6] = [
        ("sql view json", "v1", ab, "json", "jbad"),
        ("sql view json NOT NULL", "v1b", nn, "json", "js"),
        (
            "sql view parquet",
            "v2",
            "c BIGINT, zz STRING",
            "parquet",
            "pq",
        ),
        (
            "sql view parquet partitioned without k",
            "v3",
            "v STRING",
            "parquet",
            "pp/p",
        ),
        (
            "sql view parquet partitioned with k",
            "v4",
            "k STRING, v STRING",
            "parquet",
            "pp/p",
        ),
        (
            "sql view csv partitioned with k int",
            "v5",
            "v STRING, w STRING, k INT",
            "csv",
            "pc/p",
        ),
    ];
    for (case, name, columns, format, path) in views {
        add(
            case.to_owned(),
            Read::View {
                name,
                columns,
                format,
                path,
            },
        );
    }
    review_cases(&mut add);
    out
}

/// `r` with `basePath` set to `base` (made absolute when the case runs).
fn base_path(r: Read, base: &str) -> Read {
    match r {
        Read::Files {
            format,
            path,
            schema,
            built,
            mut options,
        } => {
            options.push(("basePath", leak(base)));
            Read::Files {
                format,
                path,
                schema,
                built,
                options,
            }
        }
        other => other,
    }
}

fn leak(s: &str) -> &'static str {
    Box::leak(s.to_owned().into_boxed_str())
}

/// A struct type built in code with the same columns as `ddl` (simple `name TYPE [NOT NULL]` lists only).
fn built_schema(ddl: &str) -> StructType {
    StructType::new(ddl.split(", ").map(|c| {
        let mut parts = c.split(' ');
        let name = parts.next().unwrap();
        let ty = if parts.next().unwrap() == "INT" {
            DataType::Integer
        } else {
            DataType::String
        };
        StructField::new(name, ty, !c.ends_with("NOT NULL"))
    }))
}

/// Makes `change` under `root`.
fn apply(s: &Session, root: &Path, change: Change) {
    match change {
        Change::Add(added) => parquet(s, "SELECT 'v3' AS v", &root.join(added)),
        Change::AddFile(dir) => {
            let staged = root.join(format!("{dir}_new"));
            parquet(s, "SELECT 'v3' AS v", &staged);
            let part = std::fs::read_dir(&staged)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.extension().is_some_and(|e| e == "parquet"))
                .unwrap();
            std::fs::rename(part, root.join(dir).join("added.parquet")).unwrap();
            std::fs::remove_dir_all(staged).unwrap();
        }
        Change::Delete(dir) => std::fs::remove_dir_all(root.join(dir)).unwrap(),
    }
}

/// The frame a case reads.
fn frame(s: &Session, root: &Path, r: &Read) -> Result<DataFrame, KrishivError> {
    let abs = |p: &str| root.join(p).to_str().unwrap().to_owned();
    match r {
        Read::Files {
            format,
            path,
            schema,
            built,
            options,
        } => {
            let mut reader = s.read();
            match schema {
                Some(ddl) if *built => reader = reader.schema(built_schema(ddl)),
                Some(ddl) => reader = reader.schema_ddl(ddl)?,
                None => {}
            }
            for (k, v) in options {
                let v = if *k == "basePath" {
                    abs(v)
                } else {
                    (*v).to_owned()
                };
                reader = reader.option(k, &v);
            }
            Ok(reader.format(format).load([abs(path)]))
        }
        Read::Paths {
            format,
            paths,
            options,
        } => {
            let mut reader = s.read();
            for (k, v) in options {
                reader = reader.option(k, v);
            }
            Ok(reader.format(format).load(paths.iter().map(|p| abs(p))))
        }
        Read::Where(r, condition) => frame(s, root, r)?.filter_expr(condition),
        Read::View {
            name,
            columns,
            format,
            path,
        } => {
            block_on(s.sql(&format!("DROP VIEW IF EXISTS {name}")))?;
            block_on(s.sql(&format!(
                "CREATE TEMPORARY VIEW {name} ({columns}) USING {format} OPTIONS (path '{}')",
                abs(path)
            )))?;
            block_on(s.sql(&format!("SELECT * FROM {name}")))
        }
        Read::ViewThen {
            name,
            path,
            columns,
            change,
            refresh,
        } => {
            block_on(s.sql(&format!("DROP VIEW IF EXISTS {name}")))?;
            block_on(s.sql(&format!(
                "CREATE TEMPORARY VIEW {name} {columns}USING parquet OPTIONS (path '{}')",
                abs(path)
            )))?;
            apply(s, root, *change);
            if *refresh {
                block_on(s.sql(&format!("REFRESH TABLE {name}")))?;
            }
            block_on(s.sql(&format!("SELECT * FROM {name}")))
        }
        Read::FrameViewThenAdd { name, path, added } => {
            block_on(
                s.read()
                    .parquet([abs(path)])
                    .create_or_replace_temp_view(name),
            )?;
            parquet(s, "SELECT 'v3' AS v", &root.join(added));
            block_on(s.sql(&format!("SELECT * FROM {name}")))
        }
    }
}

/// The outcome of a case in the fixture's shape.
fn outcome(s: &Session, root: &Path, r: &Read) -> Value {
    let result = (|| -> Result<Value, KrishivError> {
        let df = frame(s, root, r)?;
        let arrow = block_on(df.schema())?;
        let mut schema = Vec::new();
        for f in arrow.fields() {
            let t = DataType::from_arrow_field(f)?;
            schema.push(
                json!({"name": f.name(), "type": t.simple_string(), "nullable": f.is_nullable()}),
            );
        }
        let names: Vec<String> = (0..arrow.fields().len()).map(|i| format!("c{i}")).collect();
        let cast = df
            .to_df(&names)
            .select(names.iter().map(|n| col(n).cast(DataType::String)));
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        for b in block_on(cast.collect())? {
            for i in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| {
                            (!c.is_null(i)).then(|| match c.data_type() {
                                arrow_schema::DataType::Utf8View => {
                                    c.as_string_view().value(i).to_owned()
                                }
                                arrow_schema::DataType::LargeUtf8 => {
                                    c.as_string::<i64>().value(i).to_owned()
                                }
                                _ => c.as_string::<i32>().value(i).to_owned(),
                            })
                        })
                        .collect(),
                );
            }
        }
        rows.sort_by_key(|r| {
            r.iter()
                .map(|v| v.as_ref().map_or((0, String::new()), |v| (1, v.clone())))
                .collect::<Vec<_>>()
        });
        let rows: Vec<Value> = rows
            .into_iter()
            .map(|r| {
                Value::from(
                    r.into_iter()
                        .map(|v| v.map_or(Value::Null, |v| Value::from(rooted(&v, root))))
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        Ok(json!({"schema": schema, "rows": rows}))
    })();
    match result {
        Ok(v) => v,
        Err(e) => {
            let params: BTreeMap<&str, String> = e
                .message_parameters()
                .iter()
                // Spark prints discovered base paths lower-cased; its temporary root is lower case.
                .map(|(k, v)| (*k, rooted(v, root)))
                .collect();
            let chain: Vec<String> = std::iter::once(&e)
                .chain(e.causes())
                .map(|c| c.error_class().name().to_owned())
                .collect();
            json!({"error_class": e.error_class().name(), "message_parameters": params, "error_chain": chain, "message": e.to_string()})
        }
    }
}

/// Message parameters as sets of lines without list numbers: Spark lists partition directories in hash
/// order, so two runs of the generator print the same lines in other orders (and number the column lists
/// as they come). So this compares neither the numbering nor which list a leaf path belongs to; the exact
/// form (numbers, shorter lists' leaves first) is pinned by `krishiv-io`'s `discover.rs` unit test only.
fn unordered(params: Option<&Value>) -> Option<BTreeMap<String, Vec<String>>> {
    let params = params?.as_object()?;
    Some(
        params
            .iter()
            .map(|(k, v)| {
                let mut lines: Vec<String> = v
                    .as_str()
                    .unwrap_or_default()
                    .split('\n')
                    .map(|l| {
                        let l = l.trim();
                        match l.split_once(": ") {
                            Some((head, rest))
                                if head.starts_with("Partition column name list #") =>
                            {
                                rest.to_owned()
                            }
                            _ => l.to_owned(),
                        }
                    })
                    .filter(|l| !l.is_empty())
                    .collect();
                lines.sort();
                (k.clone(), lines)
            })
            .collect(),
    )
}

/// Whether `got` matches the fixture case `want`: schema and rows, or the error at the level the fixture recorded.
fn matches(want: &Value, got: &Value) -> bool {
    if let Some(class) = want.get("error_class") {
        if got.get("error_class") != Some(class) {
            return false;
        }
        if let Some(chain) = want.get("error_chain") {
            return got.get("error_chain") == Some(chain);
        }
        if matches!(
            class.as_str(),
            Some("CONFLICTING_DIRECTORY_STRUCTURES" | "CONFLICTING_PARTITION_COLUMN_NAMES")
        ) {
            return unordered(got.get("message_parameters"))
                == unordered(want.get("message_parameters"));
        }
        return got.get("message_parameters") == want.get("message_parameters");
    }
    got.get("schema") == want.get("schema") && got.get("rows") == want.get("rows")
}

#[test]
fn reads_with_a_user_schema_match_spark() {
    let fixture = fixture();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.session.timeZone", "UTC").unwrap();
    // The tree is laid out as another engine would: a commit log would hide nothing here, but keeps directories
    // the generator does not have.
    s.conf()
        .set("krishiv.sql.files.commitProtocol", "NONE")
        .unwrap();
    layout(&s, root);
    let cases = cases();
    let want = fixture["cases"].as_array().unwrap();
    assert_eq!(
        cases.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        want.iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        "the cases follow the generator"
    );
    let mut failures = Vec::new();
    let mut gaps_matched = Vec::new();
    for ((name, r), want) in cases.iter().zip(want) {
        let conf = want.get("conf").and_then(Value::as_object);
        for (k, v) in conf.into_iter().flatten() {
            s.conf().set(k, v.as_str().unwrap()).unwrap();
        }
        let got = outcome(&s, root, r);
        for (k, _) in conf.into_iter().flatten() {
            s.conf().unset(k).unwrap();
        }
        let ok = matches(want, &got);
        if REFUSED.iter().any(|(n, _)| n == name) {
            // An explicit refusal, never a silent other result.
            if got.get("error_class") != Some(&json!("KRISHIV_UNSUPPORTED_FEATURE")) {
                failures.push(format!("{name} must be refused\n  got  {got}"));
            }
            continue;
        }
        let gap = KNOWN_GAPS.iter().chain(BY_DESIGN).any(|(n, _)| n == name);
        match (ok, gap) {
            (false, false) => failures.push(format!("{name}\n  want {want}\n  got  {got}")),
            (true, true) => gaps_matched.push(name.clone()),
            _ => {}
        }
    }
    assert!(
        gaps_matched.is_empty(),
        "now matching Spark, remove from KNOWN_GAPS (or BY_DESIGN): {gaps_matched:?}"
    );
    assert!(
        failures.is_empty(),
        "{} of {} cases differ from Spark:\n{}",
        failures.len(),
        want.len(),
        failures.join("\n")
    );
}

/// `text` with the temporary root as `<root>`: as written, and in the `file:` URL form the engine
/// prints (`/C:/x` on Windows), each also lower-cased (Spark prints discovered base paths lower-cased).
fn rooted(text: &str, root: &std::path::Path) -> String {
    let url = file_url(root);
    let written = root.to_str().unwrap();
    let mut out = text.to_owned();
    for form in [url.strip_prefix("file:").unwrap_or(&url), written] {
        out = out
            .replace(form, "<root>")
            .replace(&form.to_lowercase(), "<root>");
    }
    out
}
