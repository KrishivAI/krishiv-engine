// SPDX-License-Identifier: Apache-2.0
//! `VARIANT` columns in Parquet (P2-T001c): the files Spark 4.2.0 writes
//! (unshredded with either child order, unannotated with only the footer's
//! Spark schema saying `variant`, and shredded objects, nested objects and
//! arrays) read to the values Spark reads from them, and what Krishiv writes
//! reads back the same. Fixtures and Spark's answers:
//! `tests/fixtures/parquet/variant/`, written by
//! `tests/scripts/variant_parquet_fixture.scala`.
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

const FILES: &[&str] = &[
    "unshredded",
    "unshredded-value-first",
    "unannotated",
    "shredded",
    "shredded-nested",
    "shredded-types",
];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/parquet/variant")
}

/// One row as Spark printed it: id, `to_json`, `$.a` as bigint, `$.b` as
/// string, `CAST(v AS STRING)`.
type Row = (
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
);

fn expected(name: &str) -> Vec<Row> {
    let text = std::fs::read_to_string(fixtures().join(format!("{name}.json"))).unwrap();
    let rows: Vec<Value> = serde_json::from_str(&text).unwrap();
    let s = |v: &Value| v.as_str().map(str::to_owned);
    rows.iter()
        .map(|r| {
            (
                r["id"].as_i64().unwrap(),
                s(&r["json"]),
                r["a"].as_i64(),
                s(&r["b"]),
                s(&r["s"]),
            )
        })
        .collect()
}

fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    let mut out = vec![];
    for b in batches {
        let text = |c: usize, i: usize| {
            let a = b.column(c);
            (!a.is_null(i)).then(|| a.as_string_view().value(i).to_owned())
        };
        for i in 0..b.num_rows() {
            let a = b.column(2).as_primitive::<Int64Type>();
            out.push((
                b.column(0).as_primitive::<Int64Type>().value(i),
                text(1, i),
                (!a.is_null(i)).then(|| a.value(i)),
                text(3, i),
                text(4, i),
            ));
        }
    }
    out
}

const QUERY: &str = "SELECT id, to_json(v), try_variant_get(v, '$.a', 'bigint'), \
    try_variant_get(v, '$.b', 'string'), CAST(v AS STRING) FROM t ORDER BY id";

fn session() -> Session {
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    s
}

fn read(s: &Session, path: &Path) -> Vec<Row> {
    let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
    block_on(df.create_or_replace_temp_view("t")).unwrap();
    let out = block_on(async { s.sql(QUERY).await?.collect().await }).unwrap();
    rows(&out)
}

#[test]
fn spark_written_files_read_as_spark_reads_them() {
    let s = session();
    for name in FILES {
        let got = read(&s, &fixtures().join(format!("{name}.parquet")));
        let want = expected(name);
        assert_eq!(got.len(), want.len(), "{name}");
        for (g, w) in got.iter().zip(&want) {
            assert_eq!(g, w, "{name}");
        }
    }
}

#[test]
fn written_variants_read_back_unchanged() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    for name in ["unshredded", "shredded-nested"] {
        let df = s.read().parquet([fixtures()
            .join(format!("{name}.parquet"))
            .to_str()
            .unwrap()
            .to_owned()]);
        let out = dir.path().join(name);
        block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
        assert_eq!(read(&s, &out), expected(name), "{name}");
    }
}

/// Spark 4.2.0 reads the file Krishiv writes from `shredded-nested.parquet`
/// (`krishiv-written.parquet`) to the values it reads from the original:
/// `krishiv-written.json` is Spark's answers for it
/// (`tests/scripts/variant_parquet_read.scala`). With
/// `KRISHIV_WRITE_FIXTURES=1` the file is written again first (then rerun
/// the Spark script).
#[test]
fn spark_reads_what_krishiv_writes() {
    let dir = fixtures();
    if std::env::var_os("KRISHIV_WRITE_FIXTURES").is_some() {
        let s = session();
        let df = s.read().parquet([dir
            .join("shredded-nested.parquet")
            .to_str()
            .unwrap()
            .to_owned()]);
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("out");
        block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
        let part = std::fs::read_dir(&out)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "parquet"))
            .unwrap();
        std::fs::copy(part, dir.join("krishiv-written.parquet")).unwrap();
    }
    assert_eq!(expected("krishiv-written"), expected("shredded-nested"));
    // And Krishiv reads its own file the same way.
    assert_eq!(
        read(&session(), &dir.join("krishiv-written.parquet")),
        expected("shredded-nested")
    );
}

/// `schema_of_variant` of every row equals Spark's.
#[test]
fn schemas_of_variants_are_spark_s() {
    let s = session();
    for name in FILES {
        let path = fixtures().join(format!("{name}.parquet"));
        let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
        block_on(df.create_or_replace_temp_view("t")).unwrap();
        let out = block_on(async {
            s.sql("SELECT schema_of_variant(v) FROM t ORDER BY id")
                .await?
                .collect()
                .await
        })
        .unwrap();
        let got: Vec<Option<String>> = out
            .iter()
            .flat_map(|b| {
                let a = b.column(0).as_string_view();
                (0..b.num_rows())
                    .map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned()))
                    .collect::<Vec<_>>()
            })
            .collect();
        let text = std::fs::read_to_string(fixtures().join(format!("{name}.json"))).unwrap();
        let rows: Vec<Value> = serde_json::from_str(&text).unwrap();
        let want: Vec<Option<String>> = rows
            .iter()
            .map(|r| r["schema"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(got, want, "{name}");
    }
}

/// `to_variant_object` of a struct, map and array (Spark 4.2.0's examples).
#[test]
fn to_variant_object_builds_objects() {
    let s = session();
    let out = block_on(async {
        s.sql(
            "SELECT to_json(to_variant_object(named_struct('a', 1, 'b', 2))), \
             to_json(to_variant_object(array(1, 2, 3))), \
             to_json(to_variant_object(array(named_struct('a', 1)))), \
             to_json(to_variant_object(array(map('a', 2))))",
        )
        .await?
        .collect()
        .await
    })
    .unwrap();
    let got: Vec<&str> = (0..4)
        .map(|c| out[0].column(c).as_string_view().value(0))
        .collect();
    assert_eq!(
        got,
        [
            r#"{"a":1,"b":2}"#,
            "[1,2,3]",
            r#"[{"a":1}]"#,
            r#"[{"a":2}]"#
        ]
    );
    let e = block_on(async { s.sql("SELECT to_variant_object(1)").await?.collect().await })
        .unwrap_err();
    assert!(e.to_string().contains("CAST_WITHOUT_SUGGESTION"), "{e}");
}

/// Variants nested in a struct, an array and a map value (found through the
/// footer's Spark schema) read as Spark reads them.
#[test]
fn nested_variant_columns_read_as_spark_reads_them() {
    let s = session();
    let path = fixtures().join("nested-columns.parquet");
    let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
    block_on(df.create_or_replace_temp_view("t")).unwrap();
    let out = block_on(async {
        s.sql("SELECT to_json(s.x), to_json(a[0]), to_json(m['k']) FROM t ORDER BY id")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let mut got = vec![];
    for b in &out {
        for i in 0..b.num_rows() {
            let text = |c: usize| {
                let a = b.column(c);
                (!a.is_null(i)).then(|| a.as_string_view().value(i).to_owned())
            };
            got.push((text(0), text(1), text(2)));
        }
    }
    let text = std::fs::read_to_string(fixtures().join("nested-columns.json")).unwrap();
    let rows: Vec<Value> = serde_json::from_str(&text).unwrap();
    let s = |v: &Value| v.as_str().map(str::to_owned);
    let want: Vec<_> = rows
        .iter()
        .map(|r| (s(&r["sx"]), s(&r["a0"]), s(&r["mk"])))
        .collect();
    assert_eq!(got, want);
}

/// `variant_explode(NULL)` gives no rows and the `_outer` form one NULL row
/// (Spark 4.2.0, oracle).
#[test]
fn variant_explode_of_null() {
    let s = session();
    let rows = |sql: &str| {
        let out = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
        out.iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    assert_eq!(rows("SELECT * FROM variant_explode(NULL)"), 0);
    assert_eq!(rows("SELECT * FROM variant_explode_outer(NULL)"), 1);
    let out = block_on(async {
        s.sql("SELECT pos, key, value FROM variant_explode_outer(NULL)")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let b = out.iter().find(|b| b.num_rows() > 0).unwrap();
    assert!((0..3).all(|c| b.column(c).is_null(0)));
}

/// PY-043: Spark's own `users.parquet` (a legacy two-level list,
/// `tests/fixtures/parquet/legacy/README.md`) reads with Spark 4.2.0's
/// schema and rows; its schema walk for variants used to panic.
#[test]
fn spark_users_two_level_list_reads_as_spark_reads_it() {
    let s = session();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/parquet/legacy/users.parquet");
    let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
    block_on(df.create_or_replace_temp_view("users")).unwrap();
    let schema = block_on(async { s.sql("SELECT * FROM users").await?.schema().await }).unwrap();
    let got: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| {
            let t = krishiv_types::DataType::from_arrow_field(f).unwrap();
            format!("{}:{}:{}", f.name(), t.simple_string(), f.is_nullable())
        })
        .collect();
    assert_eq!(
        got,
        [
            "name:string:true",
            "favorite_color:string:true",
            "favorite_numbers:array<int>:true",
        ]
    );
    let contains_null = match schema.field(2).data_type() {
        arrow_schema::DataType::List(e) => e.is_nullable(),
        t => panic!("{t}"),
    };
    assert!(contains_null, "Spark reads containsNull = true");
    let out = block_on(async {
        s.sql(
            "SELECT concat_ws('|', name, coalesce(favorite_color, 'NULL'), \
             cast(favorite_numbers AS STRING)) FROM users",
        )
        .await?
        .collect()
        .await
    })
    .unwrap();
    let got: Vec<String> = out
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_string_view();
            (0..b.num_rows())
                .map(|i| a.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(got, ["Alyssa|NULL|[3, 9, 15, 20]", "Ben|red|[]"]);
}

/// Every field of a file reads nullable at every depth, a map key's struct
/// fields too, as Spark 4.2.0 reads `legacy/required_nested.parquet`
/// (pyarrow, all fields required), and the rows still decode.
#[test]
fn required_nested_fields_read_nullable() {
    let s = session();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/parquet/legacy/required_nested.parquet");
    let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
    block_on(df.create_or_replace_temp_view("req")).unwrap();
    let schema = block_on(async { s.sql("SELECT * FROM req").await?.schema().await }).unwrap();
    let types: Vec<krishiv_types::DataType> = schema
        .fields()
        .iter()
        .map(|f| {
            assert!(f.is_nullable(), "{}", f.name());
            krishiv_types::DataType::from_arrow_field(f).unwrap()
        })
        .collect();
    for t in &types {
        assert_eq!(t, &t.as_nullable(), "{t:?}");
    }
    let out = block_on(async {
        s.sql(
            "SELECT concat_ws('|', cast(id AS STRING), cast(m AS STRING), cast(l AS STRING)) \
             FROM req ORDER BY id",
        )
        .await?
        .collect()
        .await
    })
    .unwrap();
    let got: Vec<String> = out
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_string_view();
            (0..b.num_rows())
                .map(|i| a.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(got, ["1|{{1} -> 10}|[{5}]", "2|{}|[]"]);
}

/// Rows of a query whose one column is a string, in order.
fn texts(s: &Session, sql: &str) -> Vec<Option<String>> {
    let out = block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    out.iter()
        .flat_map(|b| {
            let a = b.column(0).as_string_view();
            (0..b.num_rows())
                .map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned()))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// With `spark.sql.variant.pushVariantIntoScan` on (the default), the scan
/// reads the extracted fields in place of the variant (VS1a): every query
/// shape the rule rewrites (extractions in a projection, in a filter only,
/// casts, the whole variant beside its fields, `IS NULL`) returns what it
/// returns with the rule off, over every Spark-written layout.
#[test]
fn pushed_variant_extractions_return_the_same_rows() {
    const QUERIES: &[&str] = &[
        "SELECT to_json(named_struct('id', id, 'a', try_variant_get(v, '$.a', 'bigint'), \
         'b', try_variant_get(v, '$.b', 'string'))) FROM t \
         WHERE try_variant_get(v, '$.a', 'bigint') > 1 ORDER BY id",
        "SELECT CAST(id AS STRING) FROM t \
         WHERE try_variant_get(v, '$.b', 'string') IS NOT NULL ORDER BY id",
        "SELECT to_json(named_struct('id', id, 'v', to_json(v), \
         'a', try_variant_get(v, '$.a', 'int'))) FROM t \
         WHERE v IS NULL OR try_variant_get(v, '$.a', 'int') = 1 ORDER BY id",
        "SELECT CAST(count(*) AS STRING) FROM t \
         WHERE try_variant_get(v, '$.a', 'bigint') IS NULL",
        "SELECT to_json(named_struct('id', id, 's', try_cast(v AS STRING), \
         'c', try_variant_get(v, '$.a', 'string'))) FROM t ORDER BY id",
        // Only null tests: no field, the placeholder struct's nullness.
        "SELECT to_json(named_struct('id', id, 'n', v IS NULL)) FROM t \
         WHERE v IS NOT NULL OR id > 2 ORDER BY id",
    ];
    let s = session();
    for name in FILES {
        let path = fixtures().join(format!("{name}.parquet"));
        let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
        block_on(df.create_or_replace_temp_view("t")).unwrap();
        for q in QUERIES {
            let explain = format!("EXPLAIN {q}");
            block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = false")).unwrap();
            let off = texts(&s, q);
            let plan: String = texts(&s, &explain).into_iter().flatten().collect();
            assert!(!plan.contains("VariantRequests"), "{plan}");
            block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
            let on = texts(&s, q);
            let plan: String = texts(&s, &explain).into_iter().flatten().collect();
            assert!(plan.contains("VariantRequests: [v: "), "{plan}");
            assert_eq!(on, off, "{name}: {q}");
        }
    }
}

/// A top-N over a scan with pushed variant extractions plans no late fetch
/// (the fetch reads its deferred columns raw, which cannot apply the
/// extractions) and returns the rows the late-fetch plan returns with the
/// rule off.
#[test]
fn a_top_n_over_pushed_variant_extractions_plans_no_late_fetch() {
    // One string column that holds all three output columns, so the rows are
    // compared whole.
    let q = "SELECT concat_ws('|', to_json(v), payload, CAST(id AS STRING)) \
             FROM (SELECT id, payload, v FROM t \
             WHERE try_variant_get(v, '$.a', 'int') > 0 ORDER BY id DESC LIMIT 2)";
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t").to_str().unwrap().to_owned();
    // Twelve files, so a late fetch is cheaper than reading every column.
    let df = block_on(s.sql(
        "SELECT id, 2000 + id AS year, repeat('x', 400) AS payload, \
         parse_json(concat('{\"a\":', id, '}')) AS v FROM range(12)",
    ))
    .unwrap();
    block_on(df.write().partition_by(["year"]).parquet(&root)).unwrap();
    let df = s.read().parquet([root]);
    block_on(df.create_or_replace_temp_view("t")).unwrap();
    let plan = |s: &Session| {
        texts(s, &format!("EXPLAIN {q}"))
            .into_iter()
            .flatten()
            .collect::<String>()
    };

    block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = false")).unwrap();
    let off = texts(&s, q);
    let off_plan = plan(&s);
    assert!(off_plan.contains("LateFetch"), "{off_plan}");

    block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
    let on = texts(&s, q);
    let on_plan = plan(&s);
    assert!(on_plan.contains("VariantRequests: ["), "{on_plan}");
    assert!(!on_plan.contains("LateFetch"), "{on_plan}");
    assert_eq!(on, off);
    let payload = "x".repeat(400);
    assert_eq!(
        on,
        [
            Some(format!("{{\"a\":11}}|{payload}|11")),
            Some(format!("{{\"a\":10}}|{payload}|10")),
        ]
    );
}

/// The paths (dotted, from the root) of the groups annotated `VARIANT` in
/// the Parquet file at `path`, and the footer's Spark schema.
fn variant_annotations(path: &Path) -> (Vec<String>, Option<String>) {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::schema::types::Type;
    fn walk(t: &Type, prefix: &str, out: &mut Vec<String>) {
        for c in t.get_fields() {
            let name = format!("{prefix}{}", c.name());
            if c.is_group() {
                if matches!(
                    c.get_basic_info().logical_type_ref(),
                    Some(parquet::basic::LogicalType::Variant(_))
                ) {
                    out.push(name.clone());
                }
                walk(c, &format!("{name}."), out);
            }
        }
    }
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let meta = reader.metadata().file_metadata();
    let mut out = Vec::new();
    walk(meta.schema(), "", &mut out);
    let spark = meta.key_value_metadata().and_then(|kv| {
        kv.iter()
            .find(|k| k.key == "org.apache.spark.sql.parquet.row.metadata")
            .and_then(|k| k.value.clone())
    });
    (out, spark)
}

/// The part file of a directory Krishiv wrote.
fn part_file(dir: &Path) -> PathBuf {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap()
}

/// The rows `spark-4.0.0-written.parquet` and `spark-4.2.0-written.parquet`
/// were written from (Spark 4.0.0 and 4.2.0, shredding off; probe of
/// 2026-12-01, lane p4-1).
const ANNOTATION_ROWS: &str = "SELECT id AS k, parse_json(concat('{\"a\":', id, '}')) AS v, \
    named_struct('x', parse_json('1')) AS s FROM range(0, 3)";

/// Writes [`ANNOTATION_ROWS`] with `s` (and `options`) and returns the
/// annotated paths and footer Spark schema of the part file.
fn written_annotations(s: &Session, options: &[(&str, &str)]) -> (Vec<String>, Option<String>) {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let df = block_on(s.sql(ANNOTATION_ROWS)).unwrap();
    let mut w = df.write();
    for (k, v) in options {
        w = w.option(k, v);
    }
    block_on(w.parquet(out.to_str().unwrap())).unwrap();
    variant_annotations(&part_file(&out))
}

/// V-A: Spark 4.0 writes no `VARIANT` annotation (and its readers fail on
/// one: `NullPointerException` in parquet-java's footer read), Spark 4.1 and
/// later annotate every variant group, nested ones too
/// (`spark.sql.parquet.variant.annotateLogicalType.enabled`, default true).
/// Krishiv's files carry the annotations of the profile's release, and the
/// footer's Spark schema says `variant` either way.
#[test]
fn variant_annotations_follow_the_profile_as_spark_writes_them() {
    use krishiv_plan::analyzer::SparkProfile;
    let (spark40, _) = variant_annotations(&fixtures().join("spark-4.0.0-written.parquet"));
    let (spark42, _) = variant_annotations(&fixtures().join("spark-4.2.0-written.parquet"));
    assert!(spark40.is_empty(), "{spark40:?}");
    assert_eq!(spark42, ["v", "s.x"]);
    for (profile, want) in [
        (SparkProfile::V4_0, &spark40),
        (SparkProfile::V4_1, &spark42),
        (SparkProfile::V4_2, &spark42),
    ] {
        let s = Session::builder().profile(profile).build().unwrap();
        let (got, footer) = written_annotations(&s, &[]);
        assert_eq!(&got, want, "{profile:?}");
        let footer = footer.unwrap();
        assert!(footer.contains("\"type\":\"variant\""), "{footer}");
    }
}

/// The session conf (by its Spark name) and the write option of the same
/// name override the profile's default, as in Spark 4.2.0 (a
/// `DataFrameWriter` option of the conf's name reaches the writer).
#[test]
fn variant_annotation_conf_and_write_option() {
    use krishiv_plan::analyzer::SparkProfile;
    const KEY: &str = "spark.sql.parquet.variant.annotateLogicalType.enabled";
    let s = Session::builder()
        .profile(SparkProfile::V4_0)
        .build()
        .unwrap();
    block_on(s.sql(&format!("SET {KEY} = true"))).unwrap();
    assert_eq!(written_annotations(&s, &[]).0, ["v", "s.x"]);
    assert!(written_annotations(&s, &[(KEY, "false")]).0.is_empty());
    let s = session();
    assert_eq!(written_annotations(&s, &[]).0, ["v", "s.x"]);
    assert!(written_annotations(&s, &[(KEY, "false")]).0.is_empty());
    block_on(s.sql(&format!("SET {KEY} = false"))).unwrap();
    assert!(written_annotations(&s, &[]).0.is_empty());
    assert_eq!(written_annotations(&s, &[(KEY, "true")]).0, ["v", "s.x"]);
    // `krishiv.io.parquet.variant.annotateLogicalType` is the same setting.
    block_on(s.sql("SET krishiv.io.parquet.variant.annotateLogicalType = true")).unwrap();
    assert_eq!(written_annotations(&s, &[]).0, ["v", "s.x"]);
}

/// Spark 4.0.0 reads the file Krishiv writes from `shredded-nested.parquet`
/// under the 4.0 profile (`krishiv-written-4.0.parquet`, no annotation) to the
/// values Spark 4.2.0 reads from the original: `krishiv-written-4.0.json` is
/// Spark 4.0.0's answers (`tests/scripts/variant_parquet_read.scala` with
/// `NAME=krishiv-written-4.0` on `apache/spark:4.0.0`). With
/// `KRISHIV_WRITE_FIXTURES=1` the file is written again first.
#[test]
fn spark_4_0_reads_what_krishiv_writes_under_the_4_0_profile() {
    use krishiv_plan::analyzer::SparkProfile;
    let dir = fixtures();
    let file = dir.join("krishiv-written-4.0.parquet");
    if std::env::var_os("KRISHIV_WRITE_FIXTURES").is_some() {
        let s = Session::builder()
            .profile(SparkProfile::V4_0)
            .build()
            .unwrap();
        block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
        let df = s.read().parquet([dir
            .join("shredded-nested.parquet")
            .to_str()
            .unwrap()
            .to_owned()]);
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("out");
        block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
        std::fs::copy(part_file(&out), &file).unwrap();
    }
    assert!(variant_annotations(&file).0.is_empty());
    assert_eq!(expected("krishiv-written-4.0"), expected("shredded-nested"));
    assert_eq!(read(&session(), &file), expected("shredded-nested"));
}

/// What a read schema of `ddl` gives over the fixture `file` with
/// `spark.sql.parquet.ignoreVariantAnnotation` at `ignore`: the row
/// count, or the error's class, its cause's class and the cause's text.
fn read_as(file: &str, ddl: &str, ignore: bool) -> String {
    read_as_keyed(
        "spark.sql.parquet.ignoreVariantAnnotation",
        file,
        ddl,
        ignore,
    )
}

/// [`read_as`] with the setting made under `key` (the Spark name or Krishiv's).
fn read_as_keyed(key: &str, file: &str, ddl: &str, ignore: bool) -> String {
    let s = session();
    block_on(s.sql(&format!("SET {key} = {ignore}"))).unwrap();
    let df = s.read().schema_ddl(ddl).unwrap().parquet([fixtures()
        .join(file)
        .to_str()
        .unwrap()
        .to_owned()]);
    match block_on(df.collect()) {
        Ok(b) => format!(
            "{} rows",
            b.iter().map(RecordBatch::num_rows).sum::<usize>()
        ),
        Err(e) => match e.cause() {
            Some(c) => format!(
                "{} <- {}: {}",
                e.error_class().name(),
                c.error_class().name(),
                c.message_parameters()
                    .iter()
                    .map(|(_, v)| v.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => e.error_class().name().to_owned(),
        },
    }
}

/// V-A read side, as Spark 4.1.0 and 4.2.0 read it
/// (`annotation-reads-<version>.txt`, written by
/// `tests/scripts/variant_parquet_annotation.scala`): a group annotated `VARIANT` reads only as a `variant`; a
/// struct or string read schema there fails with `FAILED_READ_FILE.NO_HINT`
/// caused by `_LEGACY_ERROR_TEMP_3071`, unless the session sets
/// `spark.sql.parquet.ignoreVariantAnnotation`. A file without the
/// annotation (Spark 4.0's) reads the struct either way.
#[test]
fn a_non_variant_read_of_an_annotated_group_fails_as_in_spark() {
    const ANNOTATED: &str = "spark-4.2.0-written.parquet";
    const PLAIN: &str = "spark-4.0.0-written.parquet";
    const FAILED: &str = "FAILED_READ_FILE.NO_HINT <- _LEGACY_ERROR_TEMP_3071: Invalid Spark read \
                          type: expected required group ";
    let err = read_as(ANNOTATED, "k BIGINT, v STRUCT<value: BINARY>", false);
    assert_eq!(
        err,
        format!(
            "{FAILED}v (VARIANT(1)) {{\n  required binary value;\n}} to be variant type but \
             found STRUCT<value: BINARY>"
        )
    );
    let err = read_as(ANNOTATED, "k BIGINT, v STRING", false);
    assert_eq!(
        err,
        format!(
            "{FAILED}v (VARIANT(1)) {{\n  required binary value;\n  required binary metadata;\n}} \
             to be variant type but found STRING"
        )
    );
    // Only the requested `value` is printed: the clipped group, not the file's.
    let err = read_as(
        ANNOTATED,
        "k BIGINT, s STRUCT<x: STRUCT<value: BINARY>>",
        false,
    );
    assert_eq!(
        err,
        format!(
            "{FAILED}x (VARIANT(1)) {{\n  required binary value;\n}} to be variant type but \
             found STRUCT<value: BINARY>"
        )
    );
    // The session key lets the struct through; a variant read and a file
    // without the annotation read either way.
    for ddl in [
        "k BIGINT, v STRUCT<value: BINARY>",
        "k BIGINT, v STRUCT<value: BINARY, metadata: BINARY>",
        "k BIGINT, s STRUCT<x: STRUCT<value: BINARY>>",
    ] {
        assert_eq!(read_as(ANNOTATED, ddl, true), "3 rows", "{ddl}");
        assert_eq!(read_as(PLAIN, ddl, false), "3 rows", "{ddl}");
    }
    assert_eq!(read_as(ANNOTATED, "k BIGINT, v VARIANT", false), "3 rows");
    // `krishiv.io.parquet.ignoreVariantAnnotation` is the same setting.
    assert_eq!(
        read_as_keyed(
            "krishiv.io.parquet.ignoreVariantAnnotation",
            ANNOTATED,
            "k BIGINT, v STRUCT<value: BINARY>",
            true
        ),
        "3 rows"
    );
    // Spark fails a string read of an unchecked group with an internal
    // ClassCastException or NullPointerException; Krishiv refuses it too
    // (known-differences.md).
    for (file, ignore) in [(PLAIN, false), (PLAIN, true), (ANNOTATED, true)] {
        let err = read_as(file, "k BIGINT, v STRING", ignore);
        assert_eq!(
            err, "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
            "{file} {ignore}"
        );
    }
    // A column the read schema leaves out is not checked.
    assert_eq!(read_as(ANNOTATED, "k BIGINT", false), "3 rows");
    // Spark reads the key from the session only: a read option of its name
    // changes nothing (the golden's `read option` line).
    let df = session()
        .read()
        .option("spark.sql.parquet.ignoreVariantAnnotation", "true")
        .schema_ddl("k BIGINT, v STRUCT<value: BINARY>")
        .unwrap()
        .parquet([fixtures().join(ANNOTATED).to_str().unwrap().to_owned()]);
    let err = block_on(df.collect()).unwrap_err();
    assert_eq!(err.error_class().name(), "FAILED_READ_FILE.NO_HINT");
}

/// Every struct, string and variant read schema of Spark 4.1.0's and 4.2.0's
/// `annotation-reads-<version>.txt`, the key off and on, over the three Spark
/// files: where Spark reads the rows, Krishiv reads them; where Spark fails
/// with `_LEGACY_ERROR_TEMP_3071`, Krishiv gives the same complete message,
/// the missing fields printed as Spark converts the read type (`d` a
/// `DECIMAL(9,2)` on `int32`, the canonical carriers included). Internal
/// Spark failures are `array_and_map_reads_of_a_variant_group_fail_as_in_spark`'s
/// and `a_non_variant_read_of_an_annotated_group_fails_as_in_spark`'s.
#[test]
fn struct_reads_of_a_variant_group_match_the_spark_lines() {
    const SPARK_3071: &str = "ERROR SparkException[FAILED_READ_FILE.NO_HINT] <- \
                              AnalysisException[_LEGACY_ERROR_TEMP_3071]: ";
    let mut checked = 0;
    for version in ["4.1.0", "4.2.0"] {
        let text =
            std::fs::read_to_string(fixtures().join(format!("annotation-reads-{version}.txt")))
                .unwrap();
        for line in text.lines() {
            let parts: Vec<&str> = line.splitn(4, " | ").collect();
            let [file, ignore, ddl, spark] = parts[..] else {
                continue;
            };
            let ignore = match ignore {
                "ignore=false" => false,
                "ignore=true" => true,
                _ => continue,
            };
            if !file.starts_with("spark-")
                || !ddl.starts_with("k BIGINT")
                || ddl.starts_with("k BIGINT, v ARRAY<")
                || ddl.starts_with("k BIGINT, v MAP<")
            {
                continue;
            }
            let ours = read_as(&format!("{file}.parquet"), ddl, ignore);
            let case = format!("{version} {file} ignore={ignore} {ddl}");
            if let Some(msg) = spark.strip_prefix(SPARK_3071) {
                let msg = msg.replace("\\n", "\n");
                assert_eq!(
                    ours,
                    format!("FAILED_READ_FILE.NO_HINT <- _LEGACY_ERROR_TEMP_3071: {msg}"),
                    "{case}"
                );
            } else if spark == "3 rows" {
                assert_eq!(ours, "3 rows", "{case}");
            } else {
                continue;
            }
            checked += 1;
        }
    }
    assert!(checked >= 40, "{checked}");
}

/// Spark's line for `file` with the key at `ignore` in `annotation-reads-<version>.txt`.
fn golden_read(version: &str, file: &str, ignore: bool, what: &str) -> String {
    let text = std::fs::read_to_string(fixtures().join(format!("annotation-reads-{version}.txt")))
        .unwrap();
    let prefix = format!("{file} | ignore={ignore} | {what} | ");
    text.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("no {prefix} in {version}"))
        .to_owned()
}

/// Schema inference does not read `ignoreVariantAnnotation`: Spark 4.1.0 and
/// 4.2.0 infer `variant` for an annotated group with or without Spark's
/// schema in the footer, the key on or off (`ParquetFileFormat`'s converter
/// does not get the session's value).
#[test]
fn inference_ignores_the_ignore_key_as_in_spark() {
    for file in ["spark-4.2.0-written", "spark-4.2.0-no-spark-schema"] {
        for ignore in [false, true] {
            for version in ["4.1.0", "4.2.0"] {
                assert_eq!(
                    golden_read(version, file, ignore, "schema"),
                    "k BIGINT,v VARIANT,s STRUCT<x: VARIANT>"
                );
            }
            let s = session();
            block_on(s.sql(&format!(
                "SET spark.sql.parquet.ignoreVariantAnnotation = {ignore}"
            )))
            .unwrap();
            let df = s.read().parquet([fixtures()
                .join(format!("{file}.parquet"))
                .to_str()
                .unwrap()
                .to_owned()]);
            let batches = block_on(df.collect()).unwrap();
            let schema = batches[0].schema();
            let types: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| {
                    krishiv_types::DataType::from_arrow(f.data_type())
                        .unwrap()
                        .sql()
                })
                .collect();
            assert_eq!(
                types,
                ["BIGINT", "VARIANT", "STRUCT<x: VARIANT>"],
                "{file} {ignore}"
            );
        }
    }
}

/// A filter on an extraction above a join moves to `t`'s side and its
/// extraction into `t`'s scan request, as in Spark (design 0.4-VS1 §3).
#[test]
fn an_extraction_filtered_above_a_join_is_read_by_the_scan() {
    const Q: &str = "SELECT CAST(t.id AS STRING) FROM t JOIN u ON t.id = u.id \
                     WHERE try_variant_get(t.v, '$.a', 'int') > 0 ORDER BY 1";
    let s = session();
    block_on(s.sql("CREATE OR REPLACE TEMP VIEW u AS SELECT id FROM range(10)")).unwrap();
    for name in FILES {
        let path = fixtures().join(format!("{name}.parquet"));
        let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
        block_on(df.create_or_replace_temp_view("t")).unwrap();
        block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = false")).unwrap();
        let off = texts(&s, Q);
        block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
        let on = texts(&s, Q);
        let plan: String = texts(&s, &format!("EXPLAIN {Q}"))
            .into_iter()
            .flatten()
            .collect();
        assert!(
            plan.contains("VariantRequests: [v: try $.a int]"),
            "{name}\n{plan}"
        );
        assert_eq!(on, off, "{name}");
    }
}

/// A variant inside a struct column is pushed as `s.x` (Spark's `StructPath`
/// keys), unless the struct is read whole; one inside an array or a map value
/// is not. Every query returns what it returns with the switch off.
#[test]
fn pushed_nested_variant_extractions_return_the_same_rows() {
    const QUERIES: &[(&str, bool)] = &[
        (
            "SELECT to_json(named_struct('id', id, \
             'a', try_variant_get(s.x, '$.a', 'string'), \
             'b', try_variant_get(s.x, '$.b', 'string'))) FROM t \
             WHERE try_variant_get(s.x, '$.b', 'string') IS NOT NULL ORDER BY id",
            true,
        ),
        (
            "SELECT to_json(named_struct('id', id, 'n', s IS NULL, 'xn', s.x IS NULL, \
             'a', try_variant_get(s.x, '$.a', 'int'))) FROM t ORDER BY id",
            true,
        ),
        (
            "SELECT to_json(named_struct('id', id, 'x', to_json(s.x), \
             'a', try_variant_get(s.x, '$.a', 'int'))) FROM t ORDER BY id",
            true,
        ),
        // Filters with no projection above: the scan's columns are the
        // output, so `s` is read whole and nothing nested is pushed.
        (
            "SELECT CAST(count(*) AS STRING) FROM t WHERE try_cast(s.x AS INT) IS NULL",
            false,
        ),
        // The struct read whole keeps its variant.
        (
            "SELECT to_json(named_struct('id', id, 's', to_json(s), \
             'a', try_variant_get(s.x, '$.a', 'int'))) FROM t ORDER BY id",
            false,
        ),
        (
            "SELECT to_json(named_struct('id', id, \
             'a', try_variant_get(a[0], '$.a', 'int'), \
             'm', try_variant_get(m['k'], '$.b', 'string'))) FROM t ORDER BY id",
            false,
        ),
    ];
    let s = session();
    let path = fixtures().join("nested-columns.parquet");
    let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
    block_on(df.create_or_replace_temp_view("t")).unwrap();
    for (q, pushed) in QUERIES {
        let explain = format!("EXPLAIN {q}");
        block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = false")).unwrap();
        let off = texts(&s, q);
        block_on(s.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
        let on = texts(&s, q);
        let plan: String = texts(&s, &explain).into_iter().flatten().collect();
        assert_eq!(
            plan.contains("VariantRequests: [s.x: "),
            *pushed,
            "{q}\n{plan}"
        );
        assert_eq!(on, off, "{q}");
    }
}

/// Spark 4.0 registers `spark.sql.variant.pushVariantIntoScan` with the
/// default false (4.1 turned it on): a session of that profile pushes nothing
/// until the key is set, and one of the default profile pushes unset.
#[test]
fn spark_4_0_sessions_push_variant_reads_only_when_set() {
    use krishiv_plan::analyzer::SparkProfile;
    const Q: &str = "EXPLAIN SELECT try_variant_get(v, '$.a', 'bigint') FROM t";
    let path = fixtures().join(format!("{}.parquet", FILES[0]));
    let plan = |s: &Session| -> String {
        let df = s.read().parquet([path.to_str().unwrap().to_owned()]);
        block_on(df.create_or_replace_temp_view("t")).unwrap();
        texts(s, Q).into_iter().flatten().collect()
    };
    let old = Session::builder()
        .profile(SparkProfile::V4_0)
        .build()
        .unwrap();
    assert!(!plan(&old).contains("VariantRequests"));
    block_on(old.sql("SET spark.sql.variant.pushVariantIntoScan = true")).unwrap();
    assert!(plan(&old).contains("VariantRequests: [v: "));
    assert!(plan(&session()).contains("VariantRequests: [v: "));
}

/// Why the 4.0 profile writes no annotation: Spark 4.0.0 cannot open the
/// annotated file Krishiv writes under the other profiles.
#[test]
fn spark_4_0_fails_on_the_annotated_file() {
    assert!(
        !variant_annotations(&fixtures().join("krishiv-written.parquet"))
            .0
            .is_empty()
    );
    for what in ["schema", "collect"] {
        let got = golden_read("4.0.0", "krishiv-written", false, what);
        assert!(
            got.contains("[FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER] <- NullPointerException"),
            "{got}"
        );
    }
    assert_eq!(
        golden_read("4.2.0", "krishiv-written", false, "collect"),
        "300 rows"
    );
}

/// Array and map read schemas over a variant group, against Spark 4.1.0's and
/// 4.2.0's lines in `annotation-reads-<version>.txt`. Where Spark fails with
/// `_LEGACY_ERROR_TEMP_3071`, Krishiv gives the same message. Where Spark
/// fails with an internal error (`NullPointerException`, `ClassCastException`,
/// `AssertionError`), Krishiv fails with
/// `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`, or with 3071 for an
/// array of structs over an annotated group with the key off
/// (known-differences.md).
#[test]
fn array_and_map_reads_of_a_variant_group_fail_as_in_spark() {
    const MISMATCH: &str = "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH";
    const INTERNAL: [&str; 3] = [
        "NullPointerException",
        "ClassCastException",
        "AssertionError",
    ];
    for version in ["4.1.0", "4.2.0"] {
        for (file, ignore) in [
            ("spark-4.2.0-written", false),
            ("spark-4.2.0-written", true),
            ("spark-4.0.0-written", false),
            ("spark-4.0.0-written", true),
        ] {
            for ddl in [
                "k BIGINT, v ARRAY<BINARY>",
                "k BIGINT, v MAP<STRING, BINARY>",
                "k BIGINT, v ARRAY<STRUCT<value: BINARY>>",
            ] {
                let spark = golden_read(version, file, ignore, ddl);
                let ours = read_as(&format!("{file}.parquet"), ddl, ignore);
                let case = format!("{version} {file} ignore={ignore} {ddl}");
                if let Some(msg) = spark.strip_prefix(
                    "ERROR SparkException[FAILED_READ_FILE.NO_HINT] <- \
                     AnalysisException[_LEGACY_ERROR_TEMP_3071]: ",
                ) {
                    let msg = msg.replace("\\n", "\n");
                    assert_eq!(
                        ours,
                        format!("FAILED_READ_FILE.NO_HINT <- _LEGACY_ERROR_TEMP_3071: {msg}"),
                        "{case}"
                    );
                    continue;
                }
                assert!(
                    INTERNAL.iter().any(|e| spark.contains(e)),
                    "{case}: {spark}"
                );
                if file == "spark-4.2.0-written" && !ignore {
                    assert_eq!(
                        ours,
                        "FAILED_READ_FILE.NO_HINT <- _LEGACY_ERROR_TEMP_3071: Invalid Spark read \
                         type: expected required group v (VARIANT(1)) {\n  required binary value;\n  \
                         required binary metadata;\n} to be variant type but found \
                         ARRAY<STRUCT<value: BINARY>>",
                        "{case}"
                    );
                } else {
                    assert_eq!(ours, MISMATCH, "{case}");
                }
            }
        }
    }
}

/// The Parquet schema of the one data file under `dir`, printed.
fn written_schema(dir: &Path) -> String {
    let file = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "parquet"))
        .unwrap();
    let reader =
        parquet::file::reader::SerializedFileReader::new(std::fs::File::open(file).unwrap())
            .unwrap();
    let mut out = Vec::new();
    parquet::schema::printer::print_schema(
        &mut out,
        parquet::file::reader::FileReader::metadata(&reader)
            .file_metadata()
            .schema(),
    );
    String::from_utf8(out).unwrap()
}

#[test]
fn variants_read_back_the_same_from_a_shredding_write() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    for name in FILES {
        let df = s.read().parquet([fixtures()
            .join(format!("{name}.parquet"))
            .to_str()
            .unwrap()
            .to_owned()]);
        let out = dir.path().join(name);
        block_on(async {
            df.create_or_replace_temp_view("src").await?;
            let df = s.sql("SELECT /*+ COALESCE(1) */ * FROM src").await?;
            df.write()
                .format("parquet")
                .save(out.to_str().unwrap())
                .await
        })
        .unwrap();
        assert_eq!(read(&s, &out), expected(name), "{name}");
    }
}

#[test]
fn a_variant_inside_a_struct_is_shredded_and_one_in_an_array_is_not() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    for (name, select, shredded) in [
        (
            "struct",
            "named_struct('v', parse_json('{\"a\": 1}'))",
            true,
        ),
        ("array", "array(parse_json('{\"a\": 1}'))", false),
    ] {
        let out = dir.path().join(name);
        block_on(async {
            let df = s.sql(&format!("SELECT {select} AS c")).await?;
            df.write()
                .format("parquet")
                .save(out.to_str().unwrap())
                .await
        })
        .unwrap();
        assert_eq!(
            written_schema(&out).contains("typed_value"),
            shredded,
            "{name}"
        );
    }
}

#[test]
fn a_forced_shredding_schema_replaces_the_inferred_one() {
    let s = session();
    for conf in [
        "spark.sql.variant.inferShreddingSchema = false",
        "spark.sql.variant.forceShreddingSchemaForTest = zz string",
    ] {
        block_on(s.sql(&format!("SET {conf}"))).unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("forced");
    block_on(async {
        let df = s.sql("SELECT parse_json('{\"a\": 1}') AS v").await?;
        df.write()
            .format("parquet")
            .save(out.to_str().unwrap())
            .await
    })
    .unwrap();
    let schema = written_schema(&out);
    assert!(schema.contains("group zz"), "{schema}");
    assert!(!schema.contains("group a "), "{schema}");
}

#[test]
fn shredding_follows_its_conf() {
    let s = session();
    let dir = tempfile::tempdir().unwrap();
    for (name, conf, shredded) in [
        (
            "on",
            "spark.sql.variant.writeShredding.enabled = true",
            true,
        ),
        (
            "off",
            "spark.sql.variant.writeShredding.enabled = false",
            false,
        ),
        (
            "no-infer",
            "spark.sql.variant.inferShreddingSchema = false",
            false,
        ),
    ] {
        let s2 = session();
        block_on(s2.sql(&format!("SET {conf}"))).unwrap();
        let out = dir.path().join(name);
        block_on(async {
            let df = s2.sql("SELECT parse_json('{\"a\": 1}') AS v").await?;
            df.write()
                .format("parquet")
                .save(out.to_str().unwrap())
                .await
        })
        .unwrap();
        assert_eq!(
            written_schema(&out).contains("typed_value"),
            shredded,
            "{name}"
        );
    }
    drop(s);
}
