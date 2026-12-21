// SPDX-License-Identifier: Apache-2.0
//! `count`, `min` and `max` from the manifests (`metadata_answer.rs`): against what Iceberg's Spark answers
//! without its data files, against the scan over tables Spark wrote, and each reason to scan on its own.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, StringArray};
use arrow_schema::DataType as A;
use iceberg::spec::{Datum, Literal, PrimitiveType, Struct};
use krishiv_common::config::Config;
use krishiv_exec::planner::TableProvider;

use super::delete_tests::{build_in, data, dv, positions};
use super::evolution_tests::{File, evolved, evolved_at, opt, schema};
use super::provider::IcebergTableProvider;
use super::provider_tests::{Env, Session, env, id_field, provider_session};
use super::table::IcebergTable;
use crate::plan::{ContentFile, VersionSpec};

/// Whether `sql` reads no data file.
fn answered(s: &Session, sql: &str) -> bool {
    let text = s.explain(sql);
    text.contains("MetadataAnswer") && !text.contains("Scan")
}

/// `sql` gives the scan's rows under `spark` and `all`, and is answered as `expected` says, in that order.
fn check(open: &dyn Fn() -> Session, sql: &str, expected: [bool; 2]) {
    let scanned = open().answering("off");
    assert!(!answered(&scanned, sql), "{sql}");
    let want = scanned.rows(sql);
    for (mode, expected) in ["spark", "all"].into_iter().zip(expected) {
        let s = open().answering(mode);
        assert_eq!(answered(&s, sql), expected, "{mode}: {sql}");
        assert_eq!(s.rows(sql), want, "{mode}: {sql}");
    }
}

#[cfg(unix)]
mod spark {
    use std::collections::BTreeSet;
    use std::fmt::Write as _;

    use arrow_array::cast::AsArray;
    use arrow_array::temporal_conversions::date32_to_datetime;
    use arrow_array::types::{
        Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
        TimestampMicrosecondType,
    };
    use arrow_array::{Array, RecordBatch};
    use serde_json::Value;

    use super::super::oracle_tests::{expected, open_at, root, scalar_columns};
    use super::*;

    /// A value as the generator writes it.
    fn cell(a: &dyn Array, row: usize) -> Value {
        if a.is_null(row) {
            return Value::Null;
        }
        Value::String(match a.data_type() {
            A::Boolean => a.as_boolean().value(row).to_string(),
            A::Int32 => a.as_primitive::<Int32Type>().value(row).to_string(),
            A::Int64 => a.as_primitive::<Int64Type>().value(row).to_string(),
            A::Float32 => format!("{:?}", a.as_primitive::<Float32Type>().value(row)),
            A::Float64 => format!("{:?}", a.as_primitive::<Float64Type>().value(row)),
            A::Date32 => date32_to_datetime(a.as_primitive::<Date32Type>().value(row))
                .unwrap()
                .date()
                .to_string(),
            A::Timestamp(..) => a
                .as_primitive::<TimestampMicrosecondType>()
                .value(row)
                .to_string(),
            A::Decimal64(..) => a.as_primitive::<Decimal64Type>().value_as_string(row),
            A::Decimal128(..) => a.as_primitive::<Decimal128Type>().value_as_string(row),
            A::Utf8View => a.as_string_view().value(row).to_owned(),
            A::BinaryView => {
                let bytes = a.as_binary_view().value(row).iter();
                bytes.map(|b| format!("{b:02x}")).collect()
            }
            other => panic!("no rendering for {other}"),
        })
    }

    /// The columns (name and type) and the sorted rows.
    fn rendered(batches: &[RecordBatch]) -> (Value, Vec<String>) {
        let mut columns = Value::Null;
        let mut rows = Vec::new();
        for b in batches {
            let schema = b.schema();
            columns = schema
                .fields()
                .iter()
                .map(|f| {
                    let t = krishiv_types::DataType::from_arrow(f.data_type()).unwrap();
                    Value::from(vec![f.name().clone(), t.simple_string()])
                })
                .collect();
            for row in 0..b.num_rows() {
                let cells = b.columns().iter().map(|c| cell(c.as_ref(), row)).collect();
                rows.push(Value::Array(cells).to_string());
            }
        }
        rows.sort();
        (columns, rows)
    }

    /// What Spark answers and Krishiv scans: floating point, `count(null)`, a computed column below a
    /// count, and a column that only some files are partitioned by.
    const SCANNED: &[&str] = &[
        "data columns: select count(null) from {t}",
        "data columns: select min(f), max(f) from {t}",
        "no longer partitioned: select count(p) from {t}",
        "no longer partitioned: select min(p), max(p) from {t}",
        "partition double: select count(*), min(p) from {t}",
        "partition double: select max(distinct p) from {t}",
        "partition double: select max(p) from {t}",
        "partition double: select min(p), max(p) from {t}",
        "partition double: select min(p), max(p) from {t} where p = 1.0",
        "partition float: select count(*), min(p) from {t}",
        "partition float: select max(distinct p) from {t}",
        "partition float: select max(p) from {t}",
        "partition float: select min(p), max(p) from {t}",
        "partition float: select min(p), max(p) from {t} where p = 1.0",
        "plan forms: select count(*) from (select i + 1 as x from {t})",
    ];

    /// Spark's tables without their data files: every answer is Spark's result over the whole table, and
    /// under `spark` nothing is answered that Spark reads data files for.
    #[test]
    fn answers_only_what_iceberg_spark_answers() {
        let root = root().join("metadata-answers");
        let text = std::fs::read_to_string(root.join("answers.json")).unwrap();
        let g: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            (&g["format_version"], &g["spark"]),
            (&1.into(), &"4.1.0".into())
        );
        let mut wrong = String::new();
        let mut pending = BTreeSet::new();
        let mut answers = [0, 0];
        for table in g["tables"].as_array().unwrap() {
            let name = table["name"].as_str().unwrap();
            let opened = open_at(&root, "t", table["metadata"].as_str().unwrap());
            for (mode, answers) in ["spark", "all"].into_iter().zip(&mut answers) {
                let s = opened.session(&VersionSpec::Current).answering(mode);
                for case in table["cases"].as_array().unwrap() {
                    let query = case["query"].as_str().unwrap();
                    let id = format!("{name}: {query}");
                    let sql = query.replace("{t}", "t");
                    let spark_answers = case["answered"].as_bool().unwrap();
                    if !answered(&s, &sql) {
                        if mode == "spark" && spark_answers {
                            pending.insert(id);
                        }
                        continue;
                    }
                    *answers += 1;
                    if mode == "spark" && !spark_answers {
                        let _ = writeln!(wrong, "{id}: answered, Spark reads data files");
                    }
                    let mut want: Vec<String> = case["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(Value::to_string)
                        .collect();
                    want.sort();
                    match s.run(&sql).map(|b| rendered(&b)) {
                        Ok((columns, rows)) if columns == case["columns"] && rows == want => {}
                        got => {
                            let columns = &case["columns"];
                            let _ = writeln!(
                                wrong,
                                "{id} ({mode})\n  {got:?}\n  want {columns} {want:?}"
                            );
                        }
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong}");
        assert!(0 < answers[0] && answers[0] < answers[1], "{answers:?}");
        let scanned: BTreeSet<String> = SCANNED.iter().map(|s| (*s).to_owned()).collect();
        let new: Vec<_> = pending.difference(&scanned).collect();
        let closed: Vec<_> = scanned.difference(&pending).collect();
        assert!(
            new.is_empty() && closed.is_empty(),
            "not listed: {new:#?}\nlisted, but answered now: {closed:#?}"
        );
    }

    /// Every scalar column of every snapshot of the tables Spark wrote equals the scan in both modes.
    #[test]
    fn columns_of_spark_tables_equal_the_scan() {
        let exp = expected();
        for name in [
            "basic",
            "partitioned",
            "evolved",
            "nested",
            "pos_deletes",
            "dvs",
        ] {
            let table = open_at(&root(), name, exp[name]["metadata"].as_str().unwrap());
            let mut answers = 0;
            for id in exp[name]["snapshots"].as_array().unwrap() {
                let version = VersionSpec::Id(id.as_i64().unwrap());
                let snapshot = table.session(&version);
                // An older snapshot may not have every current column.
                let columns: Vec<String> = scalar_columns(&exp, name)
                    .into_iter()
                    .filter(|c| snapshot.run(&format!("select {c} from t limit 1")).is_ok())
                    .collect();
                let mut queries = vec!["select count(*) from t".to_owned()];
                for c in &columns {
                    queries.push(format!("select count({c}) from t"));
                    queries.push(format!("select min({c}), max({c}) from t"));
                }
                for q in queries {
                    let want = rendered(&snapshot.run(&q).unwrap());
                    for mode in ["spark", "all"] {
                        let s = table.session(&version).answering(mode);
                        answers += usize::from(answered(&s, &q));
                        assert_eq!(
                            rendered(&s.run(&q).unwrap()),
                            want,
                            "{name} {id} {mode}: {q}"
                        );
                    }
                }
            }
            assert!(answers > 0, "{name}");
        }
    }
}

const COUNT: &str = "select count(v) from t";
const BOUNDS: &str = "select min(v), max(v) from t";

/// Two files of `v bigint, d date, x double, s string`, with every statistic a writer keeps.
fn complete(env: &Env) -> IcebergTable {
    let file = |name, v: [Option<i64>; 3], d: [i32; 3], x: [f64; 3], s: [&str; 3]| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(v.to_vec())),
            Arc::new(Date32Array::from(d.to_vec())),
            Arc::new(Float64Array::from(x.to_vec())),
            Arc::new(StringArray::from(s.to_vec())),
        ];
        let fields = vec![
            id_field("v", A::Int64, 1),
            id_field("d", A::Date32, 2),
            id_field("x", A::Float64, 3),
            id_field("s", A::Utf8, 4),
        ];
        let nulls = v.iter().filter(|v| v.is_none()).count() as u64;
        let present = || v.into_iter().flatten();
        File::new(name, fields, columns)
            .counts(1, 3, nulls)
            .counts(2, 3, 0)
            .counts(3, 3, 0)
            .counts(4, 3, 0)
            .bounds(
                1,
                Datum::long(present().min().unwrap()),
                Datum::long(present().max().unwrap()),
            )
            .bounds(2, Datum::date(d[0]), Datum::date(d[2]))
            .bounds(3, Datum::double(x[0]), Datum::double(x[2]))
            .bounds(4, Datum::string(s[0]), Datum::string(s[2]))
    };
    evolved(
        env,
        &[schema(vec![
            opt(1, "v", PrimitiveType::Long),
            opt(2, "d", PrimitiveType::Date),
            opt(3, "x", PrimitiveType::Double),
            opt(4, "s", PrimitiveType::String),
        ])],
        vec![
            file(
                "a.parquet",
                [Some(5), None, Some(i64::MAX)],
                [1, 2, 3],
                [0.5, 1.0, 2.0],
                ["a", "b", "c"],
            ),
            file(
                "b.parquet",
                [Some(7), Some(-3), None],
                [-9, 0, 9],
                [0.1, 0.2, 0.3],
                ["x", "y", "z"],
            ),
        ],
    )
}

/// [`complete`] with the second file's manifest entry changed by `edit`.
fn edited(env: &Env, table: &IcebergTable, edit: fn(&mut ContentFile)) -> Session {
    let p = env
        .rt
        .block_on(IcebergTableProvider::open_edited(table, |_, plan| {
            let last = plan.tasks.last_mut().unwrap();
            edit(&mut Arc::make_mut(&mut last.file).file);
        }));
    provider_session(p.unwrap())
}

#[test]
fn each_statistic_is_needed() {
    let env = env();
    let table = complete(&env);
    let whole = || edited(&env, &table, |_| {});
    for (sql, expected) in [
        ("select count(*) from t", true),
        (COUNT, true),
        (BOUNDS, true),
        ("select min(d), max(d), count(*) + 1 from t", true),
        ("select count(x), count(s) from t", true),
        ("select min(x) from t", false),
        ("select max(s) from t", false),
        ("select count(*) from t where v > 5", false),
    ] {
        check(&whole, sql, [expected; 2]);
    }
    let scans = |edit: fn(&mut ContentFile), sql| {
        check(&|| edited(&env, &table, edit), sql, [false; 2]);
    };
    scans(
        |f| {
            f.null_counts.remove(&1);
        },
        COUNT,
    );
    scans(
        |f| {
            f.null_counts.remove(&1);
        },
        BOUNDS,
    );
    scans(
        |f| {
            f.value_counts.remove(&1);
        },
        COUNT,
    );
    // Counts that contradict the rows.
    scans(
        |f| {
            f.value_counts.insert(1, 2);
        },
        COUNT,
    );
    scans(
        |f| {
            f.null_counts.insert(1, 4);
        },
        COUNT,
    );
    scans(|f| drop(f.lower_bounds.remove(&1)), BOUNDS);
    scans(|f| drop(f.upper_bounds.remove(&1)), BOUNDS);
    // Not a width of a `bigint`.
    scans(|f| drop(f.lower_bounds.insert(1, vec![1; 3])), BOUNDS);
    // 1582-10-14, which a scan of a file in the legacy calendar moves.
    scans(
        |f| {
            drop(
                f.lower_bounds
                    .insert(2, (-141_428_i32).to_le_bytes().to_vec()),
            );
        },
        "select min(d) from t",
    );
    // The bound that is missing is not asked for.
    check(
        &|| edited(&env, &table, |f| drop(f.upper_bounds.remove(&1))),
        "select min(v) from t",
        [true; 2],
    );
}

#[test]
fn scans_when_files_are_skipped() {
    let env = env();
    let table = complete(&env);
    for key in [
        "spark.sql.files.ignoreCorruptFiles",
        "spark.sql.files.ignoreMissingFiles",
    ] {
        let mut config = Config::new();
        config.set(key, "true").unwrap();
        let open = || {
            let p = IcebergTableProvider::open(&table, &VersionSpec::Current, &config, 4);
            provider_session(env.rt.block_on(p).unwrap())
        };
        check(&open, "select count(*) from t", [false; 2]);
    }
}

/// A file whose values are all NULL has no bounds and adds none; a table of them answers NULL.
#[test]
fn files_of_nulls_have_no_bounds() {
    let env = env();
    let nulls = || -> ArrayRef { Arc::new(Int64Array::from(vec![None, None])) };
    let field = || vec![id_field("v", A::Int64, 1)];
    let table = evolved(
        &env,
        &[schema(vec![opt(1, "v", PrimitiveType::Long)])],
        vec![File::new("n.parquet", field(), vec![nulls()]).counts(1, 2, 2)],
    );
    let open = || provider_session(env.provider(&table, &VersionSpec::Current).unwrap());
    check(
        &open,
        "select min(v), max(v), count(v), count(*) from t",
        [true; 2],
    );
}

/// A column promoted from `int` to `bigint`, as a data column and as the partition column: the older
/// file's 4-byte values are the same numbers.
#[test]
fn a_promoted_column_is_answered() {
    let schemas = [
        schema(vec![opt(1, "v", PrimitiveType::Int)]),
        schema(vec![opt(1, "v", PrimitiveType::Long)]),
    ];
    for identity in [None, Some("v")] {
        let env = env();
        let tuple = |v| match identity {
            Some(_) => Struct::from_iter([Some(v)]),
            None => Struct::empty(),
        };
        let files = vec![
            File::new(
                "old.parquet",
                vec![id_field("v", A::Int32, 1)],
                vec![Arc::new(Int32Array::from(vec![-5, -5]))],
            )
            .counts(1, 2, 0)
            .bounds(1, Datum::int(-5), Datum::int(-5))
            .in_partition(tuple(Literal::int(-5))),
            File::new(
                "new.parquet",
                vec![id_field("v", A::Int64, 1)],
                vec![Arc::new(Int64Array::from(vec![7_000_000_000]))],
            )
            .counts(1, 1, 0)
            .bounds(
                1,
                Datum::long(7_000_000_000_i64),
                Datum::long(7_000_000_000_i64),
            )
            .in_partition(tuple(Literal::long(7_000_000_000_i64)))
            .under(1),
        ];
        let at = evolved_at(&env, &schemas, files, identity);
        let load = IcebergTable::load(&env.reg, &at, "db", "t");
        let table = env.rt.block_on(load).unwrap();
        let open = || provider_session(env.provider(&table, &VersionSpec::Current).unwrap());
        check(&open, "select min(v), max(v), count(v) from t", [true; 2]);
        check(
            &open,
            "select count(*) from t where v < 0",
            [identity.is_some(); 2],
        );
    }
}

/// A partition column a file has no statistics for: the manifest's value is the scan's, but Iceberg's Spark
/// scans, so only `all` answers.
#[test]
fn a_partition_column_without_statistics() {
    let env = env();
    let files = vec![
        File::new(
            "a.parquet",
            vec![id_field("v", A::Int64, 1), id_field("p", A::Int32, 2)],
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![4, 4])),
            ],
        )
        .in_partition(Struct::from_iter([Some(Literal::int(4))])),
    ];
    let schemas = [schema(vec![
        opt(1, "v", PrimitiveType::Long),
        opt(2, "p", PrimitiveType::Int),
    ])];
    let at = evolved_at(&env, &schemas, files, Some("p"));
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &at, "db", "t"))
        .unwrap();
    let open = || provider_session(env.provider(&table, &VersionSpec::Current).unwrap());
    check(&open, "select count(*) from t where p = 4", [true; 2]);
    check(&open, "select min(p), max(p) from t", [false, true]);
    check(&open, "select count(p) from t", [false, true]);
    check(&open, COUNT, [false; 2]);
}

#[test]
fn any_delete_file_scans() {
    let files = || {
        vec![
            data("a.parquet", 1, 1, 0, 5),
            data("b.parquet", 2, 1, 10, 5),
        ]
    };
    for delete in [
        None,
        Some(positions(
            "d.parquet",
            1,
            2,
            &[("a.parquet", 1)],
            Some("a.parquet"),
        )),
        Some(dv("d.puffin", 1, 2, "a.parquet", &[1])),
    ] {
        let mut all = files();
        let answers = delete.is_none();
        all.extend(delete);
        let t = build_in(env(), &all, true);
        let open = || provider_session(t.env.provider(&t.table, &VersionSpec::Current).unwrap());
        for sql in [
            "select count(*) from t",
            "select min(id), max(id) from t",
            // The partition the delete file is not in.
            "select count(*) from t where p = 2",
        ] {
            check(&open, sql, [answers; 2]);
        }
    }
}

/// A count that is scanned reads no column, unless the snapshot has a delete file.
#[test]
fn a_scanned_count_reads_no_column() {
    let two = || {
        vec![
            data("a.parquet", 1, 1, 0, 5),
            data("b.parquet", 2, 1, 10, 5),
        ]
    };
    let deletes = [
        None,
        Some(positions(
            "d.parquet",
            1,
            2,
            &[("a.parquet", 1)],
            Some("a.parquet"),
        )),
        Some(dv("d.puffin", 1, 2, "a.parquet", &[1])),
    ];
    for delete in deletes {
        let whole = delete.is_none();
        let mut files = two();
        files.extend(delete);
        let t = build_in(env(), &files, true);
        let p = t.env.provider(&t.table, &VersionSpec::Current).unwrap();
        assert_eq!(p.reads_rows_without_columns(), whole);
        let s = provider_session(p).answering("off");
        let plan = s.explain("select count(*) from t");
        assert_eq!(plan.contains("default.t [],"), whole, "{plan}");
        assert_eq!(
            s.rows("select count(*) from t"),
            [if whole { "10" } else { "9" }]
        );
        assert_eq!(s.rows("select count(*) from t where p = 2"), ["5"]);
    }
}
