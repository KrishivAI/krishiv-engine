// SPDX-License-Identifier: Apache-2.0
//! Delta schema evolution (feature `delta`, D4, DF-6) against Spark 4.2.0 + delta-spark 4.4.1
//! (`tests/fixtures/delta-4.4.1/SCHEMA-EVOLUTION.json`, written by
//! `tests/scripts/gen_delta_fixtures.py` `evolution`). Every case runs its setup and steps on a
//! table of its own: each step must fail with the oracle's class, SQLSTATE and parameters (and
//! commit nothing), or succeed with the oracle's commits (operation, `operationParameters`,
//! `metaData` with its column-mapping ids and `protocol`) and leave the oracle's columns and rows.
//! This file holds the slices built so far, by case name.
#![cfg(test)]

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use serde_json::Value;

fn oracle() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1/SCHEMA-EVOLUTION.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// `days` since 1970-01-01 as `(year, month, day)` (H. Hinnant's `civil_from_days`).
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// A cell in the oracle's typed JSON form (`gen_delta_fixtures.py` `typed`).
fn cell(column: &dyn Array, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    match column.data_type() {
        ArrowType::Boolean => Value::from(column.as_boolean().value(row)),
        ArrowType::Int8 => Value::from(column.as_primitive::<Int8Type>().value(row)),
        ArrowType::Int16 => Value::from(column.as_primitive::<Int16Type>().value(row)),
        ArrowType::Int32 => Value::from(column.as_primitive::<Int32Type>().value(row)),
        ArrowType::Int64 => Value::from(column.as_primitive::<Int64Type>().value(row)),
        ArrowType::Float64 => serde_json::json!({
            "float": format!("{:?}", column.as_primitive::<Float64Type>().value(row))
        }),
        ArrowType::Utf8 => Value::from(column.as_string::<i32>().value(row)),
        ArrowType::Utf8View => Value::from(column.as_string_view().value(row)),
        ArrowType::Decimal128(_, _) => serde_json::json!({
            "decimal": column.as_primitive::<Decimal128Type>().value_as_string(row)
        }),
        ArrowType::Date32 => {
            let (y, m, d) = civil(i64::from(column.as_primitive::<Date32Type>().value(row)));
            serde_json::json!({ "date": format!("{y:04}-{m:02}-{d:02}") })
        }
        ArrowType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            let micros = column.as_primitive::<TimestampMicrosecondType>().value(row);
            let (secs, frac) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
            let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
            let (y, m, d) = civil(days);
            let mut text = format!(
                "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
                rest / 3600,
                rest % 3600 / 60,
                rest % 60
            );
            if frac != 0 {
                text.push_str(&format!(".{frac:06}"));
            }
            serde_json::json!({ "timestamp": text })
        }
        ArrowType::List(_) => {
            let list = column.as_list::<i32>().value(row);
            Value::Array((0..list.len()).map(|i| cell(list.as_ref(), i)).collect())
        }
        ArrowType::Struct(fields) => {
            let s = column.as_struct();
            let mut out = serde_json::Map::new();
            for (f, c) in fields.iter().zip(s.columns()) {
                out.insert(f.name().clone(), cell(c.as_ref(), row));
            }
            serde_json::json!({ "struct": out })
        }
        ArrowType::Map(_, _) => {
            let entries = column.as_map().value(row);
            let (k, v) = (entries.column(0), entries.column(1));
            let pairs = (0..entries.len())
                .map(|i| Value::Array(vec![cell(k.as_ref(), i), cell(v.as_ref(), i)]))
                .collect();
            serde_json::json!({ "map": Value::Array(pairs) })
        }
        other => panic!("no oracle form for {other}"),
    }
}

fn rows_of(batches: &[RecordBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            out.push(Value::Array(
                b.columns().iter().map(|c| cell(c.as_ref(), r)).collect(),
            ));
        }
    }
    out
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn param(e: &KrishivError, key: &str) -> Option<String> {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.clone())
}

/// The table's commits, in version order, as their actions (none when there is no log).
fn log(dir: &Path) -> Vec<Vec<Value>> {
    let log = dir.join("_delta_log");
    let Ok(entries) = std::fs::read_dir(&log) else {
        return Vec::new();
    };
    let mut versions: Vec<u64> = entries
        .filter_map(|e| {
            let n = e.unwrap().file_name().into_string().unwrap();
            n.strip_suffix(".json")?.parse::<u64>().ok()
        })
        .collect();
    versions.sort_unstable();
    versions
        .into_iter()
        .map(|v| {
            std::fs::read_to_string(log.join(format!("{v:020}.json")))
                .unwrap()
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect()
        })
        .collect()
}

fn action<'a>(actions: &'a [Value], kind: &str) -> Option<&'a Value> {
    actions.iter().find_map(|a| a.get(kind))
}

/// A `schemaString` as JSON with the random physical names left out (`col-<uuid>`).
fn schema_of(meta: &Value) -> Value {
    fn strip(v: &mut Value) {
        match v {
            Value::Object(map) => {
                if let Some(Value::Object(m)) = map.get_mut("metadata")
                    && m.get("delta.columnMapping.physicalName")
                        .and_then(Value::as_str)
                        .is_some_and(|n| n.starts_with("col-"))
                {
                    m.remove("delta.columnMapping.physicalName");
                }
                for (_, child) in map.iter_mut() {
                    strip(child);
                }
            }
            Value::Array(items) => items.iter_mut().for_each(strip),
            _ => {}
        }
    }
    let mut schema: Value = serde_json::from_str(meta["schemaString"].as_str().unwrap()).unwrap();
    strip(&mut schema);
    schema
}

/// A protocol as versions and feature sets.
fn protocol_of(p: &Value) -> (i64, i64, Vec<String>, Vec<String>) {
    let features = |key: &str| -> Vec<String> {
        let mut f: Vec<String> = p[key]
            .as_array()
            .map(|a| a.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
            .unwrap_or_default();
        f.sort();
        f
    };
    (
        p["minReaderVersion"].as_i64().unwrap(),
        p["minWriterVersion"].as_i64().unwrap(),
        features("readerFeatures"),
        features("writerFeatures"),
    )
}
/// The oracle's commit parameters as the kernel writes them: every value a string (a recorded
/// difference, as for `isDynamicPartitionOverwrite`).
fn as_strings(v: &Value) -> Value {
    let Value::Object(m) = v else {
        return v.clone();
    };
    let text = |v: &Value| match v {
        Value::String(s) => Value::from(s.clone()),
        other => Value::from(other.to_string()),
    };
    Value::Object(m.iter().map(|(k, v)| (k.clone(), text(v))).collect())
}

fn check_commits(what: &str, got: &[Vec<Value>], want: &[Value]) {
    assert_eq!(got.len(), want.len(), "{what}: commits");
    for (g, w) in got.iter().zip(want) {
        let w = w["actions"].as_array().unwrap();
        let (gi, wi) = (
            action(g, "commitInfo").unwrap(),
            action(w, "commitInfo").unwrap(),
        );
        assert_eq!(gi["operation"], wi["operation"], "{what}: operation");
        // A DML predicate carries Spark's expression ids (`id#14764L`).
        if [
            "SET TBLPROPERTIES",
            "RENAME COLUMN",
            "DROP COLUMNS",
            "CHANGE COLUMN",
            "ADD COLUMNS",
            "WRITE",
        ]
        .contains(&wi["operation"].as_str().unwrap())
        {
            assert_eq!(
                gi["operationParameters"],
                as_strings(&wi["operationParameters"]),
                "{what}: operationParameters"
            );
        }
        match (action(g, "metaData"), action(w, "metaData")) {
            (Some(gm), Some(wm)) => {
                assert_eq!(schema_of(gm), schema_of(wm), "{what}: schemaString");
                assert_eq!(
                    gm["configuration"], wm["configuration"],
                    "{what}: configuration"
                );
                assert_eq!(
                    gm["partitionColumns"], wm["partitionColumns"],
                    "{what}: partitionColumns"
                );
            }
            (None, None) => {}
            (g, w) => panic!("{what}: metaData {g:?}, the oracle's {w:?}"),
        }
        match (action(g, "protocol"), action(w, "protocol")) {
            (Some(gp), Some(wp)) => {
                // Krishiv's tables start on table features (3, 7); delta-spark writes the lowest
                // legacy version that fits. Compared: the features the oracle's protocol has.
                let (_, _, _, ours) = protocol_of(gp);
                let (wr, ww, _, theirs) = protocol_of(wp);
                for feature in theirs
                    .iter()
                    .filter(|f| !matches!(f.as_str(), "appendOnly" | "invariants"))
                {
                    assert!(ours.contains(feature), "{what}: lacks {feature}: {ours:?}");
                }
                if ww >= 5 && wr >= 2 {
                    assert!(
                        ours.iter().any(|f| f == "columnMapping"),
                        "{what}: lacks columnMapping: {ours:?}"
                    );
                }
            }
            (None, None) => {}
            (g, w) => panic!("{what}: protocol {g:?}, the oracle's {w:?}"),
        }
    }
}

/// One divergence in where an error surfaces: Spark folds the `MERGE` source's literal
/// `'e'` while planning and raises its cast error as it is; Krishiv evaluates it while writing,
/// so a `MERGE` reports it as the cause of `TASK_WRITE_FAILED`.
fn raised_while_writing<'a>(sql: &str, e: &'a KrishivError) -> &'a KrishivError {
    if !sql.contains("'e' AS extra") || e.error_class().name() != "TASK_WRITE_FAILED" {
        return e;
    }
    e.cause().expect("TASK_WRITE_FAILED carries its cause")
}

fn check_error(what: &str, e: &KrishivError, want: &Value) {
    assert_eq!(
        e.error_class().name(),
        want["condition"].as_str().unwrap(),
        "{what}: {e}"
    );
    assert_eq!(e.sql_state(), want["sqlstate"].as_str(), "{what}: {e}");
    for (k, v) in want["parameters"].as_object().unwrap() {
        assert_eq!(
            param(e, k).as_deref(),
            v.as_str(),
            "{what}: parameter {k} of {e}"
        );
    }
}

/// The table's columns (names, in order) and rows, rows sorted as text.
fn check_after(what: &str, s: &Session, table: &str, after: &Value) {
    let batches = run(s, &format!("SELECT * FROM {table}")).unwrap();
    let names: Vec<String> = block_on(async {
        s.sql(&format!("SELECT * FROM {table}"))
            .await?
            .schema()
            .await
    })
    .unwrap()
    .fields()
    .iter()
    .map(|f| f.name().clone())
    .collect();
    let want_names: Vec<String> = after["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, want_names, "{what}: columns");
    let sorted = |mut v: Vec<Value>| {
        v.sort_by_key(ToString::to_string);
        v
    };
    assert_eq!(
        sorted(rows_of(&batches)),
        sorted(after["rows"].as_array().unwrap().clone()),
        "{what}: rows"
    );
}

/// Steps Krishiv refuses by name where delta-spark runs them: the class, and whether the case
/// stops there (its later steps read state Krishiv did not make).
fn krishiv_refuses(sql: &str) -> Option<(&'static str, bool)> {
    const CLASS: &str = "UNSUPPORTED_FEATURE.TABLE_OPERATION";
    // Removing column mapping rewrites every file (REMOVE COLUMN MAPPING).
    if sql.contains("'delta.columnMapping.mode' = 'none'") {
        return Some((CLASS, true));
    }
    // The mode a table already has, set again with protocol versions: a protocol-only commit.
    (sql.starts_with(
        "ALTER TABLE d2 SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.min",
    ))
    .then_some((CLASS, false))
}

/// Runs a step: SQL, or `DF:<mode>:<option>:<select>`, the generator's
/// `spark.sql(select).write.format("delta").mode(mode).option(option, "true").save(path)`.
fn step_result(s: &Session, step: &str, path: &str) -> Result<(), KrishivError> {
    let Some(write) = step.strip_prefix("DF:") else {
        return run(s, step).map(drop);
    };
    let mut parts = write.splitn(3, ':');
    let (mode, option, select) = (
        parts.next().unwrap(),
        parts.next().unwrap(),
        parts.next().unwrap(),
    );
    block_on(async {
        let mut writer = s.sql(select).await?.write().format("delta").mode(mode);
        if !option.is_empty() {
            writer = writer.option(option, "true");
        }
        writer.save(path).await
    })
    .map(drop)
}

fn replay(only: &[&str]) {
    let oracle = oracle();
    let mut ran = 0;
    for case in oracle["cases"].as_array().unwrap() {
        let name = case["case"].as_str().unwrap();
        if !only.contains(&name) {
            continue;
        }
        ran += 1;
        let tmp = tempfile::tempdir().unwrap();
        let table = case["table"].as_str().unwrap();
        let dir = tmp.path().join(table);
        let path = dir.to_string_lossy().into_owned();
        let s = Session::builder()
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
            .build()
            .unwrap();
        for sql in case["setup"].as_array().unwrap() {
            let sql = sql
                .as_str()
                .unwrap()
                .replace("{T}", table)
                .replace("<path>", &path);
            run(&s, &sql).unwrap_or_else(|e| panic!("{name}: setup {sql}: {e}"));
        }
        for step in case["steps"].as_array().unwrap() {
            let sql = step["sql"].as_str().unwrap().replace("<path>", &path);
            let what = format!("{name}: {sql}");
            let before = log(&dir).len();
            let got = step_result(&s, &sql, &path);
            if let Some((class, stop)) = krishiv_refuses(&sql) {
                let e = got.expect_err(&what);
                assert_eq!(e.error_class().name(), class, "{what}: {e}");
                assert_eq!(log(&dir).len(), before, "{what}: commits nothing");
                if stop {
                    break;
                }
                continue;
            }
            match (&step["error"], got) {
                (Value::Null, Ok(_)) => {
                    let commits = log(&dir);
                    check_commits(
                        &what,
                        &commits[before..],
                        step["commits"].as_array().map_or(&[][..], Vec::as_slice),
                    );
                }
                (Value::Null, Err(e)) => panic!("{what}: failed with {e}"),
                (want, Ok(_)) => panic!("{what}: succeeded, the oracle failed with {want}"),
                (want, Err(e)) => {
                    check_error(&what, raised_while_writing(&sql, &e), want);
                    assert_eq!(log(&dir).len(), before, "{what}: commits nothing");
                }
            }
            check_after(&what, &s, table, &step["after"]);
        }
    }
    assert_eq!(ran, only.len(), "every named case is in the oracle");
}

#[test]
fn column_mapping_rename_and_drop_match_delta_spark() {
    replay(&[
        "rename_without_mapping",
        "enable_column_mapping",
        "rename_column",
        "drop_column",
        "drop_every_column",
    ]);
}

#[test]
fn schema_evolution_of_appends_matches_delta_spark() {
    replay(&[
        "merge_schema_append",
        "auto_merge_conf",
        "insert_with_schema_evolution",
    ]);
}

#[test]
fn schema_evolution_of_merge_matches_delta_spark() {
    replay(&["merge_into_auto_merge", "merge_explicit_struct_evolution"]);
}

#[test]
fn overwrite_schema_matches_delta_spark() {
    replay(&["overwrite_schema", "overwrite_schema_partitioned"]);
}

/// Rows probed on Spark 4.2.0 + delta-spark 4.4.1 (#1765).
#[test]
fn merge_update_star_keeps_the_struct_fields_the_source_lacks() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    let flat = "STRUCT<x: INT, y: STRING>";
    let deep = "STRUCT<a: STRUCT<x: INT, y: STRING>, b: INT>";
    let one = "named_struct('x', 1, 'y', 'keep')";
    let nulls_x = "CAST(NULL AS STRUCT<x: INT>)";
    let cases = [
        (flat, one, "named_struct('x', 2)", "*", "{2, keep}"),
        (
            flat,
            one,
            "named_struct('x', 2, 'z', 3)",
            "*",
            "{2, keep, 3}",
        ),
        (flat, one, nulls_x, "*", "{null, keep}"),
        (flat, "NULL", nulls_x, "*", "NULL"),
        (flat, "NULL", "named_struct('x', 2)", "*", "{2, null}"),
        (
            flat,
            one,
            "CAST(NULL AS STRUCT<x: INT, y: STRING>)",
            "*",
            "NULL",
        ),
        (
            flat,
            one,
            "named_struct('x', 2, 'z', 3)",
            "t.s = src.s",
            "{2, null, 3}",
        ),
        (
            deep,
            "named_struct('a', named_struct('x', 1, 'y', 'keep'), 'b', 5)",
            "named_struct('a', named_struct('x', 2))",
            "*",
            "{{2, keep}, 5}",
        ),
        (
            "ARRAY<STRUCT<x: INT, y: STRING>>",
            "array(named_struct('x', 1, 'y', 'keep'))",
            "array(named_struct('x', 2))",
            "*",
            "[{2, null}]",
        ),
    ];
    for (i, (ty, target, source, set, want)) in cases.into_iter().enumerate() {
        let dir = tmp.path().join(format!("t{i}"));
        for sql in [
            format!(
                "CREATE TABLE t{i} (id INT, s {ty}) USING delta LOCATION '{}'",
                dir.display()
            ),
            format!("INSERT INTO t{i} SELECT 1, {target}"),
            format!(
                "MERGE WITH SCHEMA EVOLUTION INTO t{i} t \
                 USING (SELECT 1 AS id, {source} AS s) src ON t.id = src.id \
                 WHEN MATCHED THEN UPDATE SET {set}"
            ),
        ] {
            run(&s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let got = run(
            &s,
            &format!("SELECT coalesce(CAST(s AS STRING), 'NULL') FROM t{i}"),
        );
        assert_eq!(
            rows_of(&got.unwrap()),
            [serde_json::json!([want])],
            "case {i}"
        );
    }
}

/// The commit keeps the table's id, properties and comment; a table whose kept properties the new
/// schema would have to follow, or an append-only one, is refused and commits nothing.
#[test]
fn overwrite_schema_keeps_the_table() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    let write = |dir: &Path, more: &[(&str, &str)]| {
        block_on(async {
            let mut w = s
                .sql("SELECT 'x' AS other, 2 AS p")
                .await?
                .write()
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true");
            for (k, v) in more {
                w = w.option(k, v);
            }
            w.save(&dir.to_string_lossy()).await
        })
    };
    let create = |name: &str, properties: &str| {
        let dir = tmp.path().join(name);
        run(
            &s,
            &format!(
                "CREATE TABLE {name} (id BIGINT, p INT) USING delta PARTITIONED BY (p) \
                 COMMENT 'kept' LOCATION '{}' TBLPROPERTIES ({properties})",
                dir.display()
            ),
        )
        .unwrap();
        run(&s, &format!("INSERT INTO {name} VALUES (1, 1)")).unwrap();
        dir
    };
    let dir = create("k", "'my.key' = 'v'");
    write(&dir, &[]).unwrap();
    let commits = log(&dir);
    let (first, last) = (
        action(&commits[0], "metaData").unwrap(),
        action(commits.last().unwrap(), "metaData").unwrap(),
    );
    for key in ["id", "description", "createdTime", "configuration"] {
        assert_eq!(first[key], last[key], "{key}");
    }
    assert_eq!(last["configuration"]["my.key"], "v");
    assert_eq!(last["partitionColumns"], serde_json::json!([]));

    for more in [
        ("replaceWhere", "p = 1"),
        ("partitionOverwriteMode", "dynamic"),
    ] {
        let dir = create(&format!("w_{}", more.0.to_lowercase()), "'a' = 'b'");
        let before = log(&dir).len();
        let e = write(&dir, &[more]).unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
        assert_eq!(log(&dir).len(), before);
    }
    for (name, property, class) in [
        (
            "ao",
            "'delta.appendOnly' = 'true'",
            "DELTA_CANNOT_MODIFY_APPEND_ONLY",
        ),
        (
            "cdf",
            "'delta.enableChangeDataFeed' = 'true'",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
        (
            "cm",
            "'delta.columnMapping.mode' = 'name'",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
    ] {
        let dir = create(name, property);
        let before = log(&dir).len();
        let e = write(&dir, &[]).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{name}: {e}");
        assert_eq!(log(&dir).len(), before, "{name}");
    }
}

#[test]
fn a_renamed_column_keeps_its_comment_type_and_partitioning() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INT, c CHAR(3) COMMENT 'code', p STRING) USING delta PARTITIONED BY (p)",
        "ALTER TABLE t SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
        "ALTER TABLE t RENAME COLUMN c TO code",
        "ALTER TABLE t RENAME COLUMN p TO part",
        "INSERT INTO t VALUES (1, 'a', 'x')",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows = rows_of(&run(&s, "SELECT code, length(code), part FROM t").unwrap());
    assert_eq!(rows, vec![serde_json::json!(["a  ", 3, "x"])]);
    let columns = rows_of(&run(&s, "DESCRIBE TABLE t").unwrap());
    let text = serde_json::to_string(&columns).unwrap();
    assert!(text.contains(r#"["code","char(3)","code"]"#), "{text}");
    assert!(text.contains(r#"["part","string",null]"#), "{text}");
    let commits = log(&tmp.path().join("t"));
    let meta = commits
        .iter()
        .rev()
        .find_map(|c| action(c, "metaData"))
        .unwrap();
    assert_eq!(meta["partitionColumns"], serde_json::json!(["part"]));
}

#[test]
fn a_nested_drop_updates_the_declared_type_of_its_column() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INT, s STRUCT<a: VARCHAR(3), b: INT>) USING delta",
        "ALTER TABLE t SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
        "ALTER TABLE t DROP COLUMN s.b",
        "INSERT INTO t VALUES (1, named_struct('a', 'xy'))",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows = rows_of(&run(&s, "SELECT id, s.a FROM t").unwrap());
    assert_eq!(rows, vec![serde_json::json!([1, "xy"])]);
    // The length limit survives the drop.
    let err = run(&s, "INSERT INTO t VALUES (2, named_struct('a', 'long'))").unwrap_err();
    assert!(err.to_string().contains("EXCEED_LIMIT_LENGTH"), "{err}");
}

#[test]
fn show_tblproperties_reports_the_column_mapping_mode_once_set() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    for sql in [
        "CREATE TABLE t (id INT) USING delta",
        "ALTER TABLE t SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows = rows_of(&run(&s, "SHOW TBLPROPERTIES t ('delta.columnMapping.mode')").unwrap());
    assert_eq!(
        rows,
        vec![serde_json::json!(["delta.columnMapping.mode", "name"])]
    );
}

#[test]
fn a_merge_that_changes_no_row_still_adds_its_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(&s, "CREATE TABLE t (id INT) USING delta").unwrap();
    run(
        &s,
        "MERGE WITH SCHEMA EVOLUTION INTO t USING (SELECT 1 AS id, 2 AS extra) src \
         ON t.id = src.id WHEN MATCHED THEN UPDATE SET *",
    )
    .unwrap();
    run(&s, "SELECT extra FROM t").unwrap();
}

#[test]
fn overwrite_schema_drops_a_char_length_limit() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").display().to_string();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!("CREATE TABLE t (id INT, c CHAR(3)) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    block_on(async {
        s.sql("SELECT 1 AS id, 'abc' AS c")
            .await?
            .write()
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path.as_str())
            .await
    })
    .unwrap();
    run(&s, "INSERT INTO t VALUES (2, 'longer than three')").unwrap();
}

#[test]
fn an_evolving_insert_by_path_updates_the_table_at_that_path() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").display().to_string();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!("CREATE TABLE t (id INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(
        &s,
        &format!(
            "INSERT WITH SCHEMA EVOLUTION INTO delta.`{path}` BY NAME SELECT 1 AS id, 2 AS extra"
        ),
    )
    .unwrap();
    let rows = rows_of(&run(&s, "SELECT id, extra FROM t").unwrap());
    assert_eq!(rows, vec![serde_json::json!([1, 2])]);
}

#[test]
fn an_evolving_merge_by_path_updates_the_table_at_that_path() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").display().to_string();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!("CREATE TABLE t (id INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    run(
        &s,
        &format!(
            "MERGE WITH SCHEMA EVOLUTION INTO delta.`{path}` AS d \
             USING (SELECT 1 AS id, 2 AS extra) AS src ON d.id = src.id \
             WHEN NOT MATCHED THEN INSERT *"
        ),
    )
    .unwrap();
    let rows = rows_of(&run(&s, "SELECT id, extra FROM t").unwrap());
    assert_eq!(rows, vec![serde_json::json!([1, 2])]);
}

#[test]
fn an_insert_only_merge_adds_a_column_named_like_a_row_column() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(&s, "CREATE TABLE t (id INT) USING delta").unwrap();
    run(
        &s,
        "MERGE WITH SCHEMA EVOLUTION INTO t \
         USING (SELECT 1 AS id, 2 AS __krishiv_row_write) src \
         ON t.id = src.id WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    let rows = rows_of(&run(&s, "SELECT id, __krishiv_row_write FROM t").unwrap());
    assert_eq!(rows, vec![serde_json::json!([1, 2])]);
}
