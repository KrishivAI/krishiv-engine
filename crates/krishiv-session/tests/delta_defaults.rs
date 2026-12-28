// SPDX-License-Identifier: Apache-2.0
//! Delta column defaults (feature `delta`, D5 PR 1, DF-7) against Spark 4.2.0 + delta-spark 4.4.1
//! (`tests/fixtures/delta-4.4.1/DEFAULTS.json`, written by
//! `tests/scripts/gen_delta_defaults_goldens.py`). Every case runs its statements in order on a
//! table of its own: each must fail with the oracle's class, SQLSTATE and parameters (and commit
//! nothing), or succeed with the oracle's number of commits, each with the oracle's operation,
//! `metaData` (schema with its `CURRENT_DEFAULT` field metadata, configuration) and `protocol`,
//! and leave the oracle's rows. The steps where Krishiv differs on purpose are listed in
//! [`krishiv_expectation`]: the CHECK constraint, generated and identity column DDL (refused by
//! name, design note 0.4-delta-actions section 3.3) and `DEFAULT` inside `MERGE` (delta-spark
//! 4.4.1 fails with an `INTERNAL_ERROR` there).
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
        .join("../../tests/fixtures/delta-4.4.1/DEFAULTS.json");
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

/// A `schemaString` as JSON with the column-mapping field metadata left out (physical names are
/// random, and ids depend on the writer).
fn schema_of(meta: &Value) -> Value {
    fn strip(v: &mut Value) {
        match v {
            Value::Object(map) => {
                if let Some(Value::Object(m)) = map.get_mut("metadata") {
                    m.retain(|k, _| !k.starts_with("delta.columnMapping."));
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

/// A configuration with the keys a writer chooses itself left out (`maxColumnId` follows the
/// ids).
fn configuration_of(meta: &Value) -> Value {
    let mut c = meta["configuration"].clone();
    if let Value::Object(m) = &mut c {
        m.remove("delta.columnMapping.maxColumnId");
    }
    c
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

/// What Krishiv does where it differs from the oracle on purpose.
enum Krishiv {
    /// The statement fails with this class (and commits nothing).
    Fails(&'static str),
    /// The statement fails with this class and the case stops there: the oracle's later steps
    /// read state Krishiv refused to make.
    FailsAndStops(&'static str),
}

/// The CHECK constraint, generated and identity DDL Krishiv refuses (design note
/// 0.4-delta-actions section 3.3, owner decision (a)), and `DEFAULT` in a `MERGE` clause, where
/// delta-spark 4.4.1 on Spark 4.2.0 fails with `INTERNAL_ERROR` (its class is missing from
/// Spark's registry): Krishiv refuses it by name.
fn krishiv_expectation(case: &str, sql: &str) -> Option<Krishiv> {
    match case {
        "add_check_constraint" | "default_and_check_together"
            if sql.contains("ADD CONSTRAINT") && sql.contains("CHECK") =>
        {
            // Refused by name: Krishiv writes no table with a CHECK constraint.
            Some(if case == "add_check_constraint" {
                Krishiv::FailsAndStops("UNSUPPORTED_FEATURE.TABLE_OPERATION")
            } else {
                Krishiv::Fails("UNSUPPORTED_FEATURE.TABLE_OPERATION")
            })
        }
        "create_generated_column" | "create_identity_always" | "create_identity_by_default"
            if sql.starts_with("CREATE TABLE") =>
        {
            Some(Krishiv::FailsAndStops(
                "DELTA_UNSUPPORTED_FEATURES_FOR_WRITE",
            ))
        }
        // `INSERT .. REPLACE WHERE` on a Delta table is not wired yet (the last step of `insert_forms`):
        // an engine class, because delta-spark runs it.
        _ if sql.contains("REPLACE WHERE") => {
            Some(Krishiv::FailsAndStops("KRISHIV_UNSUPPORTED_FEATURE"))
        }
        // Krishiv's parser has no `REPLACE COLUMNS` yet (Spark refuses its default by name).
        _ if sql.contains("REPLACE COLUMNS") => Some(Krishiv::Fails("PARSE_SYNTAX_ERROR")),
        // Spark's grammar has no `ADD COLUMN .. GENERATED`; Krishiv names the refusal.
        _ if sql.starts_with("ALTER TABLE")
            && sql.contains("ADD COLUMN")
            && sql.contains("GENERATED") =>
        {
            Some(Krishiv::FailsAndStops(
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            ))
        }
        // Renaming a column of a Delta table is D4's (DF-6); refused by name until then.
        _ if sql.starts_with("ALTER TABLE") && sql.contains("RENAME COLUMN") => Some(
            Krishiv::FailsAndStops("UNSUPPORTED_FEATURE.TABLE_OPERATION"),
        ),
        // Krishiv's parser reads the old `CHANGE COLUMN a b TYPE` form as a bare `CHANGE` (Spark parses
        // it and fails at `DEFAULT`): a refusal either way, with another class.
        _ if sql.contains("CHANGE COLUMN") && sql.contains("INT DEFAULT") => {
            Some(Krishiv::Fails("_LEGACY_ERROR_TEMP_0035"))
        }
        "update_and_merge" if sql.starts_with("MERGE") && sql.contains("DEFAULT") => {
            Some(Krishiv::Fails("UNSUPPORTED_FEATURE.TABLE_OPERATION"))
        }
        _ => None,
    }
}

/// The statements whose result depends on the clock: their rows are compared as non-NULL.
fn clock_column(case: &str) -> bool {
    matches!(
        case,
        "create_invalid_current_timestamp" | "create_invalid_current_date"
    )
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
        if ["CHANGE COLUMN", "SET TBLPROPERTIES"].contains(&wi["operation"].as_str().unwrap()) {
            assert_eq!(
                gi["operationParameters"], wi["operationParameters"],
                "{what}: operationParameters"
            );
        }
        match (action(g, "metaData"), action(w, "metaData")) {
            (Some(gm), Some(wm)) => {
                assert_eq!(schema_of(gm), schema_of(wm), "{what}: schemaString");
                assert_eq!(
                    configuration_of(gm),
                    configuration_of(wm),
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
                // Krishiv's new tables always start at protocol (3, 7) where delta-spark writes the
                // lowest one that fits, so only the writer features the oracle names are compared:
                // each must be there.
                let (_, _, _, ours) = protocol_of(gp);
                let (_, _, _, theirs) = protocol_of(wp);
                // `appendOnly` and `invariants` come with delta-spark's legacy upgrade of a table's
                // protocol; the kernel adds a feature only when something uses it.
                for feature in theirs
                    .iter()
                    .filter(|f| !matches!(f.as_str(), "appendOnly" | "invariants"))
                {
                    assert!(
                        ours.contains(feature),
                        "{what}: protocol lacks the writer feature {feature}: {ours:?}"
                    );
                }
            }
            (None, None) => {}
            (g, w) => panic!("{what}: protocol {g:?}, the oracle's {w:?}"),
        }
    }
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

fn check_rows(what: &str, case: &str, s: &Session, table: &str, after: &Value) {
    let got = rows_of(&run(s, &format!("SELECT * FROM {table} ORDER BY id")).unwrap());
    let want = after["rows"].as_array().unwrap();
    if clock_column(case) {
        assert_eq!(got.len(), want.len(), "{what}: rows");
        for (g, w) in got.iter().zip(want) {
            assert_eq!(g[0], w[0], "{what}: id");
            assert!(!g[1].is_null(), "{what}: the clock default is set");
        }
    } else {
        assert_eq!(&got, want, "{what}: rows");
    }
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
        let statements = std::iter::once(&case["create"]).chain(case["steps"].as_array().unwrap());
        for step in statements {
            let sql = step["sql"].as_str().unwrap().replace("<path>", &path);
            let what = format!("{name}: {sql}");
            let before = log(&dir).len();
            // `DF:<mode>:<select>`: a DataFrame write of the select to the table's path.
            let got = if let Some(rest) = sql.strip_prefix("DF:") {
                let (mode, select) = rest.split_once(':').unwrap();
                block_on(async {
                    let df = s.sql(select).await?;
                    df.write().format("delta").mode(mode).save(&path).await?;
                    Ok(Vec::new())
                })
            } else {
                run(&s, &sql)
            };
            if let Some(expect) = krishiv_expectation(name, &sql) {
                let (Krishiv::Fails(class) | Krishiv::FailsAndStops(class)) = expect;
                let e = got.expect_err(&what);
                assert_eq!(e.error_class().name(), class, "{what}: {e}");
                assert_eq!(log(&dir).len(), before, "{what}: commits nothing");
                if matches!(expect, Krishiv::FailsAndStops(_)) {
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
                    check_error(&what, &e, want);
                    assert_eq!(log(&dir).len(), before, "{what}: commits nothing");
                }
            }
            if let Some(after) = step.get("after") {
                check_rows(&what, name, &s, table, after);
            }
        }
    }
    assert_eq!(ran, only.len(), "every named case is in the oracle");
}

#[test]
fn create_with_defaults_matches_delta_spark() {
    replay(&[
        "create_default_no_feature",
        "create_default_feature_prop",
        "create_default_types",
        "create_default_partition_and_not_null",
        "create_default_column_mapping",
        "replace_table_defaults",
    ]);
}

#[test]
fn invalid_defaults_match_spark() {
    replay(&[
        "create_invalid_non_constant_rand",
        "create_invalid_non_constant_column_ref",
        "create_invalid_non_constant_subquery",
        "create_invalid_type_mismatch",
        "create_invalid_unresolved_function",
        "create_invalid_overflow_literal",
        "create_invalid_current_timestamp",
        "create_invalid_current_date",
        "create_invalid_aggregate",
        "create_invalid_nondeterministic_uuid",
        "create_invalid_div_by_zero",
    ]);
}

#[test]
fn alter_column_defaults_match_delta_spark() {
    replay(&[
        "alter_set_drop_default",
        "alter_set_default_no_feature",
        "alter_set_default_nested_and_alt_syntax",
        "add_column_default",
        "add_column_default_no_feature",
    ]);
}

#[test]
fn inserts_use_the_defaults_as_delta_spark_does() {
    replay(&[
        "insert_forms",
        "update_and_merge",
        "dataframe_append_omitting_column",
        "path_writes",
        "default_changed_in_log",
    ]);
}

/// delta-spark fills an omitted column of a DataFrame append or overwrite with its default.
/// Krishiv's DataFrame write does not take a narrower schema yet (schema evolution on write, D4):
/// it refuses by name and writes nothing, so a column is never silently NULL. A write with every
/// column is as the oracle's.
#[test]
fn dataframe_writes_omitting_a_defaulted_column_are_refused_by_name() {
    let oracle = oracle();
    let case = oracle["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["case"] == "dataframe_append_defaults")
        .unwrap();
    // The oracle fills the default (the rows the refusal stands in for).
    assert_eq!(
        case["steps"][0]["after"]["rows"],
        serde_json::json!([[1, 5]])
    );
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("c26");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE c26 (id BIGINT, v INT DEFAULT 5) USING delta \
             TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported') LOCATION '{path}'"
        ),
    )
    .unwrap();
    let write = |mode: &str, select: &str| {
        block_on(async {
            s.sql(select)
                .await?
                .write()
                .format("delta")
                .mode(mode)
                .save(&path)
                .await
        })
    };
    let before = log(&dir).len();
    for (mode, select) in [
        ("append", "SELECT CAST(1 AS BIGINT) AS id"),
        ("overwrite", "SELECT CAST(3 AS BIGINT) AS id"),
    ] {
        let e = write(mode, select).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{mode}: {e}"
        );
    }
    assert_eq!(log(&dir).len(), before, "a refused write commits nothing");
    write(
        "append",
        "SELECT CAST(2 AS BIGINT) AS id, CAST(NULL AS INT) AS v",
    )
    .unwrap();
    assert_eq!(
        rows_of(&run(&s, "SELECT * FROM c26").unwrap()),
        vec![serde_json::json!([2, null])]
    );
}

#[test]
fn folded_defaults_and_the_enabled_feature_value() {
    replay(&[
        "create_default_folded_cast",
        "create_default_folded_sum",
        "create_feature_enabled",
    ]);
}

#[test]
fn constraint_generated_and_identity_ddl_is_refused() {
    replay(&[
        "add_check_constraint",
        "create_with_check",
        "create_generated_column",
        "add_generated_column",
        "create_identity_always",
        "create_identity_by_default",
        "add_identity_column",
        "default_and_check_together",
    ]);
}

#[test]
fn invalid_defaults_raise_their_error_classes() {
    use krishiv_common::error::ErrorClass;
    for (default, ty, class) in [
        ("id", "INT", ErrorClass::InvalidDefaultValueNotConstant),
        ("'abc'", "INT", ErrorClass::InvalidDefaultValueDataType),
        (
            "uuid()",
            "STRING",
            ErrorClass::InvalidDefaultValueNonDeterministic,
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t").to_string_lossy().into_owned();
        let s = Session::builder()
            .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
            .build()
            .unwrap();
        let sql = format!(
            "CREATE TABLE t (id BIGINT, v {ty} DEFAULT {default}) USING delta \
             TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported') LOCATION '{path}'"
        );
        let e = run(&s, &sql).expect_err(&sql);
        assert_eq!(e.error_class(), class, "{sql}: {e}");
    }
}

#[test]
fn replace_columns_refuses_a_default() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t").to_string_lossy().into_owned();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!("CREATE TABLE t (id BIGINT, v INT) USING delta LOCATION '{path}'"),
    )
    .unwrap();
    let sql = "ALTER TABLE t REPLACE COLUMNS (id BIGINT, v INT DEFAULT 4)";
    let e = run(&s, sql).expect_err(sql);
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_DEFAULT_VALUE.WITHOUT_SUGGESTION",
        "{e}"
    );
    assert_eq!(e.sql_state(), Some("0A000"), "{e}");
}

/// Appends a commit that carries the log's last `metaData` with `from` replaced by `to` (what
/// another writer's `ALTER COLUMN .. SET DEFAULT` leaves), behind the session's catalog entry.
fn rewrite_default(dir: &Path, from: &str, to: &str) {
    let commits = log(dir);
    let meta = commits
        .iter()
        .rev()
        .find_map(|c| c.iter().find(|a| a.get("metaData").is_some()))
        .expect("a metaData action")
        .clone();
    let text = serde_json::to_string(&meta).unwrap().replace(from, to);
    let next = commits.len();
    std::fs::write(
        dir.join("_delta_log").join(format!("{next:020}.json")),
        format!("{text}\n"),
    )
    .unwrap();
}

#[test]
fn writes_take_the_defaults_the_log_has_now() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let path = dir.to_string_lossy().into_owned();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE t (id BIGINT, v INT DEFAULT 5) USING delta \
             TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported') LOCATION '{path}'"
        ),
    )
    .unwrap();
    let v = |id: i64| {
        rows_of(&run(&s, &format!("SELECT v FROM t WHERE id = {id}")).unwrap())[0][0].clone()
    };
    run(&s, "INSERT INTO t (id) VALUES (1)").unwrap();
    assert_eq!(v(1), serde_json::json!(5));
    // Another writer sets the default to 9: the entry still says 5.
    rewrite_default(
        &dir,
        "\\\"CURRENT_DEFAULT\\\":\\\"5\\\"",
        "\\\"CURRENT_DEFAULT\\\":\\\"9\\\"",
    );
    run(&s, "INSERT INTO t (id) VALUES (2)").unwrap();
    assert_eq!(v(2), serde_json::json!(9), "INSERT");
    // By path, which has no entry at all.
    run(&s, &format!("INSERT INTO delta.`{path}` (id) VALUES (3)")).unwrap();
    assert_eq!(v(3), serde_json::json!(9), "INSERT by path");
    run(
        &s,
        &format!("UPDATE delta.`{path}` SET v = DEFAULT WHERE id = 1"),
    )
    .unwrap();
    assert_eq!(v(1), serde_json::json!(9), "UPDATE by path");
    run(
        &s,
        &format!(
            "MERGE INTO delta.`{path}` t USING (SELECT 4 AS id) s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"
        ),
    )
    .unwrap();
    assert_eq!(v(4), serde_json::json!(9), "MERGE by path");
}
