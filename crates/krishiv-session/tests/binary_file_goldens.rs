// SPDX-License-Identifier: Apache-2.0
//! Spark's `binaryFile` data source against real Spark 4.2.1 and 4.3.0 runs: every case of
//! `tests/fixtures/spark-<v>/binary-file.json` (generator and replay format:
//! `tests/scripts/gen_binary_file_goldens.py`) runs here through a session. `GAPS` lists the cases that need engine
//! work outside this source, each with its reason; they must still differ, so a fix shrinks the list.
#![expect(clippy::unwrap_used, reason = "test code")]
#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_schema::DataType as A;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::{DataFrame, Session};
use krishiv_types::DataType;
use serde_json::{Map, Value, json};

/// Cases that do not match Spark yet, with the reason: both releases unless the name is prefixed with one.
const GAPS: &[(&str, &str)] = &[
    (
        "4.3.0 archive: conf on, wholeFile=false",
        "Spark 4.3.0 archive reading is not implemented",
    ),
    (
        "4.3.0 archive: conf on, wholeFile invalid",
        "`wholeFile` belongs to Spark 4.3.0's archive reading",
    ),
    (
        "4.3.0 archive: conf off, wholeFile invalid",
        "`wholeFile` belongs to Spark 4.3.0's archive reading",
    ),
    (
        "same file twice",
        "file listing reads a path reached twice once; Spark reads it twice",
    ),
    (
        "directory and a file inside it",
        "file listing reads a path reached twice once; Spark reads it twice",
    ),
    (
        "glob path, no match",
        "PATH_NOT_FOUND of a glob loses the `/` before the pattern (file listing)",
    ),
    (
        "recursiveFileLookup invalid",
        "file listing reads any value but `true` as false; Spark refuses `yes`",
    ),
    (
        "nested non-partition dir under a partition, default",
        "file listing skips a non-partition directory below a partition directory",
    ),
    (
        "maxLength: length expression, not pushed",
        "`length + 0 <= 10` is not simplified to a pushable comparison, so no file is dropped before the check",
    ),
    (
        "unreadable file: content selected",
        "the I/O layer reports permission denied as a storage failure; Spark as FILE_NOT_EXIST",
    ),
    (
        "schema other case: count(*)",
        "the scan of count(*) projects a column here, which the upper-case schema cannot read; Spark projects none",
    ),
    (
        "_metadata: fields",
        "`_metadata.file_modification_time` keeps microseconds for every file format; Spark truncates to milliseconds",
    ),
    (
        "_metadata: filter on file_name, over-limit file excluded",
        "filters on `_metadata` do not drop files before the scan",
    ),
    (
        "_metadata: filter on file_size, over-limit file excluded",
        "filters on `_metadata` do not drop files before the scan",
    ),
    (
        "_metadata: not visible through a temporary view",
        "a temporary view over a file read shows its `_metadata` column",
    ),
];

/// Exceptions Spark raises without a condition: text of Spark's message, the class this engine gives, and text
/// this engine's message holds.
const CLASSLESS: &[(&str, &str, &str)] = &[
    (
        "requirement failed: Binary file data source expects dataSchema",
        "KRISHIV_UNSUPPORTED_FEATURE",
        "Binary file data source expects dataSchema: ",
    ),
    (
        "Illegal file pattern",
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
        "Illegal file pattern: error parsing regexp: Unclosed character class",
    ),
];

/// Cases over several files that all fail, where Spark does not pin which file the error names.
const ANY_FILE: &[&str] = &["schema other case: select *"];

fn fixture(version: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/spark-{version}/binary-file.json"
    ));
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

fn lay_out(tree: &Value, root: &Path) {
    use std::os::unix::fs::PermissionsExt;
    for f in tree["files"].as_array().unwrap() {
        let path = root.join(f["path"].as_str().unwrap());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let hex = f["hex"].as_str().unwrap();
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        fs::write(&path, bytes).unwrap();
        let at = SystemTime::UNIX_EPOCH + Duration::from_nanos(f["mtime_ns"].as_u64().unwrap());
        let times = fs::FileTimes::new().set_accessed(at).set_modified(at);
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_times(times)
            .unwrap();
        if f.get("mode").is_some() {
            fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
        }
    }
    for d in tree["dirs"].as_array().unwrap() {
        fs::create_dir_all(root.join(d.as_str().unwrap())).unwrap();
    }
}

/// Microseconds since the epoch as `YYYY-MM-DD HH:MM:SS.ffffff` in UTC.
fn utc(micros: i64) -> String {
    let (secs, frac) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
    let (days, t) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let (era, doe) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (day, month) = (
        doy - (153 * mp + 2) / 5 + 1,
        if mp < 10 { mp + 3 } else { mp - 9 },
    );
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{frac:06}",
        t / 3600,
        t / 60 % 60,
        t % 60
    )
}

fn hex(bytes: &[u8]) -> Value {
    json!({"hex": bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()})
}

fn cell(c: &dyn Array, i: usize, root: &str) -> Value {
    if c.is_null(i) || c.data_type() == &A::Null {
        return Value::Null;
    }
    let text = |s: &str| Value::from(s.replace(root, "<root>"));
    match c.data_type() {
        A::Boolean => Value::from(c.as_boolean().value(i)),
        A::Int32 => Value::from(c.as_primitive::<Int32Type>().value(i)),
        A::Int64 => Value::from(c.as_primitive::<Int64Type>().value(i)),
        A::Timestamp(..) => Value::from(utc(c.as_primitive::<TimestampMicrosecondType>().value(i))),
        A::Utf8 => text(c.as_string::<i32>().value(i)),
        A::LargeUtf8 => text(c.as_string::<i64>().value(i)),
        A::Utf8View => text(c.as_string_view().value(i)),
        A::Binary => hex(c.as_binary::<i32>().value(i)),
        A::LargeBinary => hex(c.as_binary::<i64>().value(i)),
        A::BinaryView => hex(c.as_binary_view().value(i)),
        A::Struct(fields) => {
            let s = c.as_struct();
            let mut out = Map::new();
            for (f, col) in fields.iter().zip(s.columns()) {
                out.insert(f.name().clone(), cell(col.as_ref(), i, root));
            }
            Value::Object(out)
        }
        other => json!({"unrendered": other.to_string()}),
    }
}

fn run(
    case: &Value,
    base: &Value,
    profile: SparkProfile,
    root: &str,
    warehouse: &Path,
) -> Result<Value, KrishivError> {
    let s = Session::builder()
        .profile(profile)
        .config("spark.sql.warehouse.dir", warehouse.to_str().unwrap())
        .build()?;
    let conf = case.get("conf").and_then(Value::as_object);
    for (k, v) in base
        .as_object()
        .into_iter()
        .chain(conf)
        .flat_map(|m| m.iter())
    {
        s.conf().set(k, v.as_str().unwrap())?;
    }
    let real = |t: &str| t.replace("<root>", root);
    if let Some(path) = case.get("write") {
        let df = block_on(s.sql("SELECT id FROM range(1)"))?;
        block_on(
            df.write()
                .format("binaryFile")
                .save(&real(path.as_str().unwrap())),
        )?;
        return Ok(json!({"schema": [], "rows": []}));
    }
    if let Some(read) = case.get("read") {
        let mut reader = s.read();
        for (k, v) in read["options"].as_object().unwrap() {
            reader = reader.option(k, &real(v.as_str().unwrap()));
        }
        if let Some(ddl) = read.get("schema") {
            reader = reader.schema_ddl(ddl.as_str().unwrap())?;
        }
        let paths: Vec<String> = read["paths"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| real(p.as_str().unwrap()))
            .collect();
        let df: DataFrame = reader.format("binaryFile").load(paths);
        block_on(df.schema())?;
        block_on(df.create_or_replace_temp_view("t"))?;
    }
    for stmt in case
        .get("setup")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        block_on(async { s.sql(&real(stmt.as_str().unwrap())).await?.collect().await })?;
    }
    let df = block_on(s.sql(&real(case["sql"].as_str().unwrap())))?;
    let arrow = block_on(df.schema())?;
    let mut schema = Vec::new();
    for f in arrow.fields() {
        let t = DataType::from_arrow_field(f)?;
        schema.push(
            json!({"name": f.name(), "type": t.simple_string(), "nullable": f.is_nullable()}),
        );
    }
    let mut rows = Vec::new();
    for b in block_on(df.collect())? {
        for i in 0..b.num_rows() {
            rows.push(Value::from(
                b.columns()
                    .iter()
                    .map(|c| cell(c.as_ref(), i, root))
                    .collect::<Vec<_>>(),
            ));
        }
    }
    Ok(json!({"schema": schema, "rows": rows}))
}

/// Why `got` is not the outcome `case` records, or `None` when it is.
#[expect(
    clippy::unwrap_in_result,
    reason = "test code over a committed fixture"
)]
fn differs(case: &Value, got: &Result<Value, KrishivError>, root: &str) -> Option<String> {
    let any_file = ANY_FILE.contains(&case["name"].as_str().unwrap());
    match (case.get("ok"), case.get("error"), got) {
        (Some(want), _, Ok(got)) => (want != got).then(|| format!("want {want}\n    got  {got}")),
        (Some(want), _, Err(e)) => Some(format!("want {want}\n    got  error {e}")),
        (None, Some(want), Ok(got)) => Some(format!("want error {want}\n    got  {got}")),
        (None, Some(want), Err(e)) => {
            let rooted = |t: &str| t.replace(root, "<root>");
            let chain = want["chain"].as_array().unwrap();
            let got_chain: Vec<&KrishivError> = std::iter::once(e).chain(e.causes()).collect();
            let show = || {
                let ours: Vec<String> = got_chain
                    .iter()
                    .map(|c| rooted(&format!("{} {c}", c.error_class().name())))
                    .collect();
                format!("want error {want}\n    got  {ours:?}")
            };
            if chain[0].get("condition").is_none() {
                let message = chain[0]["message"].as_str().unwrap();
                let ok = CLASSLESS.iter().any(|(spark, class, text)| {
                    message.contains(spark)
                        && e.error_class().name() == *class
                        && e.to_string().contains(text)
                });
                return (!ok).then(show);
            }
            if got_chain.len() < chain.len() {
                return Some(show());
            }
            for (w, g) in chain.iter().zip(&got_chain) {
                let Some(condition) = w.get("condition") else {
                    continue;
                };
                if condition != g.error_class().name() || w["sqlstate"].as_str() != g.sql_state() {
                    return Some(show());
                }
                // Spark's parameters, where this engine has one of that name.
                for (k, v) in g.message_parameters() {
                    let Some(spark) = w["parameters"].get(k) else {
                        continue;
                    };
                    if any_file && *k == "path" {
                        continue;
                    }
                    if spark.as_str() != Some(rooted(v).as_str()) {
                        return Some(show());
                    }
                }
            }
            None
        }
        (None, None, _) => Some("a case without ok or error".to_owned()),
    }
}

#[test]
fn binary_file_matches_spark() {
    let mut failures = Vec::new();
    let mut fixed = Vec::new();
    let mut ran = 0;
    for (version, profile) in [("4.2.1", SparkProfile::V4_2), ("4.3.0", SparkProfile::V4_3)] {
        let fixture = fixture(version);
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let warehouse = tempfile::tempdir().unwrap();
        lay_out(&fixture["tree"], &root);
        // Root opens a mode-000 file, so the cases over one say nothing.
        let is_root = fs::File::open(root.join("locked/locked.bin")).is_ok();
        let root = root.to_str().unwrap();
        for (n, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let name = case["name"].as_str().unwrap();
            if is_root && name.starts_with("unreadable file") {
                continue;
            }
            let warehouse = warehouse.path().join(n.to_string());
            let got = run(
                case,
                &fixture["tree"]["base_conf"],
                profile,
                root,
                &warehouse,
            );
            let tagged = format!("{version} {name}");
            let gap = GAPS.iter().any(|(g, _)| *g == name || *g == tagged);
            match (differs(case, &got, root), gap) {
                (Some(why), false) => failures.push(format!("{tagged}\n    {why}")),
                (None, true) => fixed.push(tagged),
                _ => {}
            }
            ran += 1;
        }
    }
    assert!(ran >= 390, "only {ran} cases ran");
    assert!(
        failures.is_empty(),
        "{} of {ran} cases differ from Spark:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(
        fixed.is_empty(),
        "now matching Spark, remove from GAPS: {fixed:#?}"
    );
}
