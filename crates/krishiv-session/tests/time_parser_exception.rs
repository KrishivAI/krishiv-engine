// SPDX-License-Identifier: Apache-2.0
//! JSON and CSV file reads under `spark.sql.legacy.timeParserPolicy = EXCEPTION`, against Spark
//! 3.5.7, 4.0.0, 4.2.1 and 4.3.0 runs of `tests/scripts/probe_time_parser_exception.scala` (all four
//! gave the same results): a `DATE`, `TIMESTAMP` or `TIMESTAMP_NTZ` text the new parser refuses
//! fails the query with `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER` when the
//! legacy `FastDateFormat` reads it, after the fallback found nothing; with no pattern named the
//! check is against Spark's default patterns (`yyyy-MM-dd`, `yyyy-MM-dd HH:mm:ss`), and an unnamed
//! `timestampNTZFormat` is not checked. The parse mode does not catch it. EXCEPTION is the 3.5
//! profile's default; the 4.x profiles default to CORRECTED, which reads such texts as NULL.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

/// What a read gives: the value as a string, or the error's `datetime` text.
#[derive(Debug, PartialEq, Eq)]
enum Want {
    Value(Option<String>),
    Upgrade(String),
}

#[expect(non_snake_case, reason = "reads as the variant it builds")]
fn Value(v: Option<&str>) -> Want {
    Want::Value(v.map(str::to_owned))
}

#[expect(non_snake_case, reason = "reads as the variant it builds")]
fn Upgrade(text: &str) -> Want {
    Want::Upgrade(text.to_owned())
}

const SEC61: &str = "2020-01-01 10:00:61.000000";
const DAY32: &str = "32/01/2020";
const MICROS: &str = "yyyy-MM-dd HH:mm:ss.SSSSSS";
const DMY: &str = "dd/MM/yyyy";

fn session(profile: SparkProfile, policy: Option<&str>) -> Session {
    let s = Session::builder().profile(profile).build().unwrap();
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    if let Some(p) = policy {
        block_on(s.sql(&format!("SET spark.sql.legacy.timeParserPolicy = {p}"))).unwrap();
    }
    s
}

/// Reads `text` as one record of column `t` of `typ` in `format` with `options`.
fn read(
    s: &Session,
    dir: &std::path::Path,
    format: &str,
    typ: &str,
    text: &str,
    options: &[(&str, &str)],
) -> Want {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let file = dir.join(format!("{n}.{format}"));
    let line = if format == "json" {
        format!("{{\"t\":\"{text}\"}}\n")
    } else {
        format!("{text}\n")
    };
    std::fs::write(&file, line).unwrap();
    let mut reader = s
        .read()
        .format(format)
        .schema_ddl(&format!("t {typ}"))
        .unwrap();
    for (k, v) in options {
        reader = reader.option(k, v);
    }
    let at = format!("{format} {typ} {text:?} {options:?}");
    let df = reader.load([file.to_str().unwrap()]);
    block_on(df.create_or_replace_temp_view("v")).unwrap_or_else(|e| panic!("{at}: {e}"));
    let df =
        block_on(s.sql("SELECT CAST(t AS STRING) FROM v")).unwrap_or_else(|e| panic!("{at}: {e}"));
    match block_on(df.collect()) {
        Ok(batches) => {
            let col = batches[0].column(0);
            let got = (!col.is_null(0)).then(|| col.as_string_view().value(0).to_owned());
            Want::Value(got)
        }
        Err(e) => {
            let msg = e.to_string();
            assert!(
                msg.contains("INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER"),
                "{at}: {msg}"
            );
            assert!(
                msg.contains("\"spark.sql.legacy.timeParserPolicy\""),
                "{at}: {msg}"
            );
            let start = msg.find("Fail to parse '").map(|i| i + 15).unwrap();
            let end = start + msg[start..].find("' in the new parser").unwrap();
            Want::Upgrade(msg[start..end].to_owned())
        }
    }
}

/// Named patterns, with and without the fallback (Spark 4.3.0 part 1 of the probe).
#[test]
fn a_named_pattern_fails_on_a_text_only_the_legacy_parser_reads() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(SparkProfile::V4_3, Some("EXCEPTION"));
    for format in ["json", "csv"] {
        for (typ, opt) in [
            ("timestamp", "timestampFormat"),
            ("date", "dateFormat"),
            ("timestamp_ntz", "timestampNTZFormat"),
        ] {
            for (pattern, text) in [(MICROS, SEC61), (DMY, DAY32)] {
                for fallback in [None, Some("true")] {
                    let mut options = vec![(opt, pattern)];
                    if let Some(f) = fallback {
                        options.push(("enableDateTimeParsingFallback", f));
                    }
                    let got = read(&s, dir.path(), format, typ, text, &options);
                    // The fallback reads the date before the time of day.
                    let want = if typ == "date" && text == SEC61 && fallback.is_some() {
                        Value(Some("2020-01-01"))
                    } else {
                        Upgrade(text)
                    };
                    assert_eq!(got, want, "{format} {typ} {pattern} {fallback:?}");
                }
            }
        }
        // A text the new parser reads, and one neither reads.
        let fmt = [("timestampFormat", MICROS)];
        assert_eq!(
            read(
                &s,
                dir.path(),
                format,
                "timestamp",
                "2020-01-01 10:00:00.000000",
                &fmt
            ),
            Value(Some("2020-01-01 10:00:00"))
        );
        assert_eq!(
            read(&s, dir.path(), format, "timestamp", "abc", &fmt),
            Value(None)
        );
        // The parse mode does not catch it.
        for mode in ["DROPMALFORMED", "FAILFAST", "PERMISSIVE"] {
            let options = [("timestampFormat", DMY), ("mode", mode)];
            assert_eq!(
                read(&s, dir.path(), format, "timestamp", DAY32, &options),
                Upgrade(DAY32),
                "{format} {mode}"
            );
        }
    }
}

/// No pattern named (part 2 of the probe): the default patterns decide.
#[test]
fn no_pattern_checks_against_the_default_patterns() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(SparkProfile::V4_3, Some("EXCEPTION"));
    // (text, timestamp, date, timestamp_ntz)
    let cases: [(&str, Want, Want, Want); 9] = [
        (
            SEC61,
            Upgrade(SEC61),
            Value(Some("2020-01-01")),
            Value(None),
        ),
        (
            "2020-01-01 10:00:61",
            Upgrade("2020-01-01 10:00:61"),
            Value(Some("2020-01-01")),
            Value(None),
        ),
        (DAY32, Value(None), Value(None), Value(None)),
        (
            "2020-01-32",
            Value(None),
            Upgrade("2020-01-32"),
            Value(None),
        ),
        (
            "2020-02-30",
            Value(None),
            Upgrade("2020-02-30"),
            Value(None),
        ),
        (
            "2020-01-01T10:00:00.000+00:00",
            Value(Some("2020-01-01 10:00:00")),
            Value(Some("2020-01-01")),
            Value(None),
        ),
        ("abc", Value(None), Value(None), Value(None)),
        (
            "2020-1-1 1:2:3",
            Value(Some("2020-01-01 01:02:03")),
            Value(Some("2020-01-01")),
            Value(Some("2020-01-01 01:02:03")),
        ),
        (
            "2020-01-01 25:00:00",
            Upgrade("2020-01-01 25:00:00"),
            Value(Some("2020-01-01")),
            Value(None),
        ),
    ];
    for format in ["json", "csv"] {
        for (text, ts, date, ntz) in &cases {
            for (typ, want) in [("timestamp", ts), ("date", date), ("timestamp_ntz", ntz)] {
                let got = read(&s, dir.path(), format, typ, text, &[]);
                assert_eq!(&got, want, "{format} {typ} {text}");
            }
        }
        // A whole number is no date in CSV (JSON reads it as a day count since the epoch).
        assert_eq!(read(&s, dir.path(), "csv", "date", "1", &[]), Value(None));
        assert_eq!(
            read(&s, dir.path(), format, "timestamp", "1", &[]),
            Value(None)
        );
    }
}

/// EXCEPTION is the 3.5 profile's default; 4.x reads the same text as NULL (CORRECTED).
#[test]
fn the_profile_default_decides() {
    let dir = tempfile::tempdir().unwrap();
    let opts = [("timestampFormat", DMY)];
    let v35 = session(SparkProfile::V3_5, None);
    assert_eq!(
        read(&v35, dir.path(), "json", "timestamp", DAY32, &opts),
        Upgrade(DAY32)
    );
    assert_eq!(
        read(&v35, dir.path(), "csv", "date", "2020-02-30", &[]),
        Upgrade("2020-02-30")
    );
    for profile in [SparkProfile::V4_0, SparkProfile::V4_2, SparkProfile::V4_3] {
        let s = session(profile, None);
        assert_eq!(
            read(&s, dir.path(), "json", "timestamp", DAY32, &opts),
            Value(None)
        );
        assert_eq!(
            read(&s, dir.path(), "csv", "date", "2020-02-30", &[]),
            Value(None)
        );
    }
    let corrected = session(SparkProfile::V3_5, Some("CORRECTED"));
    assert_eq!(
        read(&corrected, dir.path(), "json", "timestamp", DAY32, &opts),
        Value(None)
    );
}

/// Inference never fails (Spark's `allCatch`): the column stays a string.
#[test]
fn inference_is_not_checked() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(SparkProfile::V4_3, Some("EXCEPTION"));
    let file = dir.path().join("infer.csv");
    std::fs::write(&file, format!("{SEC61}\n{DAY32}\n")).unwrap();
    let df = s
        .read()
        .format("csv")
        .option("inferSchema", "true")
        .option("timestampFormat", DMY)
        .load([file.to_str().unwrap()]);
    let batches = block_on(df.collect()).unwrap();
    let mut got = Vec::new();
    for b in &batches {
        assert_eq!(b.column(0).data_type(), &arrow_schema::DataType::Utf8View);
        let col = b.column(0).as_string_view();
        got.extend(col.iter().map(|v| v.map(str::to_owned)));
    }
    assert_eq!(got, [Some(SEC61.to_owned()), Some(DAY32.to_owned())]);
}

/// `from_json`, `from_csv` and `from_xml` raise it too, with and without a pattern, in every mode
/// (Spark 4.2.1 run of `tests/scripts/probe_time_parser_exception_2.scala`; 3.5.7 agrees on
/// `from_json` and `from_csv`). XML's default date read is strict (`yyyy-MM-dd`), so a text the
/// lenient grammar reads a prefix of raises there and reads as a date in JSON and CSV.
#[test]
fn the_text_functions_follow_the_policy() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let fixture =
        include_str!("../../../tests/fixtures/time-parser-exception/functions-spark-4.2.1.tsv");
    let mut failures = Vec::new();
    for line in fixture.lines().filter(|l| !l.starts_with('#')) {
        let (call, want) = line.split_once('\t').unwrap();
        let got = function_value(&s, &format!("SELECT CAST({call}.t AS STRING)"));
        if got != want {
            failures.push(format!("{call}: got {got}, want {want}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A nested `DATE` raises it, a map value does not (its map is NULL); a corrupt-record column
/// does not catch it; schema inference never raises it (Spark 4.2.1 run).
#[test]
fn nesting_decides_where_the_text_functions_raise() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let dmy = "map('dateFormat', 'dd/MM/yyyy')";
    let cases = [
        (
            format!(r#"SELECT CAST(from_json('{{"t":["32/01/2020"]}}', 't array<date>', {dmy}) AS STRING)"#),
            "UPGRADE 32/01/2020",
        ),
        (
            format!(r#"SELECT CAST(from_json('["32/01/2020"]', 'array<date>', {dmy}) AS STRING)"#),
            "UPGRADE 32/01/2020",
        ),
        (
            format!(r#"SELECT CAST(from_json('{{"a":"32/01/2020"}}', 'map<string,date>', {dmy}) AS STRING)"#),
            "NULL",
        ),
        // Spark 4.3.0 and 3.5.7 runs (`probe_time_parser_exception_3.scala`): FAILFAST reads the map
        // as a malformed record.
        (
            r#"SELECT CAST(from_json('{"a":"32/01/2020"}', 'map<string,date>', map('dateFormat', 'dd/MM/yyyy', 'mode', 'FAILFAST')) AS STRING)"#
                .to_owned(),
            "MALFORMED",
        ),
        (
            r#"SELECT concat_ws(',', CAST(r.m IS NULL AS STRING), CAST(r.x AS STRING)) FROM (SELECT from_json('{"m":{"a":"32/01/2020"},"x":1}', 'm map<string,date>, x int', map('dateFormat', 'dd/MM/yyyy')) AS r)"#
                .to_owned(),
            "true,1",
        ),
        (
            format!(
                r#"SELECT CAST(from_json('{{"t":"32/01/2020"}}', 't date, _corrupt_record string', {dmy}) AS STRING)"#
            ),
            "UPGRADE 32/01/2020",
        ),
        (
            r#"SELECT schema_of_json('{"t":"32/01/2020"}', map('timestampFormat', 'dd/MM/yyyy', 'inferTimestamp', 'true'))"#
                .to_owned(),
            "STRUCT<t: STRING>",
        ),
        (
            "SELECT schema_of_csv('32/01/2020', map('timestampFormat', 'dd/MM/yyyy', 'inferTimestamp', 'true'))"
                .to_owned(),
            "STRUCT<_c0: STRING>",
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(function_value(&s, &sql), want, "{sql}");
    }
    // CORRECTED (the 4.x default) reads the same texts as NULL.
    let corrected = session(SparkProfile::V4_2, None);
    assert_eq!(
        function_value(
            &corrected,
            &format!(
                r#"SELECT CAST(from_json('{{"t":"32/01/2020"}}', 't date', {dmy}).t AS STRING)"#
            )
        ),
        "NULL"
    );
}

/// The one value of `sql` as text: the string, `NULL`, `UPGRADE <text>` or `MALFORMED`.
fn function_value(s: &Session, sql: &str) -> String {
    let result = block_on(async { s.sql(sql).await?.collect().await });
    match result {
        Ok(batches) => {
            let col = batches[0].column(0);
            if col.is_null(0) {
                "NULL".to_owned()
            } else if let Some(v) = col.as_string_view_opt() {
                v.value(0).to_owned()
            } else {
                col.as_string::<i32>().value(0).to_owned()
            }
        }
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("MALFORMED_RECORD_IN_PARSING") {
                return "MALFORMED".to_owned();
            }
            assert!(
                msg.contains("INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER"),
                "{sql}: {msg}"
            );
            let start = msg.find("Fail to parse '").map(|i| i + 15).unwrap();
            let end = start + msg[start..].find("' in the new parser").unwrap();
            format!("UPGRADE {}", &msg[start..end])
        }
    }
}

/// A JSON file read: a map value only the legacy parser reads is no upgrade error; the map is NULL
/// and the record malformed (`JacksonParser.convertMap` catches it), in a map at any depth. Spark
/// 4.3.0 and 3.5.7 runs of `tests/scripts/probe_time_parser_exception_3.scala`.
#[test]
fn a_json_file_map_value_makes_the_record_malformed() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        (
            "map",
            r#"{"m":{"a":"32/01/2020","b":"01/02/2020"},"x":1}"#,
            "m map<string,date>",
            "m",
        ),
        (
            "arraymap",
            r#"{"m":[{"a":"32/01/2020"}],"x":1}"#,
            "m array<map<string,date>>",
            "m",
        ),
        (
            "structmap",
            r#"{"m":{"s":{"a":"32/01/2020"}},"x":1}"#,
            "m struct<s: map<string,date>>",
            "m.s",
        ),
    ];
    // The column Spark reads as NULL; the rest of the record is kept.
    for (name, line, column, null_part) in cases {
        for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
            let file = dir.path().join(format!("{name}-{mode}.json"));
            std::fs::write(&file, format!("{line}\n")).unwrap();
            let df = s
                .read()
                .format("json")
                .schema_ddl(&format!("{column}, x int, _corrupt_record string"))
                .unwrap()
                .option("dateFormat", "dd/MM/yyyy")
                .option("mode", mode)
                .load([file.to_str().unwrap()]);
            block_on(df.create_or_replace_temp_view("v")).unwrap();
            let got = block_on(async {
                s.sql(&format!(
                    "SELECT {null_part} IS NULL AND m IS NOT NULL OR '{null_part}' = 'm' AND m IS NULL, x, _corrupt_record FROM v"
                ))
                    .await?
                    .collect()
                    .await
            });
            let at = format!("{name} {mode}");
            match mode {
                "PERMISSIVE" => {
                    let batches = got.unwrap_or_else(|e| panic!("{at}: {e}"));
                    let b = &batches[0];
                    assert_eq!(b.num_rows(), 1, "{at}");
                    assert!(
                        b.column(0).as_boolean().value(0),
                        "{at}: {null_part} is not NULL"
                    );
                    assert_eq!(
                        b.column(1)
                            .as_primitive::<arrow_array::types::Int32Type>()
                            .value(0),
                        1,
                        "{at}"
                    );
                    assert_eq!(b.column(2).as_string_view().value(0), line, "{at}");
                }
                "DROPMALFORMED" => {
                    let batches = got.unwrap_or_else(|e| panic!("{at}: {e}"));
                    let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
                    assert_eq!(rows, 0, "{at}");
                }
                _ => {
                    let msg = got
                        .err()
                        .unwrap_or_else(|| panic!("{at}: no error"))
                        .to_string();
                    // Spark 4.x wraps the malformed record in the file's read error.
                    assert!(msg.contains("FAILED_READ_FILE.NO_HINT"), "{at}: {msg}");
                    assert!(!msg.contains("PARSE_DATETIME_BY_NEW_PARSER"), "{at}: {msg}");
                }
            }
        }
    }
}

/// A session of the 4.3 profile under EXCEPTION with the nanosecond types on.
fn nanos_session() -> Session {
    let s = session(SparkProfile::V4_3, Some("EXCEPTION"));
    block_on(s.sql("SET spark.sql.timestampNanosTypes.enabled = true")).unwrap();
    s
}

/// Nanosecond timestamps (Spark 4.3's `parseNanos` and `parseWithoutTimeZoneNanos` run
/// `checkParsedDiff` too): JSON and CSV file reads of `t <type>, x int`, against the Spark 4.3.0
/// run of `tests/scripts/probe_time_parser_exception_4.scala`. The patterns checked are those of
/// the microsecond types (an unnamed `timestampNTZFormat` is not checked); the fallback option
/// changes nothing, and the parse mode does not catch it.
#[test]
fn nanosecond_timestamps_are_checked_alike() {
    let dir = tempfile::tempdir().unwrap();
    let s = nanos_session();
    let fixture = include_str!(
        "../../../tests/fixtures/time-parser-exception/nanos-file-reads-spark-4.3.0.tsv"
    );
    let mut failures = Vec::new();
    for (n, line) in fixture.lines().filter(|l| !l.starts_with('#')).enumerate() {
        let f: Vec<&str> = line.split('\t').collect();
        let [format, typ, pattern, fallback, text, want] = f[..] else {
            panic!("{line}");
        };
        let opt = if typ.starts_with("timestamp_ntz") {
            "timestampNTZFormat"
        } else {
            "timestampFormat"
        };
        let mut options = Vec::new();
        if pattern != "none" {
            options.push((opt, pattern));
        }
        if fallback == "true" {
            options.push(("enableDateTimeParsingFallback", "true"));
        }
        let got = read_with_x(&s, dir.path(), n, format, typ, text, &options);
        if got != want {
            failures.push(format!("{line}: got {got}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    for mode in ["PERMISSIVE", "FAILFAST", "DROPMALFORMED"] {
        for (format, typ, opt) in [
            ("json", "timestamp_ltz(9)", "timestampFormat"),
            ("csv", "timestamp_ntz(9)", "timestampNTZFormat"),
        ] {
            let typ = format!("{typ}, x int, _corrupt_record string");
            let got = read_with_x(
                &s,
                dir.path(),
                1000,
                format,
                &typ,
                DAY32,
                &[(opt, DMY), ("mode", mode)],
            );
            assert_eq!(got, "UPGRADE", "{format} {mode}");
        }
    }
}

/// `t` of one record `t`, `x` = 1 read as `t <typ>, x int`: the value, `NULL` or `UPGRADE` (the
/// error, about `text`).
fn read_with_x(
    s: &Session,
    dir: &std::path::Path,
    n: usize,
    format: &str,
    typ: &str,
    text: &str,
    options: &[(&str, &str)],
) -> String {
    let file = dir.join(format!("nanos-{n}-{}.{format}", options.len()));
    let line = if format == "json" {
        format!("{{\"t\":\"{text}\",\"x\":1}}\n")
    } else {
        format!("{text},1\n")
    };
    std::fs::write(&file, line).unwrap();
    let ddl = if typ.contains(", x int") {
        format!("t {typ}")
    } else {
        format!("t {typ}, x int")
    };
    let mut reader = s.read().format(format).schema_ddl(&ddl).unwrap();
    for (k, v) in options {
        reader = reader.option(k, v);
    }
    let df = reader.load([file.to_str().unwrap()]);
    block_on(df.create_or_replace_temp_view("v")).unwrap();
    match function_value(s, "SELECT CAST(t AS STRING) FROM v").as_str() {
        "NULL" => "NULL".to_owned(),
        v if v.starts_with("UPGRADE ") => {
            assert_eq!(&v[8..], text);
            "UPGRADE".to_owned()
        }
        v => v.to_owned(),
    }
}

/// `from_json` and `from_csv` of nanosecond timestamps (Spark 4.3.0 run of
/// `tests/scripts/probe_time_parser_exception_4.scala`); a map value's error makes the map NULL.
/// `from_xml` is [`from_xml_reads_nanosecond_timestamps`].
#[test]
fn the_text_functions_check_nanosecond_timestamps() {
    let s = nanos_session();
    let dmy = |opt: &str| format!("map('{opt}', 'dd/MM/yyyy')");
    let ts = dmy("timestampFormat");
    let ntz = dmy("timestampNTZFormat");
    let cases = [
        (
            format!(r#"from_json('{{"t":"32/01/2020"}}', 't timestamp_ltz(9)', {ts}).t"#),
            "UPGRADE 32/01/2020",
        ),
        (
            format!(r#"from_json('{{"t":"32/01/2020"}}', 't timestamp_ntz(9)', {ntz}).t"#),
            "UPGRADE 32/01/2020",
        ),
        (
            r#"from_json('{"t":"2020-01-01 10:00:61"}', 't timestamp_ltz(9)').t"#.to_owned(),
            "UPGRADE 2020-01-01 10:00:61",
        ),
        (
            r#"from_json('{"t":"2020-01-01 10:00:61"}', 't timestamp_ntz(9)').t"#.to_owned(),
            "NULL",
        ),
        (
            r#"from_json('{"t":"32/01/2020","x":1}', 't timestamp_ltz(9), x int', map('timestampFormat', 'dd/MM/yyyy', 'mode', 'PERMISSIVE'))"#
            .to_owned(),
            "UPGRADE 32/01/2020",
        ),
        (
            format!("from_csv('32/01/2020', 't timestamp_ltz(9)', {ts}).t"),
            "UPGRADE 32/01/2020",
        ),
        (
            format!("from_csv('32/01/2020', 't timestamp_ntz(9)', {ntz}).t"),
            "UPGRADE 32/01/2020",
        ),
        (
            "from_csv('2020-01-01 10:00:61', 't timestamp_ltz(9)').t".to_owned(),
            "UPGRADE 2020-01-01 10:00:61",
        ),
        (
            format!(
                r#"concat_ws(',', CAST(from_json('{{"m":{{"a":"32/01/2020"}},"x":1}}', 'm map<string,timestamp_ltz(9)>, x int', {ts}).m IS NULL AS STRING), CAST(from_json('{{"m":{{"a":"32/01/2020"}},"x":1}}', 'm map<string,timestamp_ltz(9)>, x int', {ts}).x AS STRING))"#
            ),
            "true,1",
        ),
    ];
    let mut failures = Vec::new();
    for (call, want) in cases {
        let got = function_value(&s, &format!("SELECT CAST({call} AS STRING)"));
        if got != want {
            failures.push(format!("{call}: got {got}, want {want}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `from_xml` of nanosecond timestamps under EXCEPTION and CORRECTED (Spark 4.3.0 run of
/// `tests/scripts/probe_time_parser_exception_6.scala`): the precision cuts the fraction at any
/// depth, the patterns checked are those of the microsecond types (an unnamed
/// `timestampNTZFormat` is not checked), and the parse mode does not catch the upgrade error.
#[test]
fn from_xml_reads_nanosecond_timestamps() {
    let ts = "map('timestampFormat','dd/MM/yyyy')";
    let ntz = "map('timestampNTZFormat','dd/MM/yyyy')";
    // (call, EXCEPTION, CORRECTED)
    let cases: Vec<(String, &str, &str)> = vec![
        (format!("from_xml('<r><t>32/01/2020</t></r>','t timestamp_ltz(9)',{ts}).t"), "UPGRADE 32/01/2020", "NULL"),
        (format!("from_xml('<r><t>32/01/2020</t></r>','t timestamp_ntz(9)',{ntz}).t"), "UPGRADE 32/01/2020", "NULL"),
        ("from_xml('<r><t>2020-01-01 10:00:61</t></r>','t timestamp_ltz(9)').t".into(), "UPGRADE 2020-01-01 10:00:61", "NULL"),
        ("from_xml('<r><t>2020-01-01 10:00:61</t></r>','t timestamp_ntz(9)').t".into(), "NULL", "NULL"),
        ("from_xml('<r><t>abc</t></r>','t timestamp_ltz(9)').t".into(), "NULL", "NULL"),
        ("from_xml('<r><t>abc</t></r>','t timestamp_ntz(9)').t".into(), "NULL", "NULL"),
        ("from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ltz(9)').t".into(), "2020-01-01 10:00:00.123456789", "2020-01-01 10:00:00.123456789"),
        ("from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ntz(9)').t".into(), "2020-01-01 10:00:00.123456789", "2020-01-01 10:00:00.123456789"),
        ("from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ltz(7)').t".into(), "2020-01-01 10:00:00.1234567", "2020-01-01 10:00:00.1234567"),
        ("from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ntz(8)').t".into(), "2020-01-01 10:00:00.12345678", "2020-01-01 10:00:00.12345678"),
        ("from_xml('<r><t>2020-01-01T10:00:00.1234567+02:00</t></r>','t timestamp_ltz(9)').t".into(), "2020-01-01 08:00:00.1234567", "2020-01-01 08:00:00.1234567"),
        ("from_xml('<r><t>01/02/2020 10:11:12.123456789</t></r>','t timestamp_ltz(9)',map('timestampFormat','dd/MM/yyyy HH:mm:ss.SSSSSSSSS')).t".into(), "2020-02-01 10:11:12.123456789", "2020-02-01 10:11:12.123456789"),
        ("from_xml('<r><t>01/02/2020 10:11:12.123456789</t></r>','t timestamp_ntz(9)',map('timestampNTZFormat','dd/MM/yyyy HH:mm:ss.SSSSSSSSS')).t".into(), "2020-02-01 10:11:12.123456789", "2020-02-01 10:11:12.123456789"),
        (r#"from_xml('<r a="2020-01-01 10:00:00.5"><t>1</t></r>','_a timestamp_ltz(9), t int')"#.into(), "{2020-01-01 10:00:00.5, 1}", "{2020-01-01 10:00:00.5, 1}"),
        ("from_xml('<r><s><t>2020-01-01 10:00:00.987654321</t></s><t2>2020-01-02 00:00:00.1</t2><t2>2020-01-03</t2></r>','s struct<t: timestamp_ntz(7)>, t2 array<timestamp_ltz(9)>')".into(), "{{2020-01-01 10:00:00.9876543}, [2020-01-02 00:00:00.1, 2020-01-03 00:00:00]}", "{{2020-01-01 10:00:00.9876543}, [2020-01-02 00:00:00.1, 2020-01-03 00:00:00]}"),
        ("from_xml('<r><m><a>2020-01-01 10:00:00.5</a></m></r>','m map<string,timestamp_ntz(9)>')".into(), "{{a -> 2020-01-01 10:00:00.5}}", "{{a -> 2020-01-01 10:00:00.5}}"),
        ("from_xml('<r><t>abc</t><x>1</x></r>','t timestamp_ltz(9), x int')".into(), "{null, null}", "{null, null}"),
        ("from_xml('<r><t>32/01/2020</t><x>1</x></r>','t timestamp_ltz(9), x int',map('timestampFormat','dd/MM/yyyy','mode','PERMISSIVE'))".into(), "UPGRADE 32/01/2020", "{null, null}"),
        ("from_xml('<r><t>abc</t></r>','t timestamp_ltz(9)',map('mode','FAILFAST'))".into(), "MALFORMED", "MALFORMED"),
    ];
    let mut failures = Vec::new();
    for (policy, pick) in [("EXCEPTION", 0), ("CORRECTED", 1)] {
        let s = session(SparkProfile::V4_3, Some(policy));
        block_on(s.sql("SET spark.sql.timestampNanosTypes.enabled = true")).unwrap();
        for (call, exception, corrected) in &cases {
            let want = if pick == 0 { *exception } else { *corrected };
            let got = function_value(&s, &format!("SELECT CAST({call} AS STRING)"));
            if got != want {
                failures.push(format!("{policy} {call}: got {got}, want {want}"));
            }
        }
        let typ = function_value(
            &s,
            "SELECT typeof(from_xml('<r><t>1</t></r>','t timestamp_ltz(8), u timestamp_ntz(7)'))",
        );
        if typ != "struct<t:timestamp_ltz(8),u:timestamp_ntz(7)>" {
            failures.push(format!("{policy} typeof: got {typ}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A map value's upgrade error from inside a struct or list leaves Spark's parser inside that
/// value: the map ends at the value's closing brace and the converters above it read on from
/// there, so later members read NULL or another object's member of the same name. Spark 4.3.0 run
/// of `tests/scripts/probe_time_parser_exception_5.scala` (file reads and `from_json` agree; the
/// record is malformed, FAILFAST fails it).
#[test]
fn a_map_value_error_inside_a_struct_moves_the_parser() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let dir = tempfile::tempdir().unwrap();
    // Name, record, schema, its columns, and Spark's row cast to a string.
    let cases = [
        (
            "mapstruct",
            r#"{"m":{"a":{"d":"32/01/2020"}},"x":1}"#,
            "m map<string,struct<d: date>>, x int",
            "m, x",
            "{null, null}",
        ),
        (
            "mapstruct2",
            r#"{"m":{"a":{"d":"32/01/2020"},"b":{"d":"01/02/2020"}},"x":1}"#,
            "m map<string,struct<d: date>>, x int",
            "m, x",
            "{null, null}",
        ),
        (
            "mapstructmore",
            r#"{"m":{"a":{"d":"32/01/2020","e":5}},"x":1}"#,
            "m map<string,struct<d: date, e: int>>, x int",
            "m, x",
            "{null, null}",
        ),
        (
            "maparray",
            r#"{"m":{"a":["32/01/2020","01/02/2020"]},"x":1}"#,
            "m map<string,array<date>>, x int",
            "m, x",
            "{null, 1}",
        ),
        (
            "maparray1",
            r#"{"m":{"a":["32/01/2020"]},"x":1}"#,
            "m map<string,array<date>>, x int",
            "m, x",
            "{null, 1}",
        ),
        (
            "structmapstruct",
            r#"{"s":{"m":{"a":{"d":"32/01/2020"}},"y":2},"x":1}"#,
            "s struct<m: map<string,struct<d: date>>, y: int>, x int",
            "s, x",
            "{{null, null}, null}",
        ),
        (
            "mapkeyx",
            r#"{"m":{"a":{"d":"32/01/2020"},"x":7},"x":1}"#,
            "m map<string,struct<d: date>>, x int",
            "m, x",
            "{null, 7}",
        ),
        (
            "arraymapstruct",
            r#"{"m":[{"a":{"d":"32/01/2020"}}],"x":1}"#,
            "m array<map<string,struct<d: date>>>, x int",
            "m, x",
            "{null, null}",
        ),
        (
            "xfirst",
            r#"{"x":1,"m":{"a":{"d":"32/01/2020"}},"y":2}"#,
            "x int, m map<string,struct<d: date>>, y int",
            "x, m, y",
            "{1, null, null}",
        ),
        (
            "mapmapstruct",
            r#"{"m":{"a":{"b":{"d":"32/01/2020"}},"c":{"b":{"d":"01/02/2020"}}},"x":1}"#,
            "m map<string,map<string,struct<d: date>>>, x int",
            "m, x",
            "{null, null}",
        ),
    ];
    for (name, line, schema, columns, want) in cases {
        let fj = function_value(
            &s,
            &format!(
                "SELECT CAST(from_json('{line}', '{schema}', map('dateFormat', 'dd/MM/yyyy')) AS STRING)"
            ),
        );
        assert_eq!(fj, want, "from_json {name}");
        for mode in ["PERMISSIVE", "FAILFAST"] {
            let file = dir.path().join(format!("{name}-{mode}.json"));
            std::fs::write(&file, format!("{line}\n")).unwrap();
            let df = s
                .read()
                .format("json")
                .schema_ddl(&format!("{schema}, _corrupt_record string"))
                .unwrap()
                .option("dateFormat", "dd/MM/yyyy")
                .option("mode", mode)
                .load([file.to_str().unwrap()]);
            block_on(df.create_or_replace_temp_view("v")).unwrap();
            let sql = format!(
                "SELECT concat(CAST(struct({columns}) AS STRING), ' ', CAST(_corrupt_record IS NOT NULL AS STRING)) FROM v"
            );
            let at = format!("file {name} {mode}");
            if mode == "PERMISSIVE" {
                assert_eq!(function_value(&s, &sql), format!("{want} true"), "{at}");
            } else {
                let msg = block_on(async { s.sql(&sql).await?.collect().await })
                    .err()
                    .unwrap_or_else(|| panic!("{at}: no error"))
                    .to_string();
                assert!(msg.contains("FAILED_READ_FILE.NO_HINT"), "{at}: {msg}");
                assert!(!msg.contains("PARSE_DATETIME_BY_NEW_PARSER"), "{at}: {msg}");
            }
        }
    }
}

/// Under the Spark 3.5 profile (EXCEPTION is 3.5's default) the parser moves as in 4.x: Spark 3.5.7
/// run of `tests/scripts/probe_time_parser_exception_5.scala` gives the same rows as 4.3.0. Its
/// FAILFAST file read fails with `_LEGACY_ERROR_TEMP_2064`, which Krishiv does not map for any 3.5
/// file read: it gives 4.x's `FAILED_READ_FILE.NO_HINT`.
#[test]
fn a_map_value_error_moves_the_parser_under_spark_3_5() {
    let s = session(SparkProfile::V3_5, None);
    let dir = tempfile::tempdir().unwrap();
    let line = r#"{"m":{"a":{"d":"32/01/2020"},"x":7},"x":1}"#;
    let schema = "m map<string,struct<d: date>>, x int";
    let fj = function_value(
        &s,
        &format!(
            "SELECT CAST(from_json('{line}', '{schema}', map('dateFormat', 'dd/MM/yyyy')) AS STRING)"
        ),
    );
    assert_eq!(fj, "{null, 7}", "from_json mapkeyx");
    for mode in ["PERMISSIVE", "FAILFAST"] {
        let file = dir.path().join(format!("mapkeyx-{mode}.json"));
        std::fs::write(&file, format!("{line}\n")).unwrap();
        let df = s
            .read()
            .format("json")
            .schema_ddl(&format!("{schema}, _corrupt_record string"))
            .unwrap()
            .option("dateFormat", "dd/MM/yyyy")
            .option("mode", mode)
            .load([file.to_str().unwrap()]);
        block_on(df.create_or_replace_temp_view("v")).unwrap();
        let sql = "SELECT concat(CAST(struct(m, x) AS STRING), ' ', CAST(_corrupt_record IS NOT NULL AS STRING)) FROM v";
        if mode == "PERMISSIVE" {
            assert_eq!(function_value(&s, sql), "{null, 7} true", "file mapkeyx");
        } else {
            let msg = block_on(async { s.sql(sql).await?.collect().await })
                .err()
                .unwrap_or_else(|| panic!("file mapkeyx FAILFAST: no error"))
                .to_string();
            assert!(msg.contains("FAILED_READ_FILE.NO_HINT"), "{msg}");
            assert!(!msg.contains("PARSE_DATETIME_BY_NEW_PARSER"), "{msg}");
        }
    }
}

/// `from_json` (`fj`) and a file read of one record in `mode`: the row and whether the record is malformed, or the
/// error's class among those Spark gives here.
fn record_both(s: &Session, line: &str, schema: &str, mode: &str) -> [String; 2] {
    let run = |sql: &str| match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => function_value(s, sql),
        Err(e) => {
            let msg = e.to_string();
            [
                "PARSE_DATETIME_BY_NEW_PARSER",
                "FAILED_READ_FILE.NO_HINT",
                "MALFORMED_RECORD_IN_PARSING",
            ]
            .into_iter()
            .find(|c| msg.contains(c))
            .map_or(msg.clone(), str::to_owned)
        }
    };
    let fj = run(&format!(
        "SELECT CAST(from_json('{line}', '{schema}', map('dateFormat', 'dd/MM/yyyy', 'mode', '{mode}')) AS STRING)"
    ));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("r.json");
    std::fs::write(&file, format!("{line}\n")).unwrap();
    let df = s
        .read()
        .format("json")
        .schema_ddl(&schema.replace("i interval", "i string"))
        .unwrap()
        .option("dateFormat", "dd/MM/yyyy")
        .option("mode", mode)
        .load([file.to_str().unwrap()]);
    block_on(df.create_or_replace_temp_view("rec")).unwrap();
    [fj, run("SELECT CAST(struct(*) AS STRING) FROM rec")]
}

/// A struct or list read part way inside a map, a calendar interval beside a moved map, and a syntax error after the
/// value that raises: Spark converts a value before its parser reads on, so the upgrade error comes first. Spark
/// 3.5.7, 4.2.1 and 4.3.0 runs of `tests/scripts/probe_time_parser_exception_9.scala` agree (the file read's
/// FAILFAST class is 4.x's).
#[test]
fn a_value_part_way_and_a_syntax_error_after_the_value() {
    const UP: &str = "PARSE_DATETIME_BY_NEW_PARSER";
    let cases = [
        (
            r#"{"m":{"a":{"i":7,"d":"32/01/2020"}},"x":1}"#,
            "m map<string,struct<i: int, d: date>>, x int",
            ["{null, null}"; 2],
        ),
        (
            r#"{"m":{"a":[{"i":7,"d":"01/02/2020"},{"i":8,"d":"32/01/2020"}]},"x":1}"#,
            "m map<string,array<struct<i: int, d: date>>>, x int",
            ["{null, null}"; 2],
        ),
        (
            r#"{"i":"1 day","m":{"a":{"d":"32/01/2020"}}}"#,
            "i interval, m map<string,struct<d: date>>",
            ["{1 days, null}", "{1 day, null}"],
        ),
        (r#"{"d":"32/01/2020","x": }"#, "d date, x int", [UP; 2]),
        (r#"{"d":"32/01/2020","x":1"#, "d date, x int", [UP; 2]),
        (
            r#"{"s":{"d":"32/01/2020","x": }}"#,
            "s struct<d: date, x: int>",
            [UP; 2],
        ),
        (
            r#"{"m":{"a":"32/01/2020","b": }}"#,
            "m map<string,date>",
            ["{null}"; 2],
        ),
        (
            r#"{"x": ,"d":"32/01/2020"}"#,
            "x int, d date",
            ["{null, null}"; 2],
        ),
        (
            r#"{"x":nul,"d":"32/01/2020"}"#,
            "x int, d date",
            ["{null, null}"; 2],
        ),
        (r#"{"d":"32/01/2020"} zz"#, "d date", [UP; 2]),
        // A repeated root member: each value converts, not only the last.
        (r#"{"d":"32/01/2020","d":"01/02/2020"}"#, "d date", [UP; 2]),
        (r#"{"d":"01/02/2020","d":"32/01/2020"}"#, "d date", [UP; 2]),
        (
            r#"{"d":"32/01/2020","d":"01/02/2020","x": }"#,
            "d date, x int",
            [UP; 2],
        ),
        (
            r#"{"d":"01/02/2020","d":[1]}"#,
            "d date",
            ["{2020-02-01}"; 2],
        ),
        (
            r#"{"d":[1],"d":"01/02/2020"}"#,
            "d date",
            ["{2020-02-01}"; 2],
        ),
        (
            r#"{"m":{"a":{"d":"32/01/2020"},"x":3},"m":{"b":{"d":"01/02/2020"}},"x":1}"#,
            "m map<string,struct<d: date>>, x int",
            ["{null, 3}"; 2],
        ),
        // A top-level array cut by a syntax error: `from_json` into a struct reads no array.
        (
            r#"[{"d":"32/01/2020"},{"x": ]"#,
            "d date, x int",
            ["{null, null}", UP],
        ),
        (
            r#"[{"d":"01/02/2020"},{"d":"32/01/2020","x": ]"#,
            "d date, x int",
            ["{null, null}", UP],
        ),
        (
            r#"[1,{"d":"32/01/2020"},{"x": ]"#,
            "d date, x int",
            ["{null, null}"; 2],
        ),
    ];
    for profile in [SparkProfile::V3_5, SparkProfile::V4_3] {
        let s = session(profile, Some("EXCEPTION"));
        for (line, schema, want) in &cases {
            let got = record_both(&s, line, schema, "PERMISSIVE");
            assert_eq!(&got, want, "{profile:?} {line}");
            let malformed = ["MALFORMED_RECORD_IN_PARSING", "FAILED_READ_FILE.NO_HINT"];
            let fast: [&str; 2] =
                std::array::from_fn(|i| if want[i] == UP { UP } else { malformed[i] });
            assert_eq!(
                record_both(&s, line, schema, "FAILFAST"),
                fast,
                "{profile:?} FAILFAST {line}"
            );
        }
        assert_eq!(
            record_both(&s, r#"{"d":"01/02/2020","d":null}"#, "d date", "FAILFAST"),
            ["{null}"; 2]
        );
        // The row after one read part way keeps its own elements, and an array's syntax error comes second too.
        let two = r#"SELECT concat_ws(';', collect_list(coalesce(CAST(from_json(j, 'MAP<STRING,ARRAY<STRUCT<i: INT, d: DATE>>>', map('dateFormat','dd/MM/yyyy')) AS STRING), 'null'))) FROM VALUES ('{"a":[{"i":8,"d":"32/01/2020"}]}'), ('{"b":[{"i":9,"d":"01/02/2020"}]}') t(j)"#;
        assert_eq!(function_value(&s, two), "null;{b -> [{9, 2020-02-01}]}");
        // A list open directly inside another list, and as the first child of a struct element.
        for (schema, open, close, want) in [
            (
                "ARRAY<ARRAY<STRUCT<i: INT, d: DATE>>>",
                "[[",
                "]]",
                "[[{9, 2020-02-01}]]",
            ),
            (
                "ARRAY<STRUCT<a: ARRAY<STRUCT<i: INT, d: DATE>>>>",
                r#"[{"a":["#,
                "]}]",
                "[{[{9, 2020-02-01}]}]",
            ),
        ] {
            let sql = format!(
                r#"SELECT concat_ws(';', collect_list(coalesce(CAST(from_json(j, 'MAP<STRING,{schema}>', map('dateFormat','dd/MM/yyyy')) AS STRING), 'null'))) FROM VALUES ('{{"a":{open}{{"i":8,"d":"32/01/2020"}}{close}}}'), ('{{"b":{open}{{"i":9,"d":"01/02/2020"}}{close}}}') t(j)"#
            );
            assert_eq!(
                function_value(&s, &sql),
                format!("null;{{b -> {want}}}"),
                "{schema}"
            );
        }
        let array = r#"SELECT CAST(from_json('[{"d":"32/01/2020","x": }]', 'ARRAY<STRUCT<d: DATE, x: INT>>', map('dateFormat','dd/MM/yyyy')) AS STRING)"#;
        let e = block_on(async { s.sql(array).await?.collect().await })
            .unwrap_err()
            .to_string();
        assert!(e.contains(UP), "{e}");
    }
}

/// What the converters read after the parser moved: lists, maps, a string over an object and a
/// failing member read from inside the map's object, a duplicate root member that fails there, and a
/// date read there, whose upgrade error leaves the root and fails the query in any mode. Spark 4.3.0
/// runs of `tests/scripts/probe_time_parser_exception_7.scala` and `_8.scala` (a date the moved
/// parser never reaches, a string column at a closing bracket).
#[test]
fn the_converters_read_on_after_the_parser_moved() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let dir = tempfile::tempdir().unwrap();
    let bad = r#""32/01/2020""#;
    // Name, record, schema, its columns, the file read's row and `from_json`'s, cast to strings.
    let cases = [
        (
            "after",
            format!(
                r#"{{"m":{{"a":{{"d":{bad}}},"l":[1,2],"n":{{"k":"v"}},"s":{{"y":3}}}},"x":1}}"#
            ),
            "m map<string,struct<d: date>>, l array<int>, n map<string,string>, s struct<y: int>, x int",
            "m, l, n, s, x",
            "{null, [1, 2], {k -> v}, {3}, null}",
            "{null, [1, 2], {k -> v}, {3}, null}",
        ),
        (
            "before",
            format!(
                r#"{{"l":[1,null],"n":{{"k":"v","j":null}},"s":{{"y":3,"z":4}},"m":{{"a":{{"d":{bad}}}}},"x":1}}"#
            ),
            "l array<int>, n map<string,string>, s struct<y: int>, m map<string,struct<d: date>>, x int",
            "l, n, s, m, x",
            "{[1, null], {k -> v, j -> null}, {3}, null, null}",
            "{[1, null], {k -> v, j -> null}, {3}, null, null}",
        ),
        (
            "strobj",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"t":{{"k": [1, 2]}}}},"x":1}}"#),
            "m map<string,struct<d: date>>, t string, x int",
            "m, t, x",
            r#"{null, {"k": [1, 2]}, null}"#,
            r#"{null, {"k":[1,2]}, null}"#,
        ),
        (
            "failmember",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"s":{{"y":"no","z":2}}}},"x":1}}"#),
            "m map<string,struct<d: date>>, s struct<y: int, z: int>, x int",
            "m, s, x",
            "{null, {null, 2}, null}",
            "{null, {null, 2}, null}",
        ),
        (
            "dupfail",
            format!(r#"{{"x":5,"m":{{"a":{{"d":{bad}}},"x":"no"}}}}"#),
            "x int, m map<string,struct<d: date>>",
            "x, m",
            "{5, null}",
            "{5, null}",
        ),
        (
            "listofstruct",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"l":[{{"y":1}},{{"y":"no"}}]}},"x":1}}"#),
            "m map<string,struct<d: date>>, l array<struct<y: int>>, x int",
            "m, l, x",
            "{null, [{1}, {null}], null}",
            "{null, [{1}, {null}], null}",
        ),
        (
            "rootdate",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"t":{bad}}},"x":1}}"#),
            "m map<string,struct<d: date>>, t date, x int",
            "m, t, x",
            "UPGRADE 32/01/2020",
            "UPGRADE 32/01/2020",
        ),
        (
            // The map caught `32/01/2020`; the root raises at `t`'s value, so
            // the query names `33/01/2020` (Fable review 731e36660, finding 1;
            // Spark 4.3.0, all four forms).
            "rootdateother",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"t":"33/01/2020"}},"x":1}}"#),
            "m map<string,struct<d: date>>, t date, x int",
            "m, t, x",
            "UPGRADE 33/01/2020",
            "UPGRADE 33/01/2020",
        ),
        // Probe 8: a date the moved parser never reaches does not raise,
        // wherever the schema puts it, and nested too.
        (
            "skipped",
            format!(r#"{{"m":{{"a":{{"d":{bad}}}}},"t":{bad}}}"#),
            "m map<string,struct<d: date>>, t date",
            "m, t",
            "{null, null}",
            "{null, null}",
        ),
        (
            "skippedfirst",
            format!(r#"{{"m":{{"a":{{"d":{bad}}}}},"t":{bad}}}"#),
            "t date, m map<string,struct<d: date>>",
            "t, m",
            "{null, null}",
            "{null, null}",
        ),
        (
            "skippednested",
            format!(r#"{{"m":{{"a":{{"d":{bad}}}}},"s":{{"t":{bad}}},"x":1}}"#),
            "m map<string,struct<d: date>>, s struct<t: date>, x int",
            "m, s, x",
            "{null, null, null}",
            "{null, null, null}",
        ),
        // One it reaches, though `x` (first in the schema) fails in place.
        (
            "failbefore",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"t":{bad}}},"x":"no"}}"#),
            "x int, m map<string,struct<d: date>>, t date",
            "x, m, t",
            "UPGRADE 32/01/2020",
            "UPGRADE 32/01/2020",
        ),
        // A string column read at `]`: its text from the file's bytes;
        // `from_json` fails it.
        (
            "strend",
            format!(r#"{{"m":{{"a":[{{"d":{bad}}},5]}},"x":1}}"#),
            "m map<string,array<struct<d: date>>>, a string, x int",
            "m, a, x",
            "{null, ], null}",
            "{null, null, null}",
        ),
        (
            "emptystr",
            format!(r#"{{"m":{{"a":{{"d":{bad}}},"l":["",{{"y":1}}]}},"x":1}}"#),
            "m map<string,struct<d: date>>, l array<struct<y: int>>, x int",
            "m, l, x",
            "{null, null, null}",
            "{null, null, null}",
        ),
    ];
    for (name, line, schema, columns, file_want, fj_want) in cases {
        let upgrade = file_want.starts_with("UPGRADE");
        for mode in ["PERMISSIVE", "FAILFAST"] {
            let fj = function_value(
                &s,
                &format!(
                    "SELECT CAST(from_json('{line}', '{schema}', map('dateFormat', 'dd/MM/yyyy', 'mode', '{mode}')) AS STRING)"
                ),
            );
            let want = if mode == "FAILFAST" && !upgrade {
                "MALFORMED"
            } else {
                fj_want
            };
            assert_eq!(fj, want, "from_json {name} {mode}");
            let file = dir.path().join(format!("{name}-{mode}.json"));
            std::fs::write(&file, format!("{line}\n")).unwrap();
            let df = s
                .read()
                .format("json")
                .schema_ddl(&format!("{schema}, _corrupt_record string"))
                .unwrap()
                .option("dateFormat", "dd/MM/yyyy")
                .option("mode", mode)
                .load([file.to_str().unwrap()]);
            block_on(df.create_or_replace_temp_view("v")).unwrap();
            let sql = format!(
                "SELECT concat(CAST(struct({columns}) AS STRING), ' ', CAST(_corrupt_record IS NOT NULL AS STRING)) FROM v"
            );
            let at = format!("file {name} {mode}");
            if upgrade {
                assert_eq!(function_value(&s, &sql), file_want, "{at}");
            } else if mode == "PERMISSIVE" {
                assert_eq!(
                    function_value(&s, &sql),
                    format!("{file_want} true"),
                    "{at}"
                );
            } else {
                let msg = block_on(async { s.sql(&sql).await?.collect().await })
                    .err()
                    .unwrap_or_else(|| panic!("{at}: no error"))
                    .to_string();
                assert!(msg.contains("FAILED_READ_FILE.NO_HINT"), "{at}: {msg}");
                assert!(!msg.contains("PARSE_DATETIME_BY_NEW_PARSER"), "{at}: {msg}");
            }
        }
    }
}

/// The `badRecord` of a `FAILFAST` `from_json` whose record raised an upgrade error the moved parser
/// rewrote: the row a `PERMISSIVE` read returns, as on every other `FAILFAST` path. `t` is first in
/// the schema and raises in place. Spark 4.3.0 run (Fable review 462b14280, finding 1).
#[test]
fn a_rewritten_failfast_names_the_partial_row() {
    let s = session(SparkProfile::V4_2, Some("EXCEPTION"));
    let bad = r#""32/01/2020""#;
    let goodbefore = format!(r#"{{"x":7,"m":{{"a":{{"d":{bad}}}}},"t":{bad}}}"#);
    let cases = [
        (
            "skippedfirst",
            format!(r#"{{"m":{{"a":{{"d":{bad}}}}},"t":{bad}}}"#),
            "t date, m map<string,struct<d: date>>",
            "[null,null]".to_owned(),
        ),
        (
            "goodbefore",
            goodbefore.clone(),
            "t date, x int, m map<string,struct<d: date>>",
            "[null,7,null]".to_owned(),
        ),
        (
            "corruptcol",
            goodbefore.clone(),
            "t date, x int, m map<string,struct<d: date>>, _corrupt_record string",
            format!("[null,7,null,{goodbefore}]"),
        ),
    ];
    for (name, line, schema, want) in cases {
        let sql = format!(
            "SELECT from_json('{line}', '{schema}', map('dateFormat', 'dd/MM/yyyy', 'mode', 'FAILFAST'))"
        );
        let error = block_on(async { s.sql(&sql).await?.collect().await })
            .err()
            .unwrap_or_else(|| panic!("{name}: no error"));
        assert!(
            error.to_string().contains("MALFORMED_RECORD_IN_PARSING"),
            "{name}: {error}"
        );
        let bad_record = error
            .message_parameters()
            .iter()
            .find(|(k, _)| *k == "badRecord")
            .map(|(_, v)| v.clone());
        assert_eq!(
            bad_record.as_deref(),
            Some(want.as_str()),
            "{name}: {error}"
        );
    }
}
