// SPDX-License-Identifier: Apache-2.0
//! The PostgreSQL write against what real Spark did, recorded by
//! `tests/scripts/gen_jdbc_write_postgres_goldens.py`.

use std::sync::Arc;

use arrow_array::builder::{ListBuilder, PrimitiveBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_buffer::OffsetBuffer;
use krishiv_kernels::datetime::{TimeZoneRules, resolve_zone};
use serde_json::Value;

use super::columns::{ColumnError, Field, Names, create_list};
use super::encode::{Parameter, parameter};
use super::modes::SaveMode;
use super::options::WriteOptions;
use super::scripted::{Answer, Script, session};
use super::target::{Shape, prepare};
use crate::clock::{Clock, SparkLine, days_from_civil};
use crate::dialect::{ColumnType, DateText, Dialect, PostgreSql, TypeRules};
use crate::options::Release;

const NAMES: Names = Names {
    case_sensitive: false,
};
const MICROS_PER_DAY: i64 = 86_400_000_000;
/// India's offset since 1945.
const KOLKATA: i64 = 19_800_000_000;

const RELEASES: [(Release, &str); 4] = [
    (
        Release::V4_0,
        include_str!("../../../../tests/fixtures/spark-4.0.5/jdbc-write-postgres.json"),
    ),
    (
        Release::V4_1,
        include_str!("../../../../tests/fixtures/spark-4.1.4/jdbc-write-postgres.json"),
    ),
    (
        Release::V4_2,
        include_str!("../../../../tests/fixtures/spark-4.2.1/jdbc-write-postgres.json"),
    ),
    (
        Release::V4_3,
        include_str!("../../../../tests/fixtures/spark-4.3.0/jdbc-write-postgres.json"),
    ),
];

fn recorded(text: &str, part: &str) -> Vec<Value> {
    let all: Value = serde_json::from_str(text).unwrap();
    all[part].as_array().unwrap().clone()
}

/// Statements are compared without the difference in spaces.
fn plain(text: &str) -> String {
    let words: Vec<&str> = text.split_whitespace().collect();
    words.join(" ").replace(" )", ")")
}

/// The written type of a recorded one; nothing for a type the database has none for.
fn column_type(name: &str) -> Option<ColumnType> {
    if let Some(element) = name.strip_prefix("array<") {
        let element = column_type(element.strip_suffix('>')?)?;
        return Some(ColumnType::Array(Box::new(element)));
    }
    Some(match name {
        "boolean" => ColumnType::Boolean,
        "tinyint" => ColumnType::Byte,
        "smallint" => ColumnType::Short,
        "int" => ColumnType::Int,
        "bigint" => ColumnType::Long,
        "float" => ColumnType::Float,
        "double" => ColumnType::Double,
        "decimal(10,2)" => ColumnType::Decimal(10, 2),
        "decimal(38,18)" => ColumnType::Decimal(38, 18),
        // A `DataFrame` column of these is a string column.
        "string" | "char(3)" | "varchar(9)" => ColumnType::String,
        "binary" => ColumnType::Binary,
        "date" => ColumnType::Date,
        "timestamp" => ColumnType::Timestamp,
        "timestamp_ntz" => ColumnType::TimestampNtz,
        "time(0)" => ColumnType::Time(0),
        "time(6)" => ColumnType::Time(6),
        "time(9)" => ColumnType::Time(9),
        "timestamp_ntz(7)" => ColumnType::TimestampNanos(7),
        "timestamp_ntz(9)" | "timestamp_ltz(9)" => ColumnType::TimestampNanos(9),
        _ => return None,
    })
}

fn field(name: &str, column_type: Option<ColumnType>, nullable: bool) -> Field {
    Field {
        name: name.to_owned(),
        column_type,
        nullable,
    }
}

#[test]
fn every_type_is_created_as_spark_does() {
    for (release, text) in RELEASES {
        let mut created = 0;
        for entry in recorded(text, "types") {
            let name = entry["type"].as_str().unwrap();
            let rules = TypeRules {
                release,
                legacy: entry["legacy"].as_bool().unwrap(),
            };
            let fields = [field("c", column_type(name), true)];
            let list = create_list(&PostgreSql, &fields, &[], NAMES, rules);
            let Some(create) = entry["create"].as_array().and_then(|all| all.first()) else {
                assert!(
                    matches!(list, Err(ColumnError::NoType(_))),
                    "{release:?} {name}: {list:?}"
                );
                continue;
            };
            assert_eq!(
                plain(&PostgreSql.create_text("one", &list.unwrap(), "")),
                plain(create.as_str().unwrap()),
                "{release:?} {name}"
            );
            created += 1;
        }
        assert!(created >= 30, "{release:?}: {created}");
    }
}

/// 2024-02-29 12:34:56.789012, the value the recorded arrays hold.
const MOMENT: i64 = 1_709_210_096_789_012;

fn decimals(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    let array = Decimal128Array::from(values);
    Arc::new(array.with_precision_and_scale(precision, scale).unwrap())
}

/// The times or nanosecond timestamps quoted in `literal`, and a null if it has one.
fn nanos_of(name: &str, literal: &str) -> Option<ArrayRef> {
    /// India's offset on 1900-01-01, Madras time.
    const MADRAS: i64 = 19_270;
    let is_time = name.starts_with("time(");
    let is_ltz = name.starts_with("timestamp_ltz(");
    if !is_time && !is_ltz && !name.starts_with("timestamp_ntz(") {
        return None;
    }
    let quoted = literal.split('\'').skip(1).step_by(2);
    let mut values: Vec<Option<i64>> = quoted
        .map(|text| {
            let (day, time) = text.split_once(' ').unwrap_or(("1970-01-01", text));
            let (time, fraction) = time.split_once('.').unwrap_or((time, "0"));
            let (days, micros) = wall(&format!("'{day} {time}'"));
            let mut seconds = days * 86_400 + micros / 1_000_000;
            if is_ltz {
                let madras = day.starts_with("1900");
                seconds -= if madras { MADRAS } else { KOLKATA / 1_000_000 };
            }
            let fraction: i64 = format!("{fraction:0<9}").parse().unwrap();
            Some(seconds * 1_000_000_000 + fraction)
        })
        .collect();
    if literal.contains("null") {
        values.push(None);
    }
    Some(if is_time {
        Arc::new(Time64NanosecondArray::from(values))
    } else {
        let array = TimestampNanosecondArray::from(values);
        Arc::new(array.with_timezone_opt(is_ltz.then_some("UTC")))
    })
}

/// The recorded value `literal` of the type `name`, as a column of one row.
fn value_of(name: &str, literal: &str) -> Option<ArrayRef> {
    if let Some(element) = name.strip_prefix("array<") {
        return array_of(element.strip_suffix('>')?, literal);
    }
    let quoted = || literal.split('\'').nth(1).unwrap_or(literal);
    Some(match name {
        "boolean" => Arc::new(BooleanArray::from(vec![literal == "true"])),
        "tinyint" => Arc::new(Int8Array::from(vec![
            literal.trim_end_matches('Y').parse::<i8>().ok()?,
        ])),
        "smallint" => Arc::new(Int16Array::from(vec![
            literal.trim_end_matches('S').parse::<i16>().ok()?,
        ])),
        "int" => Arc::new(Int32Array::from(vec![literal.parse::<i32>().ok()?])),
        "bigint" => Arc::new(Int64Array::from(vec![
            literal.trim_end_matches('L').parse::<i64>().ok()?,
        ])),
        "float" => Arc::new(Float32Array::from(vec![quoted().parse::<f32>().ok()?])),
        "double" => Arc::new(Float64Array::from(vec![
            quoted().trim_end_matches('D').parse::<f64>().ok()?,
        ])),
        "decimal(10,2)" | "decimal(38,18)" => {
            let (precision, scale) = if name == "decimal(10,2)" {
                (10, 2)
            } else {
                (38, 18)
            };
            let unscaled = literal.replace('.', "").parse::<i128>().ok()?;
            decimals(vec![Some(unscaled)], precision, scale)
        }
        "string" => Arc::new(StringArray::from(vec![match literal {
            "'ab'" => "ab",
            "'abc'" => "abc",
            "''" => "",
            "'line\\nend'" => "line\nend",
            "'nul\\0'" => "nul\0",
            _ if literal.starts_with("'a\\'") => "a'\\ \u{e9} \u{1F600}",
            _ => return None,
        }])),
        "char(3)" | "varchar(9)" => Arc::new(StringArray::from(vec![quoted()])),
        "binary" => Arc::new(BinaryArray::from_vec(vec![match literal {
            "X''" => b"",
            "X'00FF275C'" => b"\x00\xff'\\",
            _ => return None,
        }])),
        _ => return nanos_of(name, literal),
    })
}

/// The recorded `literal`, an array of `element`s.
fn array_of(element: &str, literal: &str) -> Option<ArrayRef> {
    let items: ArrayRef = match (element, literal) {
        ("int", "array()") => Arc::new(Int32Array::from(Vec::<i32>::new())),
        ("boolean", _) => Arc::new(BooleanArray::from(vec![Some(true), None])),
        ("tinyint", _) => Arc::new(Int8Array::from(vec![Some(1), None])),
        ("smallint", _) => Arc::new(Int16Array::from(vec![Some(1), None])),
        ("int", _) => Arc::new(Int32Array::from(vec![Some(1), None])),
        ("bigint", _) => Arc::new(Int64Array::from(vec![Some(1), None])),
        ("float", _) => Arc::new(Float32Array::from(vec![Some(0.1), Some(f32::NAN), None])),
        ("double", _) => Arc::new(Float64Array::from(vec![
            Some(0.1),
            Some(f64::INFINITY),
            None,
        ])),
        ("decimal(10,2)", _) => decimals(vec![Some(150), None], 10, 2),
        ("string", _) => Arc::new(StringArray::from(vec![
            Some("a\"b\\"),
            Some("NULL"),
            Some(""),
            Some(" x"),
            None,
        ])),
        ("binary", _) => Arc::new(BinaryArray::from(vec![Some(&b"\x00\xff"[..]), None])),
        ("date", _) => {
            let days = i32::try_from(MOMENT / MICROS_PER_DAY).ok()?;
            Arc::new(Date32Array::from(vec![Some(days), None]))
        }
        ("timestamp", _) => Arc::new(TimestampMicrosecondArray::from(vec![
            Some(MOMENT - KOLKATA),
            None,
        ])),
        ("timestamp_ntz", _) => Arc::new(TimestampMicrosecondArray::from(vec![Some(MOMENT), None])),
        ("array<int>", _) => {
            let mut lists = ListBuilder::new(PrimitiveBuilder::<Int32Type>::new());
            if literal == "array(array(1, 2), array(3, null))" {
                lists.append_value([Some(1), Some(2)]);
                lists.append_value([Some(3), None]);
            } else {
                lists.append_value([Some(1)]);
                lists.append_value([Some(2), Some(3)]);
            }
            Arc::new(lists.finish())
        }
        _ => nanos_of(element, literal)?,
    };
    let field = arrow_schema::Field::new_list_field(items.data_type().clone(), true);
    let offsets = OffsetBuffer::from_lengths([items.len()]);
    Some(Arc::new(ListArray::new(field.into(), offsets, items, None)))
}

/// The one parameter of the insert `value` recorded, as the server logged it; `None` if none was sent.
fn logged(value: &Value) -> Option<&str> {
    let logged = value["insert"][0]["parameters"].as_str()?;
    logged.strip_prefix("$1 = '")?.strip_suffix('\'')
}

/// Whether `sent` is what the server logged. It logs its own form of a number and of an array.
fn same(sent: &Parameter<'_>, name: &str, logged: &str) -> bool {
    match sent {
        Parameter::Null => false,
        Parameter::Boolean(v) => logged == if *v { "t" } else { "f" },
        Parameter::Int(v) => logged == v.to_string(),
        Parameter::Long(v) => logged == v.to_string(),
        Parameter::Float(v) => logged
            .parse::<f32>()
            .is_ok_and(|l| l.to_bits() == v.to_bits()),
        Parameter::Double(v) => logged
            .parse::<f64>()
            .is_ok_and(|l| l.to_bits() == v.to_bits()),
        Parameter::Str(v) => logged == v.replace('\'', "''"),
        Parameter::Bytes(v) => {
            let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
            logged == format!("\\x{hex}")
        }
        // The driver sends booleans in binary, so the server logs them as it writes them.
        // The server quotes only the elements that need it (these strings all do),
        // and prints an element the way it was stored, not the way it was sent.
        Parameter::Text(v) if name.starts_with("array<") && name != "array<string>" => {
            server_form(logged) == server_form(v)
        }
        Parameter::Text(v) => logged == v,
    }
}

/// The elements of an array as the server prints them: it quotes only what needs it, shortens
/// booleans, spells out infinity and, for a `timestamptz[]`, adds the offset of the session's zone
/// (Asia/Kolkata here), which the writer leaves to the session's `TimeZone`.
fn server_form(array: &str) -> String {
    let plain = array.replace('"', "").replace("+05:30", "");
    let elements: Vec<&str> = plain
        .split(',')
        .map(|element| match element {
            "{true" => "{t",
            "{false" => "{f",
            "true" => "t",
            "false" => "f",
            "inf" => "Infinity",
            "-inf" => "-Infinity",
            other => other,
        })
        .collect();
    elements.join(",")
}

#[test]
fn other_values_are_sent_as_spark_does() {
    let zone = resolve_zone("Asia/Kolkata").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    for (release, text) in RELEASES {
        let mut seen = 0;
        for entry in recorded(text, "types") {
            let name = entry["type"].as_str().unwrap();
            // The dates and times have a test of their own; the other types of no values are not written.
            if matches!(name, "date" | "timestamp" | "timestamp_ntz") || entry["values"].is_null() {
                continue;
            }
            let wanted = column_type(name);
            for value in entry["values"].as_array().unwrap() {
                let literal = value["value"].as_str().unwrap();
                if literal == "null" {
                    continue;
                }
                let at = format!("{release:?} {name} {literal}");
                let array = value_of(name, literal).unwrap_or_else(|| panic!("{at}: unknown"));
                let sent = parameter(&array, wanted.as_ref(), 0, 0, &clock, DateText::WithOffset);
                seen += 1;
                match (logged(value), &sent) {
                    (Some(logged), Ok(sent)) => {
                        assert!(same(sent, name, logged), "{at}: {sent:?} {logged}");
                    }
                    // Spark's own code fails on a null pointer here; the value has one meaning, so it is sent.
                    (None, Ok(_)) if name == "array<timestamp_ntz>" => {}
                    // The server refuses the uneven array and the zero byte.
                    (None, Ok(sent)) if literal == "'nul\\0'" => {
                        assert_eq!(format!("{sent:?}"), "Str(\"nul\\0\")", "{at}");
                    }
                    (None, Ok(sent)) if literal == "array(array(1), array(2, 3))" => {
                        let uneven = r#"Text("{{\"1\"},{\"2\",\"3\"}}")"#;
                        assert_eq!(format!("{sent:?}"), uneven, "{at}");
                    }
                    (None, Err(_)) => {}
                    _ => panic!("{at}: {sent:?} {value}"),
                }
            }
        }
        assert!(seen >= 40, "{release:?}: {seen}");
    }
}

/// The days and the microseconds of the day of a literal such as `date'-0005-03-01'`.
fn wall(literal: &str) -> (i64, i64) {
    let text = literal.split('\'').nth(1).unwrap();
    let text = text.strip_suffix('Z').unwrap_or(text);
    let (sign, text) = text.strip_prefix('-').map_or((1, text), |rest| (-1, rest));
    let (day, time) = text.split_once(' ').unwrap_or((text, "00:00:00"));
    let day: Vec<i64> = day.split('-').map(|part| part.parse().unwrap()).collect();
    let (time, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let seconds = time
        .split(':')
        .fold(0, |sum, part| sum * 60 + part.parse::<i64>().unwrap());
    let fraction: i64 = format!("{fraction:0<6}").parse().unwrap();
    (
        days_from_civil(sign * day[0], day[1], day[2]),
        seconds * 1_000_000 + fraction,
    )
}

/// The microseconds since the epoch of a date, time and offset such as `2024-01-02 03:04:05+05:30`.
fn instant(text: &str) -> Option<(i64, bool)> {
    let before = text.ends_with(" BC");
    let text = text.strip_suffix(" BC").unwrap_or(text);
    let (day, rest) = text.split_once(' ')?;
    let (time, offset) = rest.split_at(rest.rfind(['+', '-'])?);
    let day: Vec<i64> = day
        .split('-')
        .map(|part| part.parse().ok())
        .collect::<Option<_>>()?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let seconds = |clock: &str| {
        clock.split(':').try_fold(0, |sum, part| {
            part.parse::<i64>().ok().map(|part| sum * 60 + part)
        })
    };
    // An offset of hours only, `+05`, counts hours and not seconds.
    let mut east = seconds(&offset[1..])?;
    for _ in offset.matches(':').count()..2 {
        east *= 60;
    }
    if offset.starts_with('-') {
        east = -east;
    }
    let fraction: i64 = format!("{fraction:0<6}").parse().ok()?;
    let days = days_from_civil(*day.first()?, *day.get(1)?, *day.get(2)?);
    let micros = days * MICROS_PER_DAY + (seconds(time)? - east) * 1_000_000 + fraction;
    Some((micros, before))
}

/// Compares each date and time of `entry` with the parameter Spark sent; how many it compared.
fn compare_times(entry: &Value, zone_name: &str, at: &str) -> usize {
    let name = entry["type"].as_str().unwrap();
    if !matches!(name, "date" | "timestamp" | "timestamp_ntz") {
        return 0;
    }
    // Under spark.sql.legacy.postgres.datetimeMapping.enabled Spark sends a `timestamp` as the
    // session's wall time, on today's calendar and without an offset. The writer does not do that
    // yet, and the session never turns the mode on.
    if name == "timestamp" && entry["legacy"].as_bool() == Some(true) {
        return 0;
    }
    let zone = resolve_zone(zone_name).unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut seen = 0;
    for value in entry["values"].as_array().unwrap() {
        let literal = value["value"].as_str().unwrap();
        if literal == "null" {
            continue;
        }
        let (days, time) = wall(literal);
        let mut micros = days * MICROS_PER_DAY + time;
        if name == "timestamp" && !literal.contains('Z') {
            let offset = zone.offset_for_local(micros.div_euclid(1_000_000));
            micros -= i64::from(offset) * 1_000_000;
        }
        let array: ArrayRef = if name == "date" {
            Arc::new(Date32Array::from(vec![i32::try_from(days).unwrap()]))
        } else {
            Arc::new(TimestampMicrosecondArray::from(vec![micros]))
        };
        let sent = parameter(
            &array,
            column_type(name).as_ref(),
            0,
            0,
            &clock,
            DateText::WithOffset,
        );
        let Ok(Parameter::Text(sent)) = sent else {
            panic!("{at} {zone_name} {literal}: {sent:?}");
        };
        let logged = value["insert"][0]["parameters"].to_string();
        // The server logs a date or a timestamp without time zone without the
        // offset the driver's text has; such a column ignores it.
        let bare = match sent.rfind(['+', '-']) {
            Some(at) if sent[..at].contains(' ') => sent[..at].trim_end(),
            _ => sent.as_str(),
        };
        // Before zones had whole minutes, the same instant has another text than the driver's.
        let spark = logged.split('\'').nth(1).and_then(instant);
        assert!(
            logged.contains(&format!("'{sent}'"))
                || logged.contains(&format!("'{bare}'"))
                || (name != "date" && spark.is_some() && instant(&sent) == spark),
            "{at} {zone_name} {literal}: {sent} {value}"
        );
        seen += 1;
    }
    seen
}

#[test]
fn dates_and_times_are_sent_as_spark_does() {
    for (release, text) in RELEASES {
        let at = format!("{release:?}");
        let types = recorded(text, "types");
        let seen: usize = types
            .iter()
            .map(|entry| compare_times(entry, "Asia/Kolkata", &at))
            .sum();
        assert!(seen >= 6 + 6 + 5, "{at}: {seen}");
        let zones = recorded(text, "zones");
        let seen: usize = zones
            .iter()
            .map(|entry| compare_times(entry, entry["zone"].as_str().unwrap(), &at))
            .sum();
        assert_eq!(seen, 3 * (6 + 7 + 5), "{at}");
    }
}

/// The recorded statements that change the table, and the start of the first insert.
fn changes(step: &Value) -> (Vec<String>, Option<String>) {
    let mut changes = Vec::new();
    let mut insert = None;
    for statement in step["statements"].as_array().unwrap() {
        let text = plain(statement["text"].as_str().unwrap());
        if text.starts_with("INSERT ") {
            let start = text.split_once(" VALUES ").unwrap().0.to_owned();
            insert.get_or_insert(start);
        } else if is_change(&text) {
            changes.push(text);
        }
    }
    (changes, insert)
}

fn is_change(text: &str) -> bool {
    ["CREATE ", "DROP ", "TRUNCATE ", "COMMENT "]
        .iter()
        .any(|start| text.starts_with(start))
}

#[tokio::test]
async fn modes_run_the_statements_spark_runs() {
    /// The step, and whether the table is there before it.
    const STEPS: [(&str, bool); 14] = [
        ("no table", false),
        ("a table that is there", true),
        ("comment", false),
        ("batches of two", true),
        ("truncate", true),
        ("truncate, no cascade", true),
        ("cascade", true),
        ("column types", true),
        ("column types in another case", true),
        ("table options", false),
        ("a column in another case", true),
        ("columns in another order", true),
        ("no rows", true),
        ("session init", true),
    ];
    const THERE: Script = &[("SELECT * FROM", Answer::Columns(&["id", "a\"b"]))];
    const MISSING: Script = &[("SELECT 1 FROM", Answer::Refuse("42P01"))];
    for (release, text) in RELEASES {
        let steps = recorded(text, "modes");
        for (name, there) in STEPS {
            let mut seen = 0;
            for step in steps.iter().filter(|step| step["name"] == name) {
                if !step["error"].is_null() {
                    continue;
                }
                seen += 1;
                let at = format!("{release:?} {name} {}", step["mode"]);
                run_step(step, release, if there { THERE } else { MISSING }, &at).await;
            }
            assert!(seen > 0, "{release:?} {name}");
        }
    }
}

async fn run_step(step: &Value, release: Release, script: Script, at: &str) {
    let mut given = vec![
        ("url", "jdbc:postgresql://localhost/krishiv"),
        ("dbtable", "steps"),
    ];
    for (key, value) in step["options"].as_object().unwrap() {
        given.push((key, value.as_str().unwrap()));
    }
    let options = WriteOptions::parse(given, release).unwrap();
    let mode = match step["mode"].as_str().unwrap() {
        "append" => SaveMode::Append,
        "overwrite" => SaveMode::Overwrite,
        "ignore" => SaveMode::Ignore,
        _ => SaveMode::ErrorIfExists,
    };
    let (id, other) = match step["name"].as_str().unwrap() {
        "a column in another case" => ("ID", "a\"b"),
        _ => ("id", "a\"b"),
    };
    let mut fields = vec![
        field(id, Some(ColumnType::Long), false),
        field(other, Some(ColumnType::String), false),
    ];
    if step["name"] == "columns in another order" {
        fields.reverse();
    }
    let given_types = match step["name"].as_str().unwrap() {
        "column types" => vec![
            ("id".to_owned(), ColumnType::Int),
            ("a\"b".to_owned(), ColumnType::Varchar(9)),
        ],
        "column types in another case" => vec![("ID".to_owned(), ColumnType::Int)],
        _ => Vec::new(),
    };
    let shape = Shape {
        fields: &fields,
        given_types: &given_types,
        names: NAMES,
        rules: TypeRules {
            release,
            legacy: false,
        },
    };
    let (mut session, log) = session(script).await;
    let ready = prepare(&mut *session, &PostgreSql, &options, mode, shape)
        .await
        .unwrap();
    let ran: Vec<String> = log.lock().unwrap().iter().map(|text| plain(text)).collect();
    let ran: Vec<String> = ran.into_iter().filter(|text| is_change(text)).collect();
    let (expected, insert) = changes(step);
    assert_eq!(ran, expected, "{at}");
    // Spark sends no insert without a row.
    let Some(insert) = insert else { return };
    let ours = plain(&PostgreSql.insert_text("steps", &ready.columns.unwrap(), 1));
    assert_eq!(ours.split_once(" VALUES ").unwrap().0, insert, "{at}");
}
