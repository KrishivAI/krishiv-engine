// SPDX-License-Identifier: Apache-2.0
//! The statements for `MySQL` against those a real Spark sent, recorded by
//! `tests/scripts/gen_jdbc_write_mysql_goldens.py`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, TimestampMicrosecondArray};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_kernels::datetime::resolve_zone;
use serde_json::Value;

use super::columns::{ColumnError, Field, Names, create_list};
use super::encode::{Parameter, parameter};
use super::modes::SaveMode;
use super::options::WriteOptions;
use super::session::{CommitError, ServerError, Session};
use super::target::{Shape, prepare};
use super::transaction::{Insert, Settings};
use crate::clock::{Clock, SparkLine, days_from_civil};
use crate::dialect::{ColumnType, DateText, Dialect, MySql, TypeRules};
use crate::options::Release;

const NAMES: Names = Names {
    case_sensitive: false,
};
const MICROS_PER_DAY: i64 = 86_400_000_000;
/// The recording's zone, Asia/Kolkata, since 1945.
const KOLKATA: i64 = 19_800_000_000;

/// The recordings. Spark 4.0.0 is left out of the modes: it does not double the backtick in
/// a name, so its `CREATE TABLE` with the column `` a`b `` fails, and ours is right on purpose.
const RELEASES: [(Release, &str); 4] = [
    (
        Release::V4_0,
        include_str!("../../../../tests/fixtures/spark-4.0.0/jdbc-write-mysql.json"),
    ),
    (
        Release::V4_1,
        include_str!("../../../../tests/fixtures/spark-4.1.0/jdbc-write-mysql.json"),
    ),
    (
        Release::V4_2,
        include_str!("../../../../tests/fixtures/spark-4.2.0/jdbc-write-mysql.json"),
    ),
    (
        Release::V4_3,
        include_str!("../../../../tests/fixtures/spark-4.3.0/jdbc-write-mysql.json"),
    ),
];

fn recorded(text: &str, part: &str) -> Vec<Value> {
    let all: Value = serde_json::from_str(text).unwrap();
    all[part].as_array().unwrap().clone()
}

/// Spark's line breaks and trailing blanks are not kept by the recording.
fn plain(text: &str) -> String {
    let words: Vec<&str> = text.split_whitespace().collect();
    words.join(" ").replace(" )", ")")
}

/// The written type of a recorded one; nothing for a type no database has.
fn column_type(name: &str) -> Option<ColumnType> {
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
        "array<int>" => ColumnType::Array(Box::new(ColumnType::Int)),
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
        let types = recorded(text, "types");
        assert_eq!(types.len(), 34, "{release:?}");
        for entry in types {
            let name = entry["type"].as_str().unwrap();
            let rules = TypeRules {
                release,
                legacy: entry["legacy"].as_bool().unwrap(),
            };
            let fields = [field("c", column_type(name), true)];
            let list = create_list(&MySql, &fields, &[], NAMES, rules);
            // Spark sends a precision above 6 and the server refuses it, so there is no text to
            // compare: the column must be written all the same.
            if entry["error"]["exception"] == "java.sql.SQLSyntaxErrorException" {
                assert!(list.is_ok(), "{release:?} {name}: {list:?}");
                continue;
            }
            let Some(create) = entry["create"].as_array().and_then(|all| all.first()) else {
                assert!(
                    matches!(list, Err(ColumnError::NoType(_))),
                    "{release:?} {name}: {list:?}"
                );
                continue;
            };
            assert_eq!(
                plain(&MySql.create_text("one", &list.unwrap(), "")),
                plain(create.as_str().unwrap()),
                "{release:?} {name}"
            );
        }
    }
}

/// The days and the microseconds of the day of a literal such as `date'-0005-03-01'`.
fn wall(literal: &str) -> (i64, i64) {
    let text = literal.split('\'').nth(1).unwrap();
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

#[test]
fn dates_and_times_are_sent_as_spark_does() {
    let zone = resolve_zone("Asia/Kolkata").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    for (release, text) in RELEASES {
        let mut seen = 0;
        for entry in recorded(text, "types") {
            let name = entry["type"].as_str().unwrap();
            if !matches!(name, "date" | "timestamp" | "timestamp_ntz") {
                continue;
            }
            for value in entry["values"].as_array().unwrap() {
                let literal = value["value"].as_str().unwrap();
                // India's zone was not +05:30 in 1900, and this test does no zone rules of its own.
                if literal == "null" || literal.contains("1900") {
                    continue;
                }
                let (days, time) = wall(literal);
                let micros = days * MICROS_PER_DAY + time;
                let array: ArrayRef = match name {
                    "date" => Arc::new(Date32Array::from(vec![i32::try_from(days).unwrap()])),
                    "timestamp" => {
                        Arc::new(TimestampMicrosecondArray::from(vec![micros - KOLKATA]))
                    }
                    _ => Arc::new(TimestampMicrosecondArray::from(vec![micros])),
                };
                let column = column_type(name);
                let sent = parameter(&array, column.as_ref(), 0, 0, &clock, DateText::Plain);
                let Ok(Parameter::Text(sent)) = sent else {
                    panic!("{release:?} {literal}: {sent:?}");
                };
                // The driver's log leaves an empty fraction out.
                let sent = format!("'{}'", sent.strip_suffix(".0").unwrap_or(&sent));
                // A value the server refused is in its message.
                let there = value["insert"][0]
                    .as_str()
                    .or_else(|| value["error"]["message"].as_str())
                    .unwrap();
                assert!(
                    there.contains(&sent),
                    "{release:?} {literal}: {sent} {there}"
                );
                seen += 1;
            }
        }
        assert_eq!(seen, 5 + 2 * (4 + 4), "{release:?}");
    }
}

/// A server that keeps what it is asked to run.
struct Kept {
    there: bool,
    texts: Vec<String>,
}

impl Session for Kept {
    fn begin<'a>(
        &'a mut self,
        _insert: &'a Insert,
        _settings: Settings<'a>,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        unreachable!("the target is made ready outside a transaction")
    }

    fn insert<'a>(
        &'a mut self,
        _insert: &'a Insert,
        _values: &'a [Parameter<'a>],
        _rows: usize,
    ) -> BoxFuture<'a, Result<(), ServerError>> {
        unreachable!("no row is sent")
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        unreachable!("there is no transaction")
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        unreachable!("there is no transaction")
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        futures::future::ready(()).boxed()
    }

    fn limit(&mut self, _seconds: u64) -> BoxFuture<'_, Result<(), ServerError>> {
        futures::future::ready(Ok(())).boxed()
    }

    fn run<'a>(&'a mut self, text: &'a str) -> BoxFuture<'a, Result<(), ServerError>> {
        let probe = text == MySql.exists_text("steps");
        let result = if probe && !self.there {
            let state = Some("42S02".to_owned());
            Err(ServerError::new(
                "no table".to_owned(),
                state,
                Some(1146),
                "no table",
            ))
        } else {
            if !probe {
                self.texts.push(plain(text));
            }
            Ok(())
        };
        futures::future::ready(result).boxed()
    }

    fn columns<'a>(
        &'a mut self,
        _text: &'a str,
    ) -> BoxFuture<'a, Result<Vec<String>, ServerError>> {
        futures::future::ready(Ok(vec!["id".to_owned(), "a`b".to_owned()])).boxed()
    }
}

/// The recorded statements that change the table, and the start of the first insert.
fn changes(step: &Value) -> (Vec<String>, Option<String>) {
    let mut changes = Vec::new();
    let mut insert = None;
    for text in step["statements"].as_array().unwrap() {
        let text = plain(text.as_str().unwrap());
        if text.starts_with("INSERT ") {
            let start = text.split_once(" VALUES ").unwrap().0.to_owned();
            insert.get_or_insert(start);
        } else if ["CREATE ", "DROP ", "TRUNCATE ", "ALTER "]
            .iter()
            .any(|start| text.starts_with(start))
        {
            changes.push(text);
        }
    }
    (changes, insert)
}

#[test]
fn modes_run_the_statements_spark_runs() {
    const STEPS: [&str; 7] = [
        "no table",
        "append",
        "batches of two",
        "overwrite",
        "truncate",
        "cascade",
        "column types",
    ];
    // Recorded and not compared here. A step that is added to the file has to be put in one list.
    const PENDING: [&str; 11] = [
        "a table that is there",
        "a column the table lacks",
        "a plain column the table lacks",
        "a column in another case",
        "no rows",
        "isolation NONE",
        "isolation READ_UNCOMMITTED",
        "isolation READ_COMMITTED",
        "isolation REPEATABLE_READ",
        "isolation SERIALIZABLE",
        "session init",
    ];
    let fields = [
        field("id", Some(ColumnType::Long), false),
        field("a`b", Some(ColumnType::String), false),
    ];
    for (release, text) in &RELEASES[1..] {
        let steps = recorded(text, "modes");
        for step in &steps {
            let name = step["name"].as_str().unwrap();
            assert!(
                STEPS.contains(&name) || PENDING.contains(&name),
                "{release:?}: {name}"
            );
        }
        for name in STEPS {
            let step = steps.iter().find(|step| step["name"] == name).unwrap();
            assert!(
                step["error"].is_null(),
                "{release:?} {name}: {}",
                step["error"]
            );
            let mut given = vec![
                ("url", "jdbc:mysql://localhost/krishiv"),
                ("dbtable", "steps"),
            ];
            for (key, value) in step["options"].as_object().unwrap() {
                given.push((key, value.as_str().unwrap()));
            }
            let options = WriteOptions::parse(given, *release).unwrap();
            let mode = match step["mode"].as_str().unwrap() {
                "append" => SaveMode::Append,
                "overwrite" => SaveMode::Overwrite,
                _ => SaveMode::ErrorIfExists,
            };
            let types = [("id".to_owned(), ColumnType::Int)];
            let shape = Shape {
                fields: &fields,
                given_types: if name == "column types" { &types } else { &[] },
                names: NAMES,
                rules: TypeRules {
                    release: *release,
                    legacy: false,
                },
            };
            let mut session = Kept {
                there: name != "no table",
                texts: Vec::new(),
            };
            let ready = prepare(&mut session, &MySql, &options, mode, shape)
                .now_or_never()
                .unwrap()
                .unwrap();
            let (mut expected, insert) = changes(step);
            if name == "no table" && *release < Release::V4_2 {
                // Before 4.2 Spark did not escape the comment, so the server refused it and Spark
                // only warned. Ours is escaped for every release.
                assert_eq!(expected.len(), 1, "{release:?}");
                expected.push("ALTER TABLE steps COMMENT = 'it''s'".to_owned());
            }
            assert_eq!(session.texts, expected, "{release:?} {name}");
            let ours = plain(&MySql.insert_text("steps", &ready.columns.unwrap(), 1));
            assert_eq!(
                Some(ours.split_once(" VALUES ").unwrap().0.to_owned()),
                insert,
                "{release:?} {name}"
            );
        }
    }
}
