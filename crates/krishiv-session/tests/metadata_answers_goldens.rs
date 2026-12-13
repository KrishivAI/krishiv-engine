// SPDX-License-Identifier: Apache-2.0
//! `COUNT`, `MIN` and `MAX` from metadata against real Spark (F5-MD): for every query of
//! `tests/fixtures/spark-*/metadata-answers-*.json` (`tests/scripts/gen_metadata_answers_goldens.py`) Krishiv
//! gives Spark's columns, types and rows in every mode, and under `spark` it answers from metadata only
//! what Spark answers too. What Spark answers and Krishiv scans is listed in `SCANNED`, exactly.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeSet;
use std::fmt::Write as _;

use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_session::{ExplainMode, Session};
use serde_json::Value;

fn fixture(spark: &str, format: &str) -> Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-{spark}/metadata-answers-{format}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let g: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(g["format_version"], 1);
    assert_eq!(g["spark"], spark);
    g
}

fn str_of(v: &Value) -> &str {
    v.as_str().unwrap()
}

/// Builds the fixture's `table` at `path` and gives the name a query reads it by.
fn build(s: &Session, format: &str, path: &str, table: &Value) -> String {
    let name = format!("{format}.`{path}`");
    let source = str_of(&table["source"]);
    let run = |sql: &str| block_on(s.sql(sql)).unwrap_or_else(|e| unreachable!("{sql}: {e}"));
    if format == "delta" {
        run(&format!(
            "CREATE TABLE {name} ({}) USING delta PARTITIONED BY (p) \
             TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
            str_of(&table["columns"])
        ));
        run(&format!("INSERT INTO {name} {source}"));
        for condition in table["deletes"].as_array().into_iter().flatten() {
            run(&format!("DELETE FROM {name} WHERE {}", str_of(condition)));
        }
    } else if let Some(empty) = table["empty_partition"].as_str() {
        // Each partition on its own: a write below a directory with a commit log is refused.
        for (partition, rows) in [("p=0", "p = 0"), ("p=1", "p = 1"), (empty, "false")] {
            let df = run(&format!("SELECT * EXCEPT (p) FROM ({source}) WHERE {rows}"));
            let path = format!("{path}/{partition}");
            block_on(df.write().format(format).save(&path)).unwrap();
        }
    } else {
        let df = run(source);
        block_on(df.write().format(format).partition_by(["p"]).save(path)).unwrap();
    }
    name
}

/// A value as the generator writes it: timestamps as microseconds, binary as hex.
fn cell(column: &ArrayRef, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    let column = match column.data_type() {
        ArrowType::Timestamp(..) => &arrow_cast::cast(column, &ArrowType::Int64).unwrap(),
        ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView => {
            let bytes = arrow_cast::cast(column, &ArrowType::Binary).unwrap();
            let bytes = arrow_array::cast::AsArray::as_binary::<i32>(&bytes);
            let hex = bytes.value(row).iter().map(|b| format!("{b:02x}"));
            return Value::String(hex.collect());
        }
        _ => column,
    };
    Value::String(arrow_cast::display::array_value_to_string(column, row).unwrap())
}

/// The columns (name and type) and the sorted rows of `sql` under `mode`.
fn result(s: &Session, sql: &str) -> Result<(Value, Vec<String>), String> {
    let df = block_on(s.sql(sql)).map_err(|e| e.to_string())?;
    let schema = block_on(df.schema()).map_err(|e| e.to_string())?;
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            let t = krishiv_types::DataType::from_arrow(f.data_type()).unwrap();
            Value::from(vec![f.name().clone(), t.simple_string()])
        })
        .collect();
    let mut rows = Vec::new();
    for b in block_on(df.collect()).map_err(|e| e.to_string())? {
        for row in 0..b.num_rows() {
            let cells = b.columns().iter().map(|c| cell(c, row)).collect();
            rows.push(Value::Array(cells).to_string());
        }
    }
    rows.sort();
    Ok((columns, rows))
}

fn set_mode(s: &Session, mode: &str) {
    block_on(s.sql(&format!("SET krishiv.optimizer.metadataAnswers = {mode}"))).unwrap();
}

/// Checks every case of the fixture. The queries Spark answers and Krishiv scans under `spark`, as
/// `table: query`, must be exactly `scanned`.
fn check(spark: &str, format: &str, scanned: &[&str]) {
    let g = fixture(spark, format);
    let mut wrong = String::new();
    let mut pending = BTreeSet::new();
    let (mut cases, mut answers) = (0, 0);
    for table in g["tables"].as_array().unwrap() {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::new().unwrap();
        block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
        let path = dir.path().join("t").display().to_string();
        let name = build(&s, format, &path, table);
        let refused = format == "parquet" && REFUSED_PARQUET.contains(&str_of(&table["name"]));
        for case in table["cases"].as_array().unwrap() {
            cases += 1;
            let query = str_of(&case["query"]);
            let id = format!("{}: {query}", str_of(&table["name"]));
            let sql = query.replace("{t}", &name);
            let mut want: Vec<String> = case["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(Value::to_string)
                .collect();
            want.sort();
            for mode in ["off", "spark", "all"] {
                set_mode(&s, mode);
                match result(&s, &sql) {
                    Err(e) if refused && e.contains("timestamp partition values") => {}
                    Ok(_) if refused => {
                        let _ = writeln!(
                            wrong,
                            "{id} ({mode}): read now, remove the table from REFUSED_PARQUET"
                        );
                    }
                    Ok((columns, rows)) => {
                        if columns != case["columns"] || rows != want {
                            let _ = writeln!(
                                wrong,
                                "{id} ({mode})\n  got  {columns} {rows:?}\n  want {} {want:?}",
                                case["columns"]
                            );
                        }
                    }
                    Err(e) => {
                        let _ = writeln!(wrong, "{id} ({mode}): {e}");
                    }
                }
            }
            set_mode(&s, "spark");
            let text = block_on(async { s.sql(&sql).await?.explain(ExplainMode::Simple).await });
            let Ok(text) = text else { continue };
            // A query with several aggregates over the table is answered when none of them scans.
            // One with an answered and a scanned branch counts as scanned: it needs the data files all the same.
            let answered = text.contains("MetadataAnswer") && !text.contains("Scan");
            answers += usize::from(answered);
            match (answered, case["answered"].as_bool().unwrap()) {
                (true, false) => {
                    let _ = writeln!(wrong, "{id}: answered, Spark reads data files\n{text}");
                }
                (false, true) => {
                    pending.insert(id);
                }
                _ => {}
            }
        }
    }
    assert!(wrong.is_empty(), "{format}, Spark {spark}:\n{wrong}");
    assert!(
        answers > 0 && answers < cases,
        "{answers} of {cases} answered"
    );
    let scanned: BTreeSet<String> = scanned.iter().map(|s| (*s).to_owned()).collect();
    let new: Vec<_> = pending.difference(&scanned).collect();
    let closed: Vec<_> = scanned.difference(&pending).collect();
    assert!(
        new.is_empty() && closed.is_empty(),
        "{format}, Spark {spark}\nnot listed: {new:#?}\nlisted, but answered now: {closed:#?}"
    );
}

/// Plain Parquet tables Krishiv reads in no mode yet: partition directories that Spark infers as timestamps.
const REFUSED_PARQUET: &[&str] = &["partition timestamp", "partition timestamp_ntz"];

/// Answered by Spark from plain Parquet, scanned here.
const SCANNED_PARQUET: &[&str] = &[
    // With a filter on the partition column: MD-2.
    "data columns: select count(*) from {t} where p = 1",
    "partition bigint: select count(*) from {t} where p = 1",
    "partition bigint: select count(p) from {t} where p = 1",
    "partition bigint: select min(p), max(p) from {t} where p = 1",
    "partition binary: select count(*) from {t} where p = X'6231'",
    "partition binary: select count(p) from {t} where p = X'6231'",
    "partition binary: select min(p), max(p) from {t} where p = X'6231'",
    "partition boolean: select count(*) from {t} where p = true",
    "partition boolean: select count(p) from {t} where p = true",
    "partition boolean: select min(p), max(p) from {t} where p = true",
    "partition date: select count(*) from {t} where p = date'2020-01-02'",
    "partition date: select count(p) from {t} where p = date'2020-01-02'",
    "partition date: select min(p), max(p) from {t} where p = date'2020-01-02'",
    "partition decimal(10,2): select count(*) from {t} where p = 1.00",
    "partition decimal(10,2): select count(p) from {t} where p = 1.00",
    "partition decimal(10,2): select min(p), max(p) from {t} where p = 1.00",
    "partition double: select count(*) from {t} where p = 1.0",
    "partition double: select count(p) from {t} where p = 1.0",
    "partition double: select min(p), max(p) from {t} where p = 1.0",
    "partition float: select count(*) from {t} where p = 1.0",
    "partition float: select count(p) from {t} where p = 1.0",
    "partition float: select min(p), max(p) from {t} where p = 1.0",
    "partition int: select count(*) from {t} where p = 1",
    "partition int: select count(p) from {t} where p = 1",
    "partition int: select min(p), max(p) from {t} where p = 1",
    "partition smallint: select count(*) from {t} where p = 1",
    "partition smallint: select count(p) from {t} where p = 1",
    "partition smallint: select min(p), max(p) from {t} where p = 1",
    "partition string: select count(*) from {t} where p = 'v1'",
    "partition string: select count(p) from {t} where p = 'v1'",
    "partition string: select min(p), max(p) from {t} where p = 'v1'",
    "partition tinyint: select count(*) from {t} where p = 1",
    "partition tinyint: select count(p) from {t} where p = 1",
    "partition tinyint: select min(p), max(p) from {t} where p = 1",
    // Bounds of float and double are never answered; a decimal partition directory is read as a double, as in Spark.
    "partition decimal(10,2): select count(*), min(p) from {t}",
    "partition decimal(10,2): select max(distinct p) from {t}",
    "partition decimal(10,2): select max(p) from {t}",
    "partition decimal(10,2): select min(p), max(p) from {t}",
    "partition double: select count(*), min(p) from {t}",
    "partition double: select max(distinct p) from {t}",
    "partition double: select max(p) from {t}",
    "partition double: select min(p), max(p) from {t}",
    "partition float: select count(*), min(p) from {t}",
    "partition float: select max(distinct p) from {t}",
    "partition float: select max(p) from {t}",
    "partition float: select min(p), max(p) from {t}",
    // No scan of a data column in Spark either, but not a count or bound of a column: grouped, distinct,
    // filtered or computed.
    "data columns: select count(null) from {t}",
    "data columns: select p, count(*) from {t} group by p",
    "partition bigint: select count(distinct p) from {t}",
    "partition binary: select count(distinct p) from {t}",
    "partition boolean: select count(distinct p) from {t}",
    "partition date: select count(distinct p) from {t}",
    "partition decimal(10,2): select count(distinct p) from {t}",
    "partition double: select count(distinct p) from {t}",
    "partition float: select count(distinct p) from {t}",
    "partition int: select count(distinct p) from {t}",
    "partition smallint: select count(distinct p) from {t}",
    "partition string: select count(distinct p) from {t}",
    "partition tinyint: select count(distinct p) from {t}",
    "plan forms: select count(*) filter (where p > 0) from {t}",
    "plan forms: select count(*) from (select p + 1 as x from {t})",
    "plan forms: select max(x) from (select p + 1 as x from {t})",
];

/// Answered by delta-spark, scanned here.
#[cfg(feature = "delta")]
const SCANNED_DELTA: &[&str] = &[
    // `min` and `max` of data columns, from the log's statistics: MD-2.
    "data columns: select count(*), max(distinct i) from {t}",
    "data columns: select count(*), min(i), max(i) from {t}",
    "data columns: select max(distinct i) from {t}",
    "data columns: select min(dt), max(dt) from {t}",
    "data columns: select min(i), max(i) from {t}",
    "data columns: select min(l), max(l) from {t}",
    "data columns: select min(nn), max(nn) from {t}",
    "data columns: select min(si), max(si) from {t}",
    "data columns: select min(ti), max(ti) from {t}",
    "null partition: select min(i), max(i) from {t}",
    "partition deleted in two steps: select min(i), max(i) from {t}",
    "partition deleted: select min(i), max(i) from {t}",
    "plan forms: select (select count(*) from {t}) c, (select max(i) from {t}) m",
    "plan forms: select count(*), max(i) from (select i from {t})",
    "plan forms: select id from range(30) where id < (select max(i) from {t})",
    "plan forms: select max(i) from {t}",
    "plan forms: select max(i) from {t} union all select 1",
    "plan forms: select max(i) m from {t} order by m",
    // A table without a file, asked about a data column (MD-2) or for `count` of a partition column (`all`).
    "no file: select count(i) from {t}",
    "no file: select count(p) from {t}",
    "no file: select min(i), max(i) from {t}",
    // Float and double: Krishiv never answers their bounds.
    "data columns: select min(f), max(f) from {t}",
    "data columns: select min(g), max(g) from {t}",
    "partition double: select count(*), min(p) from {t}",
    "partition double: select max(distinct p) from {t}",
    "partition double: select max(p) from {t}",
    "partition double: select min(p), max(p) from {t}",
    "partition float: select count(*), min(p) from {t}",
    "partition float: select max(distinct p) from {t}",
    "partition float: select max(p) from {t}",
    "partition float: select min(p), max(p) from {t}",
    // The computed column may raise, so it stays below the count.
    "plan forms: select count(*) from (select i + 1 as x from {t})",
];

#[test]
fn parquet_answers_only_what_spark_4_2_answers() {
    check("4.2.0", "parquet", SCANNED_PARQUET);
}

#[test]
fn parquet_answers_only_what_spark_4_3_answers() {
    check("4.3.0", "parquet", SCANNED_PARQUET);
}

#[cfg(feature = "delta")]
#[test]
fn delta_answers_only_what_delta_spark_answers() {
    check("4.2.0", "delta", SCANNED_DELTA);
}
