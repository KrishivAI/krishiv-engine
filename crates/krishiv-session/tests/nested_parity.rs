// SPDX-License-Identifier: Apache-2.0
//! DFS-1: `array_position` and `array_remove` over nested array and struct columns, and `equal_null` of
//! arrays and structs, end to end; every row below is what a Spark 4.2.0 run returned for the statement
//! (`research/compat/2026-12-datafusion-spark.md` in krishiv-internal).
#![forbid(unsafe_code)]
#![cfg(test)]

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, Decimal128Array};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

/// One cell as Spark prints it: `NULL`, `true`, numbers (floats with `.0`),
/// strings as they are, `[a, b]` for a list and `{a, b}` for a struct.
fn render(c: &dyn Array, row: usize) -> String {
    if c.is_null(row) || *c.data_type() == DataType::Null {
        return "NULL".to_owned();
    }
    let float = |v: f64| {
        if v.is_nan() {
            "NaN".to_owned()
        } else {
            format!("{v:?}")
        }
    };
    match c.data_type() {
        DataType::Boolean => c.as_boolean().value(row).to_string(),
        DataType::Int32 => c.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => c.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => float(f64::from(c.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => float(c.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => c
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .map(|a| a.value_as_string(row))
            .unwrap_or_default(),
        DataType::Utf8 => c.as_string::<i32>().value(row).to_owned(),
        DataType::Utf8View => c.as_string_view().value(row).to_owned(),
        DataType::List(_) => {
            let items = c.as_list::<i32>().value(row);
            let cells: Vec<String> = (0..items.len())
                .map(|i| render(items.as_ref(), i))
                .collect();
            format!("[{}]", cells.join(", "))
        }
        DataType::Struct(_) => {
            let s = c.as_struct();
            let cells: Vec<String> = s
                .columns()
                .iter()
                .map(|col| render(col.as_ref(), row))
                .collect();
            format!("{{{}}}", cells.join(", "))
        }
        other => format!("<{other}>"),
    }
}

fn run(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    let df = block_on(s.sql(sql))?;
    let mut out = Vec::new();
    for batch in block_on(df.collect())? {
        for row in 0..batch.num_rows() {
            out.push(render(batch.column(0).as_ref(), row));
        }
    }
    Ok(out)
}

/// `(setup, query, rows)`: the query reads the view `setup` creates; rows come back in `id` order.
const CASES: &[(&str, &str, &[&str])] = &[
    (
        "CREATE OR REPLACE TEMP VIEW na AS SELECT * FROM VALUES (1, array(array(1,2), array(3)), array(3)), (2, array(array(1,2), array(3)), array(9)), (3, array(array(1,2), cast(null as array<int>)), array(1,2)), (4, cast(null as array<array<int>>), array(1)) AS t(id, a, v)",
        "SELECT array_position(a, v) FROM na ORDER BY id",
        &["2", "0", "1", "NULL"],
    ),
    (
        "CREATE OR REPLACE TEMP VIEW na AS SELECT * FROM VALUES (1, array(array(1,2), array(3)), array(3)), (2, array(array(1,2), array(3)), array(9)), (3, array(array(1,2), cast(null as array<int>)), array(1,2)), (4, cast(null as array<array<int>>), array(1)) AS t(id, a, v)",
        "SELECT array_remove(a, v) FROM na ORDER BY id",
        &["[[1, 2]]", "[[1, 2], [3]]", "[NULL]", "NULL"],
    ),
    (
        "CREATE OR REPLACE TEMP VIEW ns AS SELECT * FROM VALUES (1, array(named_struct('x',1,'y','a'), named_struct('x',2,'y','b')), named_struct('x',2,'y','b')), (2, array(named_struct('x',1,'y','a')), named_struct('x',5,'y','z')), (3, array(named_struct('x',cast(null as int),'y','a')), named_struct('x',cast(null as int),'y','a')) AS t(id, a, v)",
        "SELECT array_position(a, v) FROM ns ORDER BY id",
        &["2", "0", "1"],
    ),
    (
        "CREATE OR REPLACE TEMP VIEW ns AS SELECT * FROM VALUES (1, array(named_struct('x',1,'y','a'), named_struct('x',2,'y','b')), named_struct('x',2,'y','b')), (2, array(named_struct('x',1,'y','a')), named_struct('x',5,'y','z')), (3, array(named_struct('x',cast(null as int),'y','a')), named_struct('x',cast(null as int),'y','a')) AS t(id, a, v)",
        "SELECT array_remove(a, v) FROM ns ORDER BY id",
        &["[{1, a}]", "[{1, a}]", "[]"],
    ),
    (
        "CREATE OR REPLACE TEMP VIEW ea AS SELECT * FROM VALUES (1, array(1,2), array(1,2)), (2, array(1,null), array(1,null)), (3, array(1), cast(null as array<int>)), (4, cast(null as array<int>), cast(null as array<int>)), (5, array(0.0d), array(-0.0d)) AS t(id, a, b)",
        "SELECT equal_null(a, b) FROM ea ORDER BY id",
        &["true", "true", "false", "true", "true"],
    ),
    (
        "CREATE OR REPLACE TEMP VIEW es AS SELECT * FROM VALUES (1, named_struct('a',1), named_struct('a',1)), (2, named_struct('a',cast(null as int)), named_struct('a',cast(null as int))), (3, named_struct('a',1), named_struct('a',2)), (4, named_struct('a',-0.0d), named_struct('a',0.0d)), (5, named_struct('a',double('NaN')), named_struct('a',double('NaN'))) AS t(id, a, b)",
        "SELECT equal_null(a, b) FROM es ORDER BY id",
        &["true", "true", "false", "true", "true"],
    ),
];

#[test]
fn nested_rows_follow_spark() {
    let s = Session::new().unwrap();
    for (setup, query, expected) in CASES {
        block_on(s.sql(setup)).unwrap_or_else(|e| panic!("{setup}: {e}"));
        let got = run(&s, query).unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(got, *expected, "{query}");
    }
}

#[test]
fn equal_null_of_literals_follows_spark() {
    let s = Session::new().unwrap();
    let got = run(
        &s,
        "SELECT equal_null(array(1,2), array(1,2)), equal_null(named_struct('a',1), named_struct('a',2))",
    )
    .unwrap();
    assert_eq!(got, ["true"]);
}

/// `url_decode` of malformed UTF-8 and the JDK's `SystemV/*` zone ids, as a Spark 4.2.0 run printed them.
#[test]
fn url_decode_and_systemv_zones_follow_spark() {
    let s = Session::new().unwrap();
    let rows: &[(&str, &str)] = &[
        ("hex(encode(url_decode('%ED%A0%80'), 'UTF-8'))", "EFBFBD"),
        (
            "hex(encode(try_url_decode('%ED%A0%80'), 'UTF-8'))",
            "EFBFBD",
        ),
        (
            "hex(encode(url_decode('a%F0%9F%98b%C3'), 'UTF-8'))",
            "61EFBFBD62EFBFBD",
        ),
        (
            "hex(encode(url_decode('%FF%FEx'), 'UTF-8'))",
            "EFBFBDEFBFBD78",
        ),
        ("hex(encode(url_decode('%C0%80'), 'UTF-8'))", "EFBFBDEFBFBD"),
        ("hex(encode(url_decode('%E2%82'), 'UTF-8'))", "EFBFBD"),
        (
            "hex(encode(url_decode('%F4%90%80%80'), 'UTF-8'))",
            "EFBFBDEFBFBDEFBFBDEFBFBD",
        ),
        (
            "hex(encode(url_decode('%ED%A0%80%ED%B0%80'), 'UTF-8'))",
            "EFBFBDEFBFBD",
        ),
        (
            "cast(from_utc_timestamp(timestamp'2024-07-01 12:00:00', 'SystemV/PST8PDT') as string)",
            "2024-07-01 05:00:00",
        ),
        (
            "cast(from_utc_timestamp(timestamp'2024-01-01 12:00:00', 'SystemV/PST8PDT') as string)",
            "2024-01-01 04:00:00",
        ),
        (
            "cast(from_utc_timestamp(timestamp'2024-07-01 12:00:00', 'SystemV/HST10') as string)",
            "2024-07-01 02:00:00",
        ),
        (
            "cast(from_utc_timestamp(timestamp'1985-07-01 12:00:00', 'SystemV/CST6CDT') as string)",
            "1985-07-01 07:00:00",
        ),
        (
            "cast(from_utc_timestamp(timestamp'2024-01-01 12:00:00', 'SystemV/YST9YDT') as string)",
            "2024-01-01 03:00:00",
        ),
    ];
    for (sql, want) in rows {
        let got = run(&s, &format!("SELECT {sql}")).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, [(*want).to_owned()], "{sql}");
    }
}
