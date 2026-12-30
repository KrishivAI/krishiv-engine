// SPDX-License-Identifier: Apache-2.0
//! `array_max`, `array_min`, `array_position`, `array_remove`,
//! `array_repeat` and `cardinality` end to end: every row, name and error class below is what a
//! Spark 4.2.0 run returned for the statement.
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

const ROWS: &[(&str, &str)] = &[
    ("array_max(array(1,NULL,3))", "3"),
    ("array_min(array(1,NULL,3))", "1"),
    ("array_max(array())", "NULL"),
    ("array_min(array(NULL))", "NULL"),
    ("array_max(cast(NULL as array<int>))", "NULL"),
    ("array_max(NULL)", "NULL"),
    ("array_max(array(double('nan'), 1.0D))", "NaN"),
    ("array_min(array(double('nan'), 1.0D))", "1.0"),
    ("array_max(array('a','b'))", "b"),
    ("array_max(array(array(1),array(2)))", "[2]"),
    (
        "array_max(array(named_struct('a',1,'b',2), named_struct('a',1,'b',3)))",
        "{1, 3}",
    ),
    ("array_min(array(double('-0.0'), double('0.0')))", "-0.0"),
    ("array_min(array(double('0.0'), double('-0.0')))", "0.0"),
    ("array_max(array(double('0.0'), double('-0.0')))", "0.0"),
    ("array_position(array(1,2,3), 3)", "3"),
    ("array_position(array(1,2,3), 9)", "0"),
    ("array_position(array(1,NULL), NULL)", "NULL"),
    ("array_position(array(NULL), 1)", "0"),
    ("array_position(array(1,2), cast(2 as bigint))", "2"),
    ("array_position(array(1,2), 1.0D)", "1"),
    ("array_position(array(1.5D,2.0D), 1)", "0"),
    ("array_position(cast(NULL as array<int>), 1)", "NULL"),
    ("array_position(array(array(1),array(2)), array(2))", "2"),
    ("array_remove(array(1,NULL,2,1), 1)", "[NULL, 2]"),
    ("array_remove(array(1,NULL), cast(NULL as int))", "NULL"),
    ("array_remove(cast(NULL as array<int>), 1)", "NULL"),
    ("array_remove(array(1,2), cast(1 as bigint))", "[2]"),
    ("array_remove(array(1,2), NULL)", "NULL"),
    (
        "array_remove(array(double('nan'), 1.0D, 0.0D, double('-0.0')), 0.0D)",
        "[NaN, 1.0]",
    ),
    (
        "abs(cast('-55555555555555555555555555555555565' as decimal(38,0)))",
        "55555555555555555555555555555555560",
    ),
    (
        "abs(cast('55555555555555555555555555555555565' as decimal(38,0)))",
        "55555555555555555555555555555555565",
    ),
    (
        "abs(cast('-55555555555555555555555555555555565.5' as decimal(38,1)))",
        "55555555555555555555555555555555570.0",
    ),
    (
        "-cast('-12345678901234567890123456789012' as decimal(38,0))",
        "12345678901234567890123456789012",
    ),
    // Spark 4.2.0 and 4.3.0: the ANSI intervals order as numbers (a year-month collect is refused by Connect only).
    (
        "cast(greatest(interval '1' day, interval '2' day, interval '36' hour) as string)",
        "INTERVAL '2 00' DAY TO HOUR",
    ),
    (
        "cast(least(interval '1' day, interval '2' day, cast(null as interval day)) as string)",
        "INTERVAL '1' DAY",
    ),
    (
        "cast(least(interval '1' month, interval '2' month) as string)",
        "INTERVAL '1' MONTH",
    ),
    ("array_repeat(1, 3)", "[1, 1, 1]"),
    ("array_repeat('a', 0)", "[]"),
    ("array_repeat(1, -1)", "[]"),
    ("array_repeat(NULL, 2)", "[NULL, NULL]"),
    ("array_repeat(1, NULL)", "NULL"),
    ("array_repeat(array(1), 2)", "[[1], [1]]"),
    ("array_repeat(cast(NULL as int), 1)", "[NULL]"),
    ("cardinality(array(1,2))", "2"),
    ("cardinality(map(1,2))", "1"),
    ("cardinality(NULL)", "NULL"),
    ("cardinality(cast(NULL as array<int>))", "NULL"),
];

#[test]
fn rows_follow_spark() {
    let s = Session::new().unwrap();
    for (sql, expected) in ROWS {
        let got = run(&s, &format!("SELECT {sql}")).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, [(*expected).to_owned()], "{sql}");
    }
}

const ERRORS: &[(&str, &str)] = &[
    // Spark 4.2.0 and 4.3.0: a negation over 34 digits goes through a 34-digit `BigDecimal` and the
    // rounded value must fit the type (the same with ANSI off).
    (
        "abs(cast('-99999999999999999999999999999999999999' as decimal(38,0)))",
        "NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION",
    ),
    (
        "abs(cast('-9999999999999999999999999999.9999999999' as decimal(38,10)))",
        "NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION",
    ),
    (
        "-cast('99999999999999999999999999999999999998' as decimal(38,0))",
        "NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION",
    ),
    // Spark 4.2.0 and 4.3.0: `greatest`/`least` order their arguments, a map does not.
    (
        "greatest(map(1,2), map(1,3))",
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    ),
    (
        "least(map(1,2), map(1,3))",
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    ),
    ("array_max(1)", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"),
    (
        "array_max(array(map(1,2)))",
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    ),
    (
        "array_position(1, 1)",
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    ),
    ("array_position(NULL, 1)", "DATATYPE_MISMATCH.NULL_TYPE"),
    (
        "array_position(array(1,2), '2')",
        "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
    ),
    (
        "array_position(array(1,2), 2.0)",
        "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
    ),
    (
        "array_position(array(map(1,2)), NULL)",
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    ),
    (
        "array_remove(1, 1)",
        "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
    ),
    (
        "array_remove(NULL, 1)",
        "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
    ),
    (
        "array_remove(array(map(1,2)), map(1,2))",
        "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
    ),
    (
        "array_repeat(1, '2')",
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    ),
    (
        "array_repeat(1, cast(2 as bigint))",
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    ),
    (
        "array_repeat(1, 3.0)",
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
    ),
    ("cardinality(1)", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"),
];

#[test]
fn errors_follow_spark() {
    let s = Session::new().unwrap();
    for (sql, class) in ERRORS {
        let sql = format!("SELECT {sql}");
        let err = match block_on(s.sql(&sql)) {
            Ok(df) => block_on(df.collect()).expect_err(&sql),
            Err(e) => e,
        };
        assert_eq!(err.error_class().name(), *class, "{sql}: {err}");
    }
}

/// Spark 4.2.0 and 4.3.0 fold a call of constants at analysis: a bad constant charset fails over
/// no rows, and a column argument (or a null one) does not.
#[test]
fn constant_charset_fails_over_no_rows() {
    let s = Session::new().unwrap();
    for sql in [
        "SELECT encode('a', 'bogus') FROM range(0)",
        "SELECT decode(X'61', 'bogus') FROM range(0)",
        "SELECT decode(encode('a', 'utf-8'), 'bogus') FROM range(0)",
        "SELECT encode(concat('a', 'b'), 'bogus') FROM range(0)",
        "SELECT encode('a', concat('bo', 'gus')) FROM range(0)",
        "SELECT decode(encode('a', 'bogus'), 'utf-8') FROM range(0)",
        "SELECT id FROM range(0) WHERE encode(concat('a', 'b'), 'bogus') IS NULL",
    ] {
        let err = match block_on(s.sql(sql)) {
            Ok(df) => block_on(df.collect()).expect_err(sql),
            Err(e) => e,
        };
        assert_eq!(
            err.error_class().name(),
            "INVALID_PARAMETER_VALUE.CHARSET",
            "{sql}: {err}"
        );
    }
    for sql in [
        "SELECT encode(cast(id as string), 'bogus') FROM range(0)",
        "SELECT encode('a', null) FROM range(0)",
        "SELECT encode(concat('a', null), 'bogus') FROM range(0)",
        "SELECT encode(cast(rand() as string), 'bogus') FROM range(0)",
    ] {
        assert!(run(&s, sql).unwrap().is_empty(), "{sql}");
    }
    // A constant that has its one value only over a row still folds.
    let sql = "SELECT encode(cast(abs((1.0D / 1.0D) / 1.0D) as string), 'utf-8') FROM range(3)";
    assert_eq!(run(&s, sql).expect(sql).len(), 3, "{sql}");
    // The constant is evaluated, so its own error comes first.
    let sql = "SELECT encode(cast(1/0 as string), 'bogus') FROM range(0)";
    let err = run(&s, sql).expect_err(sql);
    assert_eq!(err.error_class().name(), "DIVIDE_BY_ZERO", "{err}");
}

/// A branch of a conditional that no row takes does not fail the query (Spark 4.2.0, both modes).
#[test]
fn constant_charset_in_an_untaken_branch_is_not_checked() {
    let s = Session::new().unwrap();
    for (sql, want) in [
        (
            "SELECT case when id > 5 then decode(encode('a', 'bogus'), 'utf-8') end FROM range(1)",
            "NULL",
        ),
        (
            "SELECT if(id > 5, decode(encode('a', 'utf-8'), 'bogus'), 'z') FROM range(1)",
            "z",
        ),
        (
            "SELECT coalesce(cast(id as string), decode(X'61', 'bogus')) FROM range(1)",
            "0",
        ),
    ] {
        assert_eq!(run(&s, sql).unwrap(), [want], "{sql}");
    }
    let sql = "SELECT case when id >= 0 then encode('a', 'bogus') end FROM range(1)";
    let err = run(&s, sql).expect_err(sql);
    assert_eq!(
        err.error_class().name(),
        "INVALID_PARAMETER_VALUE.CHARSET",
        "{err}"
    );
}

/// What Spark 4.2.0 refuses at analysis, as `(ANSI, legacy)` classes (`None`: it runs).
#[test]
fn analysis_checks_follow_spark_in_both_modes() {
    const ARRAY: Option<&str> = Some("DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES");
    const PAIR: Option<&str> = Some("DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES");
    const NULL: Option<&str> = Some("DATATYPE_MISMATCH.NULL_TYPE");
    const STACK: Option<&str> = Some("DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES");
    const INPUT: Option<&str> = Some("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE");
    let int = "named_struct('a', 1)";
    let double = "named_struct('a', 1.5D)";
    let cases = [
        ("array_position(array(null), null)".to_owned(), NULL, NULL),
        ("array_position(array(1), null)".to_owned(), None, None),
        ("array_position(array(null), 1)".to_owned(), None, None),
        ("array_remove(array(null), null)".to_owned(), None, None),
        (
            format!("array_position(array({int}), {double})"),
            None,
            ARRAY,
        ),
        (format!("array_remove(array({double}), {int})"), None, ARRAY),
        (format!("array_append(array({int}), {double})"), None, ARRAY),
        (
            format!("array_insert(array({int}), 1, {double})"),
            None,
            ARRAY,
        ),
        (
            format!("array_union(array({int}), array({double}))"),
            None,
            PAIR,
        ),
        (
            format!("array_position(array(array({int})), array({double}))"),
            None,
            ARRAY,
        ),
        (
            format!("array_append(array({int}), named_struct('A', 2))"),
            None,
            None,
        ),
        ("stack(3, null, 1, 'x')".to_owned(), STACK, STACK),
        ("stack(2, 1, cast(null as void))".to_owned(), STACK, STACK),
        ("stack(2, null, 1)".to_owned(), None, None),
        ("concat(make_interval(0, 1), '')".to_owned(), None, INPUT),
    ];
    for (ansi, mode) in [(true, "true"), (false, "false")] {
        let s = Session::new().unwrap();
        run(&s, &format!("SET spark.sql.ansi.enabled = {mode}")).unwrap();
        for (expr, in_ansi, in_legacy) in &cases {
            let want = if ansi { in_ansi } else { in_legacy };
            let got = run(&s, &format!("SELECT {expr}"));
            let class = got.as_ref().err().map(|e| e.error_class().name());
            assert_eq!(class, *want, "ansi={mode} {expr}: {got:?}");
        }
    }
}

#[test]
fn rows_over_columns() {
    let s = Session::new().unwrap();
    let got = run(
        &s,
        "SELECT array_position(a, v) FROM VALUES (array(1,2), 2), (NULL, 1), (array(3), NULL), (array(5,6), 6) t(a, v)",
    )
    .unwrap();
    assert_eq!(got, ["2", "NULL", "NULL", "2"]);
    let got = run(
        &s,
        "SELECT array_max(a) FROM VALUES (array(1,9,3)), (NULL), (array()), (array(4,NULL)) t(a)",
    )
    .unwrap();
    assert_eq!(got, ["9", "NULL", "NULL", "4"]);
    let got = run(
        &s,
        "SELECT array_repeat(x, n) FROM VALUES ('a', 2), ('b', 0), (NULL, 1) t(x, n)",
    )
    .unwrap();
    assert_eq!(got, ["[a, a]", "[]", "[NULL]"]);
    let got = run(
        &s,
        "SELECT array_remove(a, v) FROM VALUES (array(1,2,1), 1), (array(3,4), 9) t(a, v)",
    )
    .unwrap();
    assert_eq!(got, ["[2]", "[3, 4]"]);
}

/// `cardinality` is `size`: a NULL is `-1` with ANSI off (Spark 4.2.0).
#[test]
fn cardinality_follows_size_without_ansi() {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "false").unwrap();
    for sql in [
        "cardinality(NULL)",
        "cardinality(cast(NULL as array<int>))",
        "size(NULL)",
    ] {
        let got = run(&s, &format!("SELECT {sql}")).unwrap();
        assert_eq!(got, ["-1"], "{sql}");
    }
}

/// An `INT` array and a `FLOAT` item meet at `FLOAT`, with ANSI on or off.
#[test]
fn array_remove_meets_int_and_float_at_float() {
    let s = Session::new().unwrap();
    for ansi in ["true", "false"] {
        s.conf().set("spark.sql.ansi.enabled", ansi).unwrap();
        let got = run(
            &s,
            "SELECT typeof(array_remove(array(1, 2), cast(1 as float)))",
        )
        .unwrap();
        assert_eq!(got, ["array<float>"], "ansi={ansi}");
    }
}

/// A count past what one array can hold is refused before allocating.
#[test]
fn array_repeat_refuses_a_huge_count() {
    let s = Session::new().unwrap();
    let err = run(&s, "SELECT array_repeat(1, 2147483647)").unwrap_err();
    assert!(
        matches!(
            err.error_class().name(),
            "COLLECTION_SIZE_LIMIT_EXCEEDED.FUNCTION" | "COLLECTION_SIZE_LIMIT_EXCEEDED.INITIALIZE"
        ),
        "{err}"
    );
}
