// SPDX-License-Identifier: Apache-2.0
//! The operand order of Spark's `DivModLike.eval` (`/`, `%`, `div`, `pmod`): the divisor is evaluated first, and the
//! left operand only where the divisor is set and, without ANSI mode, not zero (Spark 4.2.0,
//! `arithmetic.scala`). So an error in the left operand never surfaces where the divisor is NULL; a zero divisor over
//! a NULL left value is NULL (no error); and a zero divisor over a failing left operand raises the left error, not
//! the division by zero. The expectations are the answers of a real Spark 4.2.0 run of the same expressions over
//! the same rows (`s`, `l`), one row per query, ANSI on and off.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_session::Session;

/// The rows `k`: `(s, l)`.
const ROWS: [(Option<&str>, Option<i64>); 6] = [
    (Some("x"), None),    // 0: the divisor is NULL, the left cast would fail
    (Some("x"), Some(2)), // 1: the left cast fails
    (None, Some(0)),      // 2: the left is NULL, the divisor is zero
    (Some("x"), Some(0)), // 3: the left cast fails, the divisor is zero
    (Some("7"), Some(0)), // 4: a good left, the divisor is zero
    (Some("7"), Some(2)), // 5: a good row
];

const OPS: [(&str, &str); 4] = [
    ("/", "CAST(s AS BIGINT) / l"),
    ("%", "CAST(s AS BIGINT) % l"),
    ("div", "CAST(s AS BIGINT) div l"),
    ("pmod", "pmod(CAST(s AS BIGINT), l)"),
];

/// `(ansi, operator, k, Spark's answer)`: a value, `NULL`, or `ERR:<error class>`.
#[rustfmt::skip]
const SPARK: &[(bool, &str, i32, &str)] = &[
        (true, "/", 0, "NULL"),
        (true, "/", 1, "ERR:CAST_INVALID_INPUT"),
        (true, "/", 2, "NULL"),
        (true, "/", 3, "ERR:CAST_INVALID_INPUT"),
        (true, "/", 4, "ERR:DIVIDE_BY_ZERO"),
        (true, "/", 5, "3.5"),
        (true, "%", 0, "NULL"),
        (true, "%", 1, "ERR:CAST_INVALID_INPUT"),
        (true, "%", 2, "NULL"),
        (true, "%", 3, "ERR:CAST_INVALID_INPUT"),
        (true, "%", 4, "ERR:REMAINDER_BY_ZERO"),
        (true, "%", 5, "1"),
        (true, "div", 0, "NULL"),
        (true, "div", 1, "ERR:CAST_INVALID_INPUT"),
        (true, "div", 2, "NULL"),
        (true, "div", 3, "ERR:CAST_INVALID_INPUT"),
        (true, "div", 4, "ERR:DIVIDE_BY_ZERO"),
        (true, "div", 5, "3"),
        (true, "pmod", 0, "NULL"),
        (true, "pmod", 1, "ERR:CAST_INVALID_INPUT"),
        (true, "pmod", 2, "NULL"),
        (true, "pmod", 3, "ERR:CAST_INVALID_INPUT"),
        (true, "pmod", 4, "ERR:REMAINDER_BY_ZERO"),
        (true, "pmod", 5, "1"),
        (false, "/", 0, "NULL"),
        (false, "/", 1, "NULL"),
        (false, "/", 2, "NULL"),
        (false, "/", 3, "NULL"),
        (false, "/", 4, "NULL"),
        (false, "/", 5, "3.5"),
        (false, "%", 0, "NULL"),
        (false, "%", 1, "NULL"),
        (false, "%", 2, "NULL"),
        (false, "%", 3, "NULL"),
        (false, "%", 4, "NULL"),
        (false, "%", 5, "1"),
        (false, "div", 0, "NULL"),
        (false, "div", 1, "NULL"),
        (false, "div", 2, "NULL"),
        (false, "div", 3, "NULL"),
        (false, "div", 4, "NULL"),
        (false, "div", 5, "3"),
        (false, "pmod", 0, "NULL"),
        (false, "pmod", 1, "NULL"),
        (false, "pmod", 2, "NULL"),
        (false, "pmod", 3, "NULL"),
        (false, "pmod", 4, "NULL"),
        (false, "pmod", 5, "1"),
];

fn session(ansi: bool) -> Session {
    let s = Session::new().unwrap();
    s.conf()
        .set(
            "spark.sql.ansi.enabled",
            if ansi { "true" } else { "false" },
        )
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("l", DataType::Int64, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter_values(0..6)),
        Arc::new(StringArray::from_iter(ROWS.iter().map(|r| r.0))),
        Arc::new(Int64Array::from_iter(ROWS.iter().map(|r| r.1))),
    ];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    s
}

/// The answer of `expr` over row `k`, in the notation of [`SPARK`].
fn answer(s: &Session, expr: &str, k: i32) -> String {
    let sql = format!("SELECT CAST({expr} AS STRING) FROM t WHERE k = {k}");
    match futures::executor::block_on(async { s.sql(&sql).await?.collect().await }) {
        Ok(batches) => {
            let a = batches[0].column(0);
            let a = a.as_string_view();
            if a.is_null(0) {
                "NULL".to_owned()
            } else {
                a.value(0).to_owned()
            }
        }
        Err(e) => format!("ERR:{}", e.error_class().name()),
    }
}

#[test]
fn division_follows_sparks_operand_order() {
    let mut wrong = Vec::new();
    for ansi in [true, false] {
        let s = session(ansi);
        for (op, expr) in OPS {
            for k in 0..6 {
                let want = SPARK
                    .iter()
                    .find(|(a, o, kk, _)| *a == ansi && *o == op && *kk == k)
                    .map(|r| r.3)
                    .unwrap();
                let got = answer(&s, expr, k);
                if got != want {
                    wrong.push(format!("ansi={ansi} {op} row {k}: Spark {want}, got {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(SPARK.len(), 2 * OPS.len() * ROWS.len());
}

/// The rows of the first table, from `range(6)`, so the same text runs on Spark (generated code over a range) and here.
const RANGE_TABLE: &str = "(SELECT id AS k, CASE id WHEN 0 THEN 'x' WHEN 1 THEN 'x' WHEN 2 THEN NULL \
    WHEN 3 THEN 'x' ELSE '7' END AS s, CASE id WHEN 0 THEN NULL WHEN 1 THEN 2 WHEN 4 THEN 0 WHEN 2 THEN 0 \
    WHEN 3 THEN 0 ELSE 2 END AS l FROM range(6))";

/// `(name, expression, rows)`: batches that mix skipped and evaluated rows, decimal, double (`-0.0`) and scalar
/// divisors, a divisor that fails over a NULL left value, and intervals (`interval / number` is not a `DivModLike`:
/// left first, and a zero divisor raises in both modes).
const CASES: [(&str, &str, &str); 18] = [
    ("mixed_batch_div", "CAST(s AS BIGINT) / l", "k IN (0, 2, 5)"),
    (
        "mixed_batch_pmod",
        "pmod(CAST(s AS BIGINT), l)",
        "k IN (0, 2, 5)",
    ),
    (
        "mixed_batch_zero_and_good",
        "CAST(s AS BIGINT) % l",
        "k IN (2, 4, 5)",
    ),
    (
        "decimal_divisor",
        "CAST(s AS DECIMAL(10,2)) / CAST(l AS DECIMAL(10,2))",
        "k IN (0)",
    ),
    (
        "decimal_divisor_left_fails",
        "CAST(s AS DECIMAL(10,2)) / CAST(l AS DECIMAL(10,2))",
        "k IN (1)",
    ),
    (
        "decimal_divisor_zero",
        "CAST(s AS DECIMAL(10,2)) / CAST(l AS DECIMAL(10,2))",
        "k IN (4)",
    ),
    (
        "decimal_divisor_good",
        "CAST(s AS DECIMAL(10,2)) / CAST(l AS DECIMAL(10,2))",
        "k IN (5)",
    ),
    (
        "negative_zero_double",
        "CAST(s AS DOUBLE) / (CAST(l AS DOUBLE) * -1.0D)",
        "k IN (4)",
    ),
    (
        "negative_zero_double_good",
        "CAST(s AS DOUBLE) / (CAST(l AS DOUBLE) * -1.0D)",
        "k IN (5)",
    ),
    ("scalar_zero_divisor", "CAST(s AS BIGINT) / 0", "k IN (2)"),
    (
        "scalar_zero_divisor_left_fails",
        "CAST(s AS BIGINT) / 0",
        "k IN (3)",
    ),
    (
        "scalar_zero_divisor_good",
        "CAST(s AS BIGINT) / 0",
        "k IN (4)",
    ),
    (
        "scalar_null_divisor",
        "CAST(s AS BIGINT) div CAST(NULL AS BIGINT)",
        "k IN (0, 1, 3)",
    ),
    (
        "divisor_fails_on_null_left",
        "CAST(nullif(s, s) AS BIGINT) div CAST('y' AS BIGINT)",
        "k IN (0)",
    ),
    (
        "interval_divided_by_zero",
        "CAST(CAST(k AS BIGINT) AS INTERVAL DAY) / l",
        "k IN (4)",
    ),
    (
        "interval_divided_by_null",
        "CAST(CAST(k AS BIGINT) AS INTERVAL DAY) / l",
        "k IN (0)",
    ),
    (
        "interval_div_zero",
        "CAST(CAST(k AS BIGINT) AS INTERVAL DAY) div CAST(CAST(l AS BIGINT) AS INTERVAL DAY)",
        "k IN (4)",
    ),
    (
        "interval_div_good",
        "CAST(CAST(k AS BIGINT) AS INTERVAL DAY) div CAST(CAST(l AS BIGINT) AS INTERVAL DAY)",
        "k IN (5)",
    ),
];

/// `(ansi, case, Spark's answer)`: the rows joined by `|`, or `ERR:<error class>`.
#[rustfmt::skip]
const SPARK_CASES: &[(bool, &str, &str)] = &[
        (true, "mixed_batch_div", "NULL|NULL|3.5"),
        (true, "mixed_batch_pmod", "NULL|NULL|1"),
        (true, "mixed_batch_zero_and_good", "ERR:REMAINDER_BY_ZERO"),
        (true, "decimal_divisor", "NULL"),
        (true, "decimal_divisor_left_fails", "ERR:CAST_INVALID_INPUT"),
        (true, "decimal_divisor_zero", "ERR:DIVIDE_BY_ZERO"),
        (true, "decimal_divisor_good", "3.5000000000000"),
        (true, "negative_zero_double", "ERR:DIVIDE_BY_ZERO"),
        (true, "negative_zero_double_good", "-3.5"),
        (true, "scalar_zero_divisor", "NULL"),
        (true, "scalar_zero_divisor_left_fails", "ERR:CAST_INVALID_INPUT"),
        (true, "scalar_zero_divisor_good", "ERR:DIVIDE_BY_ZERO"),
        (true, "scalar_null_divisor", "NULL|NULL|NULL"),
        (true, "divisor_fails_on_null_left", "ERR:CAST_INVALID_INPUT"),
        (true, "interval_divided_by_zero", "ERR:INTERVAL_DIVIDED_BY_ZERO"),
        (true, "interval_divided_by_null", "NULL"),
        (true, "interval_div_zero", "ERR:DIVIDE_BY_ZERO"),
        (true, "interval_div_good", "2"),
        (false, "mixed_batch_div", "NULL|NULL|3.5"),
        (false, "mixed_batch_pmod", "NULL|NULL|1"),
        (false, "mixed_batch_zero_and_good", "NULL|NULL|1"),
        (false, "decimal_divisor", "NULL"),
        (false, "decimal_divisor_left_fails", "NULL"),
        (false, "decimal_divisor_zero", "NULL"),
        (false, "decimal_divisor_good", "3.5000000000000"),
        (false, "negative_zero_double", "NULL"),
        (false, "negative_zero_double_good", "-3.5"),
        (false, "scalar_zero_divisor", "NULL"),
        (false, "scalar_zero_divisor_left_fails", "NULL"),
        (false, "scalar_zero_divisor_good", "NULL"),
        (false, "scalar_null_divisor", "NULL|NULL|NULL"),
        (false, "divisor_fails_on_null_left", "NULL"),
        (false, "interval_divided_by_zero", "ERR:INTERVAL_DIVIDED_BY_ZERO"),
        (false, "interval_divided_by_null", "NULL"),
        (false, "interval_div_zero", "NULL"),
        (false, "interval_div_good", "2"),
];

#[test]
fn division_cases_over_a_range_table_follow_spark() {
    let mut wrong = Vec::new();
    for ansi in [true, false] {
        let s = Session::new().unwrap();
        s.conf()
            .set(
                "spark.sql.ansi.enabled",
                if ansi { "true" } else { "false" },
            )
            .unwrap();
        for (name, expr, rows) in CASES {
            let want = SPARK_CASES
                .iter()
                .find(|(a, n, _)| *a == ansi && *n == name)
                .map(|r| r.2)
                .unwrap();
            let sql =
                format!("SELECT CAST({expr} AS STRING) FROM {RANGE_TABLE} WHERE {rows} ORDER BY k");
            let got =
                match futures::executor::block_on(async { s.sql(&sql).await?.collect().await }) {
                    Ok(batches) => {
                        let mut out = Vec::new();
                        for b in &batches {
                            let a = b.column(0).as_string_view();
                            out.extend((0..a.len()).map(|i| {
                                if a.is_null(i) {
                                    "NULL".to_owned()
                                } else {
                                    a.value(i).to_owned()
                                }
                            }));
                        }
                        out.join("|")
                    }
                    Err(e) => format!("ERR:{}", e.error_class().name()),
                };
            if got != want {
                wrong.push(format!("ansi={ansi} {name}: Spark {want}, got {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(SPARK_CASES.len(), 2 * CASES.len());
}

/// Operators over constants stay constant: `aes_encrypt` folds constant arguments to one initialisation vector, so
/// these as its input give one ciphertext over any number of rows (Spark 4.2.0: 1, ANSI on and off).
#[test]
fn operators_over_constants_stay_constant() {
    for expr in [
        "(1 / 1) / 1",
        "(1 / 1) % 1",
        // A function takes the nested constant: it computes one row and needs one value back.
        "abs((1.0D / 1.0D) / 1.0D)",
        "(1 + 1) + (1 / 1)",
        "TRY_CAST('2' AS INTERVAL DAY) / (1 / 1)",
        "(INTERVAL '1' DAY + INTERVAL '1' DAY) / 2",
    ] {
        for ansi in [true, false] {
            let s = Session::new().unwrap();
            s.conf()
                .set(
                    "spark.sql.ansi.enabled",
                    if ansi { "true" } else { "false" },
                )
                .unwrap();
            let sql = format!(
                "SELECT CAST(count(DISTINCT hex(aes_encrypt(CAST({expr} AS STRING), \
                 'abcdefghijklmnop'))) AS STRING) FROM range(10)"
            );
            let got =
                futures::executor::block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
            let a = got[0].column(0).as_string_view();
            assert_eq!(a.value(0), "1", "ansi={ansi} {expr}");
        }
    }
}

/// QA3-17: when both operands would raise, the divisor's error wins, with the operands from a `VALUES` row
/// (Spark 4.3.0: `DIVIDE_BY_ZERO` / `REMAINDER_BY_ZERO` for the first four, `CAST_INVALID_INPUT` for the last).
#[test]
fn a_raising_divisor_goes_before_a_raising_left_operand() {
    let s = Session::new().unwrap();
    let cases = [
        ("CAST(s AS INT) % (a / b)", "DIVIDE_BY_ZERO"),
        ("CAST(s AS INT) / (a % b)", "REMAINDER_BY_ZERO"),
        ("CAST(s AS INT) div (a % b)", "REMAINDER_BY_ZERO"),
        ("mod(CAST(s AS INT), a / b)", "DIVIDE_BY_ZERO"),
        ("(a / b) % CAST(s AS INT)", "CAST_INVALID_INPUT"),
    ];
    for (expr, class) in cases {
        let sql = format!("SELECT {expr} FROM VALUES ('a', 1, 0) v(s, a, b)");
        let got = match futures::executor::block_on(async { s.sql(&sql).await?.collect().await }) {
            Ok(_) => "OK".to_owned(),
            Err(e) => e.error_class().name().to_owned(),
        };
        assert_eq!(got, class, "{expr}");
    }
}

/// The same order over constants, where the divisor's error wins as well, and `mod` as `%` (Spark 4.2.0, ANSI on; every
/// one is NULL with ANSI off). Spark 3.5.9 and 4.0.0 use the same order, but `1 % 0` is their `DIVIDE_BY_ZERO`.
#[test]
fn a_raising_constant_divisor_goes_before_a_raising_left_operand() {
    let cases = [
        ("CAST('a' AS INT) % (1 / 0)", "DIVIDE_BY_ZERO"),
        ("mod(CAST('a' AS INT), 1 / 0)", "DIVIDE_BY_ZERO"),
        ("pmod(CAST('a' AS INT), 1 / 0)", "DIVIDE_BY_ZERO"),
        ("CAST('a' AS INT) / (1 % 0)", "REMAINDER_BY_ZERO"),
        ("CAST('a' AS INT) div (1 % 0)", "REMAINDER_BY_ZERO"),
        ("(1 / 0) % CAST('a' AS INT)", "CAST_INVALID_INPUT"),
        ("CAST('a' AS INT) / CAST(NULL AS INT)", "NULL"),
        // A plain zero is no error of its own: the left value is read first (the same on 3.5.9 and 4.0.0).
        ("CAST('a' AS INT) / 0", "CAST_INVALID_INPUT"),
        ("CAST('a' AS INT) % 0", "CAST_INVALID_INPUT"),
        ("CAST('a' AS INT) div 0", "CAST_INVALID_INPUT"),
        ("pmod(CAST('a' AS INT), 0)", "CAST_INVALID_INPUT"),
        ("try_divide(CAST('a' AS INT), NULL)", "NULL"),
        ("try_divide(CAST('a' AS INT), 0)", "NULL"),
        ("try_divide(CAST('a' AS INT), 1)", "CAST_INVALID_INPUT"),
        ("mod(CAST(s AS INT), z)", "NULL"),
    ];
    for ansi in [true, false] {
        let s = Session::new().unwrap();
        s.conf()
            .set(
                "spark.sql.ansi.enabled",
                if ansi { "true" } else { "false" },
            )
            .unwrap();
        for (expr, class) in cases {
            let sql = format!("SELECT {expr} FROM VALUES ('a', CAST(NULL AS INT)) v(s, z)");
            let got =
                match futures::executor::block_on(async { s.sql(&sql).await?.collect().await }) {
                    Ok(b) if b[0].column(0).is_null(0) => "NULL".to_owned(),
                    Ok(_) => "a value".to_owned(),
                    Err(e) => e.error_class().name().to_owned(),
                };
            assert_eq!(got, if ansi { class } else { "NULL" }, "ansi={ansi} {expr}");
        }
    }
}
