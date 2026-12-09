// SPDX-License-Identifier: Apache-2.0
//! The argument order of Spark's null-intolerant expressions (acceptance R1-D-10): a NULL argument stops the
//! evaluation of the later ones, so an error in one of them never surfaces on that row, while an error in an
//! argument before the NULL one does. `try_divide` and `try_mod` evaluate the divisor first. Every expectation is
//! the answer of a Spark 4.3.0 run (ANSI on, the row `s = 'x'` and NULL `d`, `n`, `dt`, `a`; code-generated, after
//! a repartition so the optimizer folds nothing).
#![cfg(test)]

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_session::Session;

/// `(expression, Spark's answer)`: `NULL`, a value, or `ERR:<error class>`.
#[rustfmt::skip]
const SPARK: &[(&str, &str)] = &[
    ("try_add(d,cast(s as int))", "NULL"),
    ("try_add(cast(s as int),d)", "ERR:CAST_INVALID_INPUT"),
    ("try_subtract(d,cast(s as int))", "NULL"),
    ("try_subtract(cast(s as int),d)", "ERR:CAST_INVALID_INPUT"),
    ("try_multiply(d,cast(s as int))", "NULL"),
    ("try_multiply(cast(s as int),d)", "ERR:CAST_INVALID_INPUT"),
    ("try_divide(d,cast(s as int))", "ERR:CAST_INVALID_INPUT"),
    ("try_divide(cast(s as int),d)", "NULL"),
    ("try_mod(d,cast(s as int))", "ERR:CAST_INVALID_INPUT"),
    ("try_mod(cast(s as int),d)", "NULL"),
    ("try_divide(cast(s as int),0)", "NULL"),
    ("try_mod(cast(s as int),0)", "NULL"),
    ("d in (cast(s as int))", "NULL"),
    ("d in (1,cast(s as int))", "NULL"),
    ("d not in (cast(s as int))", "NULL"),
    ("cast(s as int) in (d)", "ERR:CAST_INVALID_INPUT"),
    ("d in (d, cast(s as int))", "NULL"),
    ("1 in (1,cast(s as int))", "true"),
    ("1 in (d,2,cast(s as int))", "ERR:CAST_INVALID_INPUT"),
    ("(s = 'x') in ((d in (cast(s as int))), true)", "true"),
    ("(s = 'x') not in ((d not in (cast(s as int))), false)", "NULL"),
    ("(s = 'x') in ((d in (cast(s as int))), false)", "NULL"),
    ("(s = 'x') in (true, (d in (1, cast(s as int))))", "true"),
    ("d between cast(s as int) and 2", "NULL"),
    ("d between 1 and cast(s as int)", "NULL"),
    ("1 between 2 and cast(s as int)", "false"),
    ("substring(n,cast(s as int),1)", "NULL"),
    ("substring('abc',d,cast(s as int))", "NULL"),
    ("substring('abc',cast(s as int),d)", "ERR:CAST_INVALID_INPUT"),
    ("substr(n,1,cast(s as int))", "NULL"),
    ("make_date(d,cast(s as int),1)", "NULL"),
    ("make_date(2000,d,cast(s as int))", "NULL"),
    ("make_date(cast(s as int),d,1)", "ERR:CAST_INVALID_INPUT"),
    ("repeat(n,cast(s as int))", "NULL"),
    ("repeat(cast(cast(s as int) as string),d)", "ERR:CAST_INVALID_INPUT"),
    ("lpad(n,cast(s as int),'a')", "NULL"),
    ("lpad('a',d,cast(cast(s as int) as string))", "NULL"),
    ("lpad(cast(cast(s as int) as string),d,'a')", "ERR:CAST_INVALID_INPUT"),
    ("rpad(n,cast(s as int),'a')", "NULL"),
    ("rpad('a',d,cast(cast(s as int) as string))", "NULL"),
    ("left(n,cast(s as int))", "NULL"),
    ("left(cast(cast(s as int) as string),d)", "ERR:CAST_INVALID_INPUT"),
    ("right(n,cast(s as int))", "NULL"),
    ("right(cast(cast(s as int) as string),d)", "ERR:CAST_INVALID_INPUT"),
    ("split_part(n,cast(cast(s as int) as string),1)", "NULL"),
    ("split_part('a',n,cast(s as int))", "NULL"),
    ("split_part(cast(cast(s as int) as string),n,1)", "ERR:CAST_INVALID_INPUT"),
    ("regexp_replace(n,cast(cast(s as int) as string),'b')", "NULL"),
    ("regexp_replace('a',n,cast(cast(s as int) as string))", "NULL"),
    ("regexp_replace(cast(cast(s as int) as string),n,'b')", "ERR:CAST_INVALID_INPUT"),
    ("array_contains(a,cast(s as int))", "NULL"),
    ("array_contains(array(cast(s as int)),d)", "ERR:CAST_INVALID_INPUT"),
    ("n like cast(cast(s as int) as string)", "NULL"),
    ("cast(cast(s as int) as string) like n", "ERR:CAST_INVALID_INPUT"),
    ("n rlike cast(cast(s as int) as string)", "NULL"),
    ("cast(cast(s as int) as string) rlike n", "ERR:CAST_INVALID_INPUT"),
    ("n ilike cast(cast(s as int) as string)", "NULL"),
    ("timestamp_seconds(d) + make_interval(0,0,0,cast(s as int))", "NULL"),
    ("make_interval(0,0,0,cast(s as int),d)", "ERR:CAST_INVALID_INPUT"),
    ("cast(n as timestamp) + make_interval(0,0,0,cast(s as int))", "NULL"),
    ("dt + make_interval(0,0,0,cast(s as int))", "NULL"),
    ("locate(n,cast(cast(s as int) as string))", "NULL"),
    ("locate(cast(cast(s as int) as string),n)", "ERR:CAST_INVALID_INPUT"),
    ("locate('a',n,cast(s as int))", "ERR:CAST_INVALID_INPUT"),
    ("instr(n,cast(cast(s as int) as string))", "NULL"),
    ("translate(n,cast(cast(s as int) as string),'a')", "NULL"),
    ("replace(n,cast(cast(s as int) as string),'a')", "NULL"),
    ("replace('a',n,cast(cast(s as int) as string))", "NULL"),
    ("split(n,cast(cast(s as int) as string))", "NULL"),
    ("concat(n,cast(cast(s as int) as string))", "NULL"),
    ("concat(cast(cast(s as int) as string),n)", "ERR:CAST_INVALID_INPUT"),
    ("concat_ws(',',n,cast(cast(s as int) as string))", "ERR:CAST_INVALID_INPUT"),
    ("greatest(d,cast(s as int))", "ERR:CAST_INVALID_INPUT"),
    ("nvl2(d,cast(s as int),1)", "1"),
    ("if(d is null,1,cast(s as int))", "1"),
    ("overlay(n placing cast(cast(s as int) as string) from 1)", "NULL"),
    ("overlay('a' placing n from cast(s as int))", "NULL"),
    ("overlay('a' placing 'b' from d for cast(s as int))", "NULL"),
    ("conv(n,cast(s as int),2)", "NULL"),
    ("conv('1',d,cast(s as int))", "NULL"),
    ("width_bucket(d,cast(s as int),2,3)", "NULL"),
    ("width_bucket(1,d,cast(s as int),3)", "NULL"),
    ("sequence(d,cast(s as int))", "NULL"),
    ("sequence(1,d,cast(s as int))", "NULL"),
    ("slice(a,cast(s as int),1)", "NULL"),
    ("slice(array(1),d,cast(s as int))", "NULL"),
    ("element_at(a,cast(s as int))", "NULL"),
    ("array_position(a,cast(s as int))", "NULL"),
    ("array_append(a,cast(s as int))", "NULL"),
    ("array_remove(a,cast(s as int))", "NULL"),
    ("make_timestamp(d,cast(s as int),1,1,1,1)", "NULL"),
    ("next_day(dt,cast(cast(s as int) as string))", "NULL"),
    ("trunc(dt,cast(cast(s as int) as string))", "NULL"),
    ("date_trunc(n,cast(s as timestamp))", "NULL"),
    ("date_format(dt,cast(cast(s as int) as string))", "NULL"),
    ("from_unixtime(d,cast(cast(s as int) as string))", "NULL"),
    ("months_between(dt,cast(s as date))", "NULL"),
    ("find_in_set(n,cast(cast(s as int) as string))", "NULL"),
    ("levenshtein(n,cast(cast(s as int) as string))", "NULL"),
    ("format_number(d,cast(s as int))", "NULL"),
    ("shiftleft(d,cast(s as int))", "NULL"),
    ("to_date(n,cast(cast(s as int) as string))", "NULL"),
    ("substring_index(n,cast(cast(s as int) as string),1)", "NULL"),
    ("substring_index('a',n,cast(s as int))", "NULL"),
    // Spark 4.2.0 run: a NULL literal value is NULL without its list.
    ("cast(null as int) in (cast(s as int))", "NULL"),
];

/// From a Spark 4.2.0 run (`StringLocate.eval`; CodeRabbit on #1128): `locate` reads its start first
/// and returns 0 at a NULL one without evaluating `substr` or `str`; a non-NULL start does not stop
/// them.
#[rustfmt::skip]
const LOCATE_START: &[(&str, &str)] = &[
    ("locate(cast(cast(s as int) as string), 'a', null)", "0"),
    ("locate('a', cast(cast(s as int) as string), cast(null as int))", "0"),
    ("locate(cast(cast(s as int) as string), 'a', 1)", "ERR:CAST_INVALID_INPUT"),
];

fn session() -> Session {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "true").unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("d", DataType::Int32, true),
        Field::new("n", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("x")])),
        Arc::new(Int32Array::from(vec![None::<i32>])),
        Arc::new(StringArray::from(vec![None::<&str>])),
    ];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    s.register_batches("base", schema, vec![batch]).unwrap();
    // `dt` and `a` are NULL on the row without being the NULL literal.
    block_on(s.sql(
        "create temp view t as select s, d, n, cast(n as date) as dt, \
         if(d is null, cast(null as array<int>), array(d)) as a from base",
    ))
    .unwrap();
    s
}

fn answer(s: &Session, expr: &str) -> String {
    // `IS NULL` keeps the result renderable whatever its type.
    let sql = format!("select cast(({expr}) is null as string), ({expr}) from t");
    let batches = block_on(s.sql(&sql)).and_then(|df| block_on(df.collect()));
    match batches {
        Err(e) => format!("ERR:{}", e.error_class().name()),
        Ok(batches) => {
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 1, "{expr}: one row in, one row out");
            let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
            if batch.column(1).is_null(0) {
                return "NULL".to_owned();
            }
            arrow_cast::display::array_value_to_string(batch.column(1), 0).unwrap()
        }
    }
}

/// A batch with a NULL row and a non-NULL row: the NULL row stops the later arguments, the other
/// row is still evaluated: `NULL`, then `substring('abc', 1, 2)`, `ab`.
#[test]
fn a_null_row_does_not_skip_the_other_rows_of_its_batch() {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "true").unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![None, Some(1)])),
        Arc::new(StringArray::from(vec![Some("x"), Some("2")])),
    ];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    s.register_batches("m", schema, vec![batch]).unwrap();
    let batches = block_on(
        block_on(s.sql("select substring('abc', d, cast(s as int)) from m"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    let got: Vec<Option<String>> = batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            (0..b.num_rows())
                .map(|i| {
                    (!c.is_null(i))
                        .then(|| arrow_cast::display::array_value_to_string(c, i).unwrap())
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(got, vec![None, Some("ab".to_owned())]);
}

/// The rows of a batch as display strings (`None` for NULL), first column.
fn column_of(s: &Session, sql: &str) -> Vec<Option<String>> {
    let batches = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            (0..b.num_rows())
                .map(|i| {
                    (!c.is_null(i))
                        .then(|| arrow_cast::display::array_value_to_string(c, i).unwrap())
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Several rows in one batch (Spark 4.2.0 run, ANSI on): an IN's NULL value rows skip the list
/// while the others evaluate it, and a second argument NULL on other rows than the first narrows
/// the rows the third is evaluated on.
#[test]
fn null_rows_of_a_batch_narrow_the_later_arguments() {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "true").unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Int32, true),
        Field::new("y", DataType::Int32, true),
        Field::new("mo", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![None, Some(1), Some(2)])),
        Arc::new(Int32Array::from(vec![None, Some(2000), Some(2000)])),
        Arc::new(Int32Array::from(vec![Some(1), None, Some(1)])),
        Arc::new(StringArray::from(vec![Some("x"), Some("1"), Some("1")])),
    ];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    s.register_batches("m", schema, vec![batch]).unwrap();
    let some = |v: &str| Some(v.to_owned());
    assert_eq!(
        column_of(&s, "select d in (cast(s as int)) from m"),
        vec![None, some("true"), some("false")]
    );
    assert_eq!(
        column_of(&s, "select d not in (cast(s as int)) from m"),
        vec![None, some("false"), some("true")]
    );
    // Row 0: `y` NULL; row 1: `mo` NULL; only row 2 casts `s` ('1').
    assert_eq!(
        column_of(&s, "select make_date(y, mo, cast(s as int) + 1) from m"),
        vec![None, None, some("2000-01-02")]
    );
}

#[test]
fn a_null_argument_stops_the_later_ones() {
    let s = session();
    let different: Vec<String> = SPARK
        .iter()
        .chain(LOCATE_START)
        .filter_map(|(expr, spark)| {
            let ours = answer(&s, expr);
            (ours != *spark).then(|| format!("{expr}: Spark {spark}, Krishiv {ours}"))
        })
        .collect();
    assert!(different.is_empty(), "{}", different.join("\n"));
}

/// A nondeterministic first argument that is NULL on a row still stops the later arguments there
/// (Spark 4.2.0's `Substring` is null-intolerant and code-generated left to right; a Spark 4.2.0 run
/// gives NULL; CodeRabbit on #1128). Selected once: two copies would share `CAST(s AS INT)` as a common
/// subexpression, which `rand` keeps out of the whole call.
#[test]
fn a_nondeterministic_null_first_argument_stops_the_later_ones() {
    let s = session();
    let batches = block_on(
        block_on(s.sql("select substring(if(rand(7) < 2, n, 'a'), cast(s as int), 1) from t"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 1);
    let b = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    assert!(b.column(0).is_null(0));
}
