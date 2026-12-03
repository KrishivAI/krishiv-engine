// SPDX-License-Identifier: Apache-2.0
//! With `spark.sql.timeType.enabled` off (the default) Spark 4.2.0 and 4.3.0 still evaluate a `TIME` that is
//! produced, compared, combined, aggregated, grouped, sorted or shown, and refuse the written type and the time
//! functions (`TimeExpression`): SQL-26 and QA3-16, runs on the 4.2.0 and 4.3.0 images.
#![forbid(unsafe_code)]

use arrow_array::Array;
use futures::executor::block_on;
use krishiv_session::Session;

fn run(s: &Session, sql: &str) -> Result<String, String> {
    let df = block_on(s.sql(sql)).map_err(|e| e.error_class().name().to_owned())?;
    let b = block_on(df.collect()).map_err(|e| e.error_class().name().to_owned())?;
    let c = &b[0].columns()[0];
    Ok(if c.is_null(0) {
        "NULL".to_owned()
    } else {
        arrow_cast::display::array_value_to_string(c, 0).map_err(|e| e.to_string())?
    })
}

#[test]
fn evaluates_what_spark_evaluates_with_the_key_off() {
    let s = Session::new().unwrap();
    for q in [
        "SELECT current_time(3)",
        "SELECT current_time(0) IS NOT NULL",
        "SELECT typeof(current_time(3))",
        "SELECT TIME'12:00:00'",
        "SELECT TIME'12:00:00' < TIME'13:00:00'",
        "SELECT typeof(TIME'12:00:00')",
        "SELECT current_time(3) < current_time(3)",
        "SELECT CAST(current_time() AS STRING)",
        "SELECT * FROM (SELECT current_time(3) AS t)",
    ] {
        assert!(run(&s, q).is_ok(), "{q}: {:?}", run(&s, q));
    }
    assert_eq!(
        run(&s, "SELECT current_time(0) IS NOT NULL").unwrap(),
        "true"
    );
    assert_eq!(
        run(&s, "SELECT current_time(3) < current_time(3)").unwrap(),
        "false"
    );
    assert_eq!(run(&s, "SELECT typeof(TIME'12:00:00')").unwrap(), "time(6)");
    assert_eq!(
        run(&s, "SELECT typeof(current_time(3))").unwrap(),
        "time(3)"
    );
    assert_eq!(
        run(&s, "SELECT TIME'12:00:00' < TIME'13:00:00'").unwrap(),
        "true"
    );
}

#[test]
fn refuses_the_written_type_and_the_time_functions_with_the_key_off() {
    let s = Session::new().unwrap();
    for q in [
        "SELECT hour(current_time())",
        "SELECT CAST('12:00' AS TIME)",
        "SELECT hour(TIME'12:00:00')",
        "SELECT make_time(1, 2, 3)",
        "SELECT to_time('12:00')",
        "SELECT CAST(NULL AS TIME)",
        "SELECT time_trunc('HOUR', TIME'12:34:56')",
        // A field of a TIME lambda variable is gated as one of a column (review of #1133).
        "SELECT transform(array(TIME'12:00:00'), x -> hour(x))",
        // So is a field of a TIME scalar subquery (review of #1133 at f209d15d9).
        "SELECT hour((SELECT TIME'12:00:00'))",
        "SELECT extract(MINUTE FROM (SELECT TIME'12:34:56'))",
    ] {
        assert_eq!(run(&s, q).unwrap_err(), "UNSUPPORTED_TIME_TYPE", "{q}");
    }
}

/// A field of a TIME a SQL function returns is gated as one of a column (review of #1133 at f209d15d9;
/// the `EvalMode` arm itself is covered by the analyzer's unit test).
#[test]
fn refuses_a_field_of_a_time_sql_function_result_with_the_key_off() {
    let s = Session::new().unwrap();
    block_on(s.sql("CREATE TEMPORARY FUNCTION krishiv_t() RETURNS TIME RETURN TIME'12:34:56'"))
        .unwrap();
    assert_eq!(
        run(&s, "SELECT minute(krishiv_t())").unwrap_err(),
        "UNSUPPORTED_TIME_TYPE"
    );
}

/// The first column of the first row of each query: the Spark 4.2.0 and 4.3.0 answers with the key off
/// (QA3-16 run). `TIME` values print as Arrow prints them.
#[test]
fn combines_aggregates_groups_and_sorts_a_time_with_the_key_off() {
    let s = Session::new().unwrap();
    for (q, want) in [
        (
            "SELECT try_make_timestamp_ntz(DATE'2014-12-28', TIME'6:30:45')",
            "2014-12-28T06:30:45",
        ),
        (
            "SELECT make_timestamp_ntz(DATE'2014-12-28', TIME'6:30:45')",
            "2014-12-28T06:30:45",
        ),
        (
            "SELECT a FROM VALUES (TIME'10:00:00'), (TIME'09:00:00') v(a) ORDER BY a",
            "09:00:00",
        ),
        (
            "SELECT count(DISTINCT a) FROM VALUES (TIME'10:00:00') v(a)",
            "1",
        ),
        (
            "SELECT min(a) FROM VALUES (TIME'10:00:00') v(a)",
            "10:00:00",
        ),
        (
            "SELECT first(a) FROM VALUES (TIME'10:00:00') v(a)",
            "10:00:00",
        ),
        (
            "SELECT max_by(a, 1) FROM VALUES (TIME'10:00:00') v(a)",
            "10:00:00",
        ),
        ("SELECT CASE WHEN true THEN TIME'6:30:45' END", "06:30:45"),
        ("SELECT nvl(TIME'6:30:45', TIME'1:00:00')", "06:30:45"),
        ("SELECT coalesce(NULL, TIME'6:30:45')", "06:30:45"),
        (
            "SELECT a IN (TIME'10:00:00') FROM VALUES (TIME'10:00:00') v(a)",
            "true",
        ),
        (
            "SELECT array_contains(array(a), a) FROM VALUES (TIME'10:00:00') v(a)",
            "true",
        ),
        (
            "SELECT sort_array(array(a)) FROM VALUES (TIME'10:00:00') v(a)",
            "[10:00:00]",
        ),
        (
            "SELECT to_json(struct(TIME'6:30:45'))",
            "{\"col1\":\"06:30:45\"}",
        ),
        ("SELECT string(TIME'6:30:45')", "06:30:45"),
        (
            "SELECT a FROM VALUES (TIME'10:00:00'), (TIME'10:00:00') v(a) GROUP BY a",
            "10:00:00",
        ),
        (
            "SELECT count(*) FROM VALUES (TIME'10:00:00'), (TIME'10:00:00') v(a) GROUP BY a",
            "2",
        ),
        (
            "SELECT greatest(TIME'10:00:00', TIME'09:00:00')",
            "10:00:00",
        ),
        ("SELECT least(TIME'10:00:00', TIME'09:00:00')", "09:00:00"),
        (
            "SELECT map_keys(map(a, 1)) FROM VALUES (TIME'10:00:00') v(a)",
            "[10:00:00]",
        ),
        (
            "SELECT max(a) FROM VALUES (TIME'10:00:00'), (TIME'09:00:00') v(a)",
            "10:00:00",
        ),
        (
            "SELECT collect_list(a) FROM VALUES (TIME'10:00:00'), (TIME'09:00:00') v(a)",
            "[10:00:00, 09:00:00]",
        ),
        (
            "SELECT struct(a) FROM VALUES (TIME'10:00:00') v(a)",
            "{a: 10:00:00}",
        ),
        (
            "SELECT array(a, b) FROM VALUES (TIME'10:00:00', TIME'09:00:00') v(a, b)",
            "[10:00:00, 09:00:00]",
        ),
        (
            "SELECT map(a, b) FROM VALUES (TIME'10:00:00', TIME'09:00:00') v(a, b)",
            "{10:00:00: 09:00:00}",
        ),
        (
            "SELECT if(a > b, a, b) FROM VALUES (TIME'10:00:00', TIME'09:00:00') v(a, b)",
            "10:00:00",
        ),
        (
            "SELECT nullif(a, b) FROM VALUES (TIME'10:00:00', TIME'09:00:00') v(a, b)",
            "10:00:00",
        ),
        (
            "SELECT nullif(a, a) FROM VALUES (TIME'10:00:00') v(a)",
            "NULL",
        ),
    ] {
        assert_eq!(run(&s, q), Ok(want.to_owned()), "{q}");
    }
}

#[test]
fn refuses_time_arithmetic_and_a_time_function_inside_a_passing_call_with_the_key_off() {
    let s = Session::new().unwrap();
    for q in [
        "SELECT extract(hour FROM TIME'6:30:45')",
        "SELECT date_part('minute', TIME'6:30:45')",
        "SELECT minute(TIME'6:30:45')",
        "SELECT second(TIME'6:30:45')",
        "SELECT TIME'6:30:45' + INTERVAL '1' HOUR",
        "SELECT TIME'6:30:45' - TIME'1:00:00'",
        "SELECT time_diff('HOUR', TIME'1:00:00', TIME'6:30:45')",
        "SELECT greatest(make_time(1, 2, 3), make_time(2, 0, 0))",
        "SELECT time_to_seconds(TIME'6:30:45')",
        "SELECT time_from_seconds(10)",
        "SELECT try_to_time('12:00')",
    ] {
        assert_eq!(run(&s, q).unwrap_err(), "UNSUPPORTED_TIME_TYPE", "{q}");
    }
}

#[test]
fn set_shows_the_gate_as_spark_does() {
    let s = Session::new().unwrap();
    let shown = |s: &Session| {
        let df = block_on(s.sql("SET spark.sql.timeType.enabled")).unwrap();
        let b = block_on(df.collect()).unwrap();
        arrow_cast::display::array_value_to_string(&b[0].columns()[1], 0).unwrap()
    };
    assert_eq!(shown(&s), "false");
    block_on(s.sql("SET spark.sql.timeType.enabled=true")).unwrap();
    assert_eq!(shown(&s), "true");
    assert_eq!(
        run(&s, "SELECT greatest(TIME'10:00:00', TIME'09:00:00')"),
        Ok("10:00:00".to_owned())
    );
    assert_eq!(run(&s, "SELECT hour(TIME'10:00:00')"), Ok("10".to_owned()));
}

/// `make_timestamp`, `make_timestamp_ltz` and their `try_` forms take a `DATE` and a `TIME` with the key off
/// (Spark 4.2.0 and 4.3.0, session time zone UTC: 06:30:45 local, 14:30:45 for Los Angeles).
#[test]
fn builds_a_timestamp_from_a_date_and_a_time_with_the_key_off() {
    let s = Session::new().unwrap();
    run(&s, "SET spark.sql.session.timeZone=UTC").unwrap();
    for f in [
        "make_timestamp",
        "try_make_timestamp",
        "make_timestamp_ltz",
        "try_make_timestamp_ltz",
    ] {
        for (zone, want) in [
            ("", "2014-12-28 06:30:45"),
            (", 'America/Los_Angeles'", "2014-12-28 14:30:45"),
        ] {
            // As a string, the way Spark shows a `TIMESTAMP` in the session time zone.
            let q = format!("SELECT string({f}(DATE'2014-12-28', TIME'6:30:45'{zone}))");
            assert_eq!(run(&s, &q), Ok(want.to_owned()), "{q}");
        }
    }
}
