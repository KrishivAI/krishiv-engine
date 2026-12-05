// SPDX-License-Identifier: Apache-2.0
//! Correlated scalar subqueries that may have more than one row per outer
//! row: Spark 4.x runs them as a single join, which raises
//! `SCALAR_SUBQUERY_TOO_MANY_ROWS` at run time on a second row; with
//! `spark.sql.optimizer.scalarSubqueryUseSingleJoin` off analysis refuses
//! them (`MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY`, or
//! `NON_CORRELATED_COLUMNS_IN_GROUP_BY` for a grouping the correlation does
//! not fix), and
//! `spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate`
//! lets the grouped ones run as an outer join. Every expected answer and
//! error class is what a Spark 4.2.0 run gave.
#![forbid(unsafe_code)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_schema::DataType;
use futures::executor::block_on;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn cell(c: &dyn Array, row: usize) -> String {
    if c.is_null(row) {
        return "NULL".into();
    }
    match c.data_type() {
        DataType::Int32 => c.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => c.as_primitive::<Int64Type>().value(row).to_string(),
        other => format!("<{other}>"),
    }
}

/// The sorted rows of `sql`, or its error class.
fn run(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    block_on(async {
        let batches = s
            .sql(sql)
            .await
            .map_err(|e| e.error_class().name().to_owned())?
            .collect()
            .await
            .map_err(|e| e.error_class().name().to_owned())?;
        let mut out: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(|r| {
                    b.columns()
                        .iter()
                        .map(|c| cell(c.as_ref(), r))
                        .collect::<Vec<_>>()
                        .join("|")
                })
            })
            .collect();
        out.sort();
        Ok(out)
    })
}

fn ok(v: &[&str]) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = v.iter().map(|r| (*r).to_owned()).collect();
    out.sort();
    Ok(out)
}

fn err(class: &str) -> Result<Vec<String>, String> {
    Err(class.to_owned())
}

fn session() -> R<Session> {
    let s = Session::new()?;
    for v in [
        "create temporary view x(x1, x2) as values (1, 1), (2, 2)",
        "create temporary view y(y1, y2) as values (1, 1), (1, 2), (2, 4)",
    ] {
        run(&s, v)?;
    }
    Ok(s)
}

const SINGLE: &str = "spark.sql.optimizer.scalarSubqueryUseSingleJoin";
const MUST: &str =
    "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY";
const LOOSE: &str = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.NON_CORRELATED_COLUMNS_IN_GROUP_BY";

#[test]
fn single_join_off_refuses_what_may_have_several_rows() -> R {
    let s = session()?;
    run(&s, &format!("set {SINGLE} = false"))?;
    let q = "select x1, (select y2 from y where y1 = x1) from x";
    assert_eq!(run(&s, q), err(MUST), "{q}");
    let q = "select x1, (select y2 from y where y1 = x1 and y2 = 4) from x";
    assert_eq!(run(&s, q), err(MUST), "{q}");
    let q = "select x1, (select count(*) from y where y1 > x1 group by y1) from x";
    assert_eq!(run(&s, q), err(LOOSE), "{q}");
    Ok(())
}

#[test]
fn single_join_on_answers_or_fails_on_a_second_row() -> R {
    let s = session()?;
    let q = "select x1, (select y2 from y where y1 = x1) from x";
    assert_eq!(run(&s, q), err("SCALAR_SUBQUERY_TOO_MANY_ROWS"), "{q}");
    let q = "select x1, (select y2 from y where y1 = x1 and y2 = 4) from x";
    assert_eq!(run(&s, q), ok(&["1|NULL", "2|4"]), "{q}");
    let q = "select x1, (select count(*) from y where y1 > x1 group by y1) from x";
    assert_eq!(run(&s, q), ok(&["1|1", "2|NULL"]), "{q}");
    Ok(())
}

#[test]
fn the_legacy_flag_runs_a_loose_grouping_as_an_outer_join() -> R {
    let s = session()?;
    run(&s, &format!("set {SINGLE} = false"))?;
    run(
        &s,
        "set spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate = true",
    )?;
    let q = "select x1, (select count(*) from y where y1 >= x1 group by y1) from x";
    assert_eq!(run(&s, q), ok(&["1|1", "1|2", "2|1"]), "{q}");
    Ok(())
}

/// Spark 3.5 has no single join: a correlated scalar subquery that is no
/// aggregate runs when its plan has at most one row (`maxRows <= 1`), as a
/// `range` of one value or a `WITH` of one row has. The three statements
/// and answers are Spark 3.5.9's `scalar-subquery-predicate.sql` (case 40)
/// and `scalar-subquery-select.sql` (cases 24 and 42) goldens; the others
/// are a Spark 3.5.7 run.
#[test]
fn spark_3_5_runs_a_subquery_of_at_most_one_row() -> R {
    let s = Session::builder()
        .profile(krishiv_plan::analyzer::SparkProfile::V3_5)
        .build()?;
    run(&s, "create temporary view t1(c1) as values (0), (1)")?;
    let q = "select * from range(1, 3) t1 \
             where (select t2.id c from range (1, 2) t2 where t1.id = t2.id) is not null";
    assert_eq!(run(&s, q), ok(&["1"]), "{q}");
    let q = "WITH t AS (SELECT 1 AS a) SELECT c1, (SELECT a FROM t WHERE a = c1) FROM t1";
    assert_eq!(run(&s, q), ok(&["0|NULL", "1|1"]), "{q}");
    let q = "select * from (select t1.id c1, (select t2.id c from range (1, 2) t2 \
             where t1.id = t2.id) c2 from range (1, 3) t1) t where t.c2 is not null";
    assert_eq!(run(&s, q), ok(&["1|1"]), "{q}");
    let q = "select id, (select t2.id from range(1, 1) t2 where t2.id = t1.id) from range(1, 3) t1";
    assert_eq!(run(&s, q), ok(&["1|NULL", "2|NULL"]), "{q}");
    let q = "select c1, (select a from values (1) as v(a) where a = c1) from t1";
    assert_eq!(run(&s, q), ok(&["0|NULL", "1|1"]), "{q}");
    // Two rows may match: still refused.
    let q =
        "select id, (select t2.id from range(1, 3) t2 where t2.id >= t1.id) from range(1, 3) t1";
    assert_eq!(run(&s, q), err(MUST), "{q}");
    let q = "WITH t AS (SELECT 1 AS a UNION ALL SELECT 1) SELECT c1, (SELECT a FROM t WHERE a = c1) FROM t1";
    assert_eq!(run(&s, q), err(MUST), "{q}");
    Ok(())
}

/// Spark 3.5's `maxRows` beyond one-row sources (Spark 3.5.7 runs, the
/// `#1168` Fable review follow-up 2): a grouped aggregate, `DISTINCT`, a
/// sample, a window, a join (a full outer one is bounded below by the sum of its
/// inputs, so one row each is two), `INTERSECT`, `EXCEPT` and `OFFSET` keep their
/// inputs' bound, grouping sets multiply it, and a literal `LIMIT` is its
/// limit whatever its input (so `LIMIT 5` over one row is refused first as
/// not aggregated).
#[test]
fn spark_3_5_bounds_rows_as_its_max_rows_does() -> R {
    let s = Session::builder()
        .profile(krishiv_plan::analyzer::SparkProfile::V3_5)
        .build()?;
    run(&s, "create temporary view t1(c1) as values (0), (1)")?;
    let runs = [
        "(select a from (select a from values (1) v(a) group by a) where a = c1)",
        "(select a from (select distinct a from values (1) v(a)) where a = c1)",
        "(select a from (select 1 a) tablesample (100 percent) where a = c1)",
        "(select a from (select a from values (1) v(a) group by grouping sets ((a))) where a = c1)",
        "(select a from values (1) v(a) join values (1) w(b) on a = b where a = c1)",
        "(select a from values (1) v(a) left semi join values (1), (2) w(b) on a = b where a = c1)",
        "(select a from values (1) v(a) left join values (1) w(b) on a = b where a = c1)",
        "(select a from values (1) v(a) right join values (1) w(b) on a = b where a = c1)",
        "(select a from values (1) v(a) left anti join values (2) w(b) on a = b where a = c1)",
        "(select a from (select 1 a intersect select a from values (1), (2) v(a)) where a = c1)",
        "(select a from (select 1 a except select 2) where a = c1)",
        "(select a from (select a, row_number() over (order by a) r from values (1) v(a)) where a = c1)",
        "(select a from (select a from values (1), (2) v(a) limit 1) where a = c1)",
    ];
    for sub in runs {
        let q = format!("select c1, {sub} from t1");
        assert_eq!(run(&s, &q), ok(&["0|NULL", "1|1"]), "{q}");
    }
    let q = "select c1, (select a from (select a from values (1), (2) v(a) offset 1) where a = c1) from t1";
    assert_eq!(run(&s, q), ok(&["0|NULL", "1|NULL"]), "{q}");
    let refused = [
        "(select a from values (1) v(a) where a = c1 limit 5)",
        "(select a from (select a from values (1) v(a) group by rollup(a)) where a = c1)",
        "(select a from values (1) v(a) cross join values (1), (2) w(b) where a = c1)",
        "(select a from values (1) v(a) full join values (1) w(b) on a = b where a = c1)",
        "(select a from (select a from values (1) v(a) group by cube(a)) where a = c1)",
        // A limit or offset that is no literal has no bound (Spark's `IntegerLiteral` match).
        "(select a from (select a from values (1), (2) v(a) limit 1 + 0) where a = c1)",
        "(select a from (select a from values (1), (2) v(a) offset 0 + 1) where a = c1)",
        "(select a from (select a from values (1), (2) v(a) except select 2) where a = c1)",
    ];
    for sub in refused {
        let q = format!("select c1, {sub} from t1");
        assert_eq!(run(&s, &q), err(MUST), "{q}");
    }
    Ok(())
}
