// SPDX-License-Identifier: Apache-2.0
//! Generators take their one Spark 4.3 named parameter (`collection`, `input`) in a select list and
//! in FROM; a generator nested in a generator's argument is `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS`
//! naming the whole call (goldens `named-function-arguments` 4.3.0).
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

fn rows(sql: &str) -> Result<usize, String> {
    block_on(async { Session::new()?.sql(sql).await?.collect().await })
        .map(|b| b.iter().map(arrow_array::RecordBatch::num_rows).sum())
        .map_err(|e| e.to_string())
}

#[test]
fn a_generator_takes_its_named_parameter() {
    for (sql, n) in [
        ("SELECT explode(collection => array(1, 2))", 2),
        ("SELECT posexplode_outer(collection => array(1, 2, 3))", 3),
        (
            "SELECT * FROM inline(input => array(struct(1, 'a'), struct(2, 'b')))",
            2,
        ),
        (
            "SELECT * FROM explode_outer(collection => map('a', 1, 'b', 2))",
            2,
        ),
    ] {
        assert_eq!(rows(sql), Ok(n), "{sql}");
    }
}

#[test]
fn a_nested_generator_names_the_whole_call() {
    for sql in [
        "SELECT * FROM explode(collection => explode(array(1)))",
        "SELECT * FROM explode(collection => explode(collection => array(1)))",
    ] {
        let e = rows(sql).unwrap_err();
        assert!(
            e.contains("UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS")
                && e.contains("\"explode(explode(array(1)))\""),
            "{sql}: {e}"
        );
    }
}

#[test]
fn an_outer_generator_keeps_a_row_for_an_empty_or_null_collection() {
    for (sql, n) in [
        ("SELECT explode_outer(collection => array())", 1),
        ("SELECT explode(collection => array())", 0),
        (
            "SELECT posexplode_outer(collection => CAST(NULL AS array<int>))",
            1,
        ),
        (
            "SELECT * FROM explode_outer(collection => CAST(NULL AS array<int>))",
            1,
        ),
        (
            "SELECT * FROM explode(collection => CAST(NULL AS array<int>))",
            0,
        ),
    ] {
        assert_eq!(rows(sql), Ok(n), "{sql}");
    }
}

#[test]
fn a_generator_refuses_a_name_that_is_not_its_parameter() {
    for (sql, name) in [
        ("SELECT * FROM explode(input => array(1, 2))", "`input`"),
        (
            "SELECT * FROM inline(collection => array(struct(1, 'a')))",
            "`collection`",
        ),
    ] {
        let e = rows(sql).unwrap_err();
        assert!(
            e.contains("UNRECOGNIZED_PARAMETER_NAME") && e.contains(name),
            "{sql}: {e}"
        );
    }
}

#[test]
fn a_named_generator_in_a_select_list_with_other_columns() {
    for (sql, n) in [
        (
            "SELECT 1 AS k, explode(collection => array(7, 8, 9)) AS v",
            3,
        ),
        (
            "SELECT 1 AS k, posexplode(collection => array(7, 8)) AS (p, v)",
            2,
        ),
        (
            "SELECT 1 AS k, inline(input => array(struct(1, 'a'))) AS (a, b)",
            1,
        ),
        ("SELECT * FROM explode(collection => array(1)) AS t(c)", 1),
    ] {
        assert_eq!(rows(sql), Ok(n), "{sql}");
    }
}

/// The outcome of `sql`, then `select_expr(expr)` over it when given, on `profile`: the error
/// class, or the row count.
fn outcome(profile: krishiv_plan::analyzer::SparkProfile, sql: &str, expr: Option<&str>) -> String {
    let class = |e: krishiv_common::error::KrishivError| e.error_class().name().to_owned();
    block_on(async {
        let s = Session::builder().profile(profile).build().map_err(class)?;
        let df = s.sql(sql).await.map_err(class)?;
        let df = match expr {
            Some(e) => df.select_expr([e]).map_err(class)?,
            None => df,
        };
        df.collect()
            .await
            .map(|b| {
                b.iter()
                    .map(arrow_array::RecordBatch::num_rows)
                    .sum::<usize>()
            })
            .map_err(class)
    })
    .map_or_else(|e| e, |n| format!("rows {n}"))
}

/// A built-in Spark registers as a table function only (`variant_explode`, `range`,
/// `sql_keywords`, `collations`, `python_worker_logs`) is refused in a select list, in SQL and
/// in `selectExpr`, whatever its argument's name: `NOT_A_SCALAR_FUNCTION` on Spark 4.2.0,
/// `UNRESOLVED_ROUTINE` on 3.5.7, 4.0.1 and 4.1.0. In `FROM` its one parameter is `input`.
#[test]
fn a_table_function_is_no_scalar_function() {
    use krishiv_plan::analyzer::SparkProfile;
    let v = "SELECT parse_json('[1,2]') AS v";
    let run = |p: SparkProfile| -> Vec<String> {
        vec![
            outcome(p, v, Some("variant_explode(input => v)")),
            outcome(p, v, Some("variant_explode(collection => v)")),
            outcome(p, v, Some("variant_explode_outer(v)")),
            outcome(p, "SELECT 1 + VARIANT_EXPLODE(parse_json('[1,2]'))", None),
            outcome(p, "SELECT variant_explode()", None),
            outcome(p, "SELECT range(3)", None),
            outcome(p, "SELECT sql_keywords()", None),
            outcome(p, "SELECT collations()", None),
            outcome(p, "SELECT python_worker_logs()", None),
        ]
    };
    assert_eq!(run(SparkProfile::V4_2), vec!["NOT_A_SCALAR_FUNCTION"; 9]);
    for p in [SparkProfile::V3_5, SparkProfile::V4_0, SparkProfile::V4_1] {
        assert_eq!(run(p), vec!["UNRESOLVED_ROUTINE"; 9], "{p:?}");
    }
    let message = |sql: &str| {
        block_on(async { Session::new()?.sql(sql).await?.collect().await })
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default()
    };
    for (sql, name) in [
        (
            "SELECT builtin.variant_explode(parse_json('[1]'))",
            "`builtin`.`variant_explode`",
        ),
        (
            "SELECT system.builtin.range(1)",
            "`system`.`builtin`.`range`",
        ),
        (
            "SELECT 1 + VARIANT_EXPLODE(parse_json('[1]'))",
            "`VARIANT_EXPLODE`",
        ),
    ] {
        let m = message(sql);
        assert!(
            m.contains("NOT_A_SCALAR_FUNCTION") && m.contains(name),
            "{sql}: {m}"
        );
    }
    let p = SparkProfile::V4_2;
    assert_eq!(
        [
            outcome(
                p,
                "SELECT * FROM variant_explode(input => parse_json('[1,2]'))",
                None
            ),
            outcome(
                p,
                "SELECT * FROM variant_explode(collection => parse_json('[1,2]'))",
                None
            ),
        ],
        ["rows 2", "UNRECOGNIZED_PARAMETER_NAME"]
    );
}

/// A generator call with `WITHIN GROUP` is no generator: the analyzer's
/// `FUNCTION_WITH_UNSUPPORTED_SYNTAX`, the bare name shown even for a `builtin.` call
/// (Spark 4.2.0 `spark-sql` run).
#[test]
fn a_generator_with_within_group_is_refused() {
    let message = |sql: &str| {
        block_on(async { Session::new()?.sql(sql).await?.collect().await })
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default()
    };
    for (sql, name) in [
        (
            "SELECT explode(array(1,2)) WITHIN GROUP (ORDER BY 1)",
            "`explode`",
        ),
        (
            "SELECT builtin.explode(array(1,2)) WITHIN GROUP (ORDER BY 1)",
            "`explode`",
        ),
        (
            "SELECT posexplode(array(1,2)) WITHIN GROUP (ORDER BY 1)",
            "`posexplode`",
        ),
        (
            "SELECT inline(array(struct(1))) WITHIN GROUP (ORDER BY 1)",
            "`inline`",
        ),
        ("SELECT stack(1, 2) WITHIN GROUP (ORDER BY 1)", "`stack`"),
    ] {
        let m = message(sql);
        assert!(
            m.contains("FUNCTION_WITH_UNSUPPORTED_SYNTAX")
                && m.contains(&format!("The function {name} does not support")),
            "{sql}: {m}"
        );
    }
    // `selectExpr` takes the same path (no lift), plain and `builtin.`-qualified.
    let p = krishiv_plan::analyzer::SparkProfile::V4_2;
    for e in [
        "explode(a) WITHIN GROUP (ORDER BY 1)",
        "builtin.explode(a) WITHIN GROUP (ORDER BY 1)",
    ] {
        assert_eq!(
            outcome(p, "SELECT array(1, 2) AS a", Some(e)),
            "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
            "{e}"
        );
    }
}
