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
