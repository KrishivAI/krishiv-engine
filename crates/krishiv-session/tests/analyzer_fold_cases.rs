// SPDX-License-Identifier: Apache-2.0
//! Cases from the review of #1099; every expectation is Spark 4.2.0's.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

/// The rows of the last of `statements`, each `|`-joined.
fn run(statements: &[&str]) -> Result<Vec<String>, String> {
    let session = Session::new().map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for sql in statements {
        let batches = block_on(async { session.sql(sql).await?.collect().await })
            .map_err(|e| e.to_string())?;
        out.clear();
        for b in batches {
            for row in 0..b.num_rows() {
                let cells = b
                    .columns()
                    .iter()
                    .map(|a| {
                        if a.is_null(row) {
                            return Ok("NULL".to_owned());
                        }
                        arrow_cast::display::array_value_to_string(a, row)
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| e.to_string())?;
                out.push(cells.join("|"));
            }
        }
    }
    Ok(out)
}

fn rows(sql: &str, expected: &[&str]) {
    assert_eq!(
        run(&[sql]),
        Ok(expected.iter().map(|r| (*r).to_owned()).collect()),
        "{sql}"
    );
}

#[test]
fn a_deciding_literal_skips_a_bad_map_key() {
    rows("SELECT false AND map(1L, true)['bad']", &["false"]);
    rows("SELECT true OR map(1L, true)['bad']", &["true"]);
    for sql in [
        "SELECT map(1L, true)['bad'] AND false",
        "SELECT CAST(NULL AS BOOLEAN) AND map(1L, true)['bad']",
        "SELECT true AND map(1L, true)['bad'] FROM range(0)",
    ] {
        let e = run(&[sql]).unwrap_err();
        assert!(e.contains("CAST_INVALID_INPUT"), "{sql}: {e}");
    }
}

#[test]
fn only_a_case_like_decode_is_lazy() {
    rows(
        "SELECT decode(1, 2, map(1L, 'x')['bad'], 'y') FROM range(0)",
        &[],
    );
    let sql = "SELECT decode(map(1L, X'41')['bad'], 'UTF-8') FROM range(0)";
    let e = run(&[sql]).unwrap_err();
    assert!(e.contains("CAST_INVALID_INPUT"), "{sql}: {e}");
}

#[test]
fn only_a_foldable_and_or_skips_its_other_operands() {
    for (sql, value) in [
        ("SELECT (1 = 2) AND map(1L, true)['bad']", "false"),
        ("SELECT (1 = 1) OR map(1L, true)['bad']", "true"),
        (
            "SELECT CAST('false' AS BOOLEAN) AND map(1L, true)['bad']",
            "false",
        ),
    ] {
        rows(sql, &[value]);
    }
    // The inner call is foldable though the outer one is not.
    rows(
        "SELECT (id = 1) AND (false AND map(1L, true)['bad']) FROM range(0)",
        &[],
    );
    for sql in [
        "SELECT false AND (id = map(1L, 1L)['bad']) FROM range(0)",
        "SELECT true OR ((id = 1) AND map(1L, true)['bad']) FROM range(0)",
        "SELECT (rand() > 2) AND map(1L, true)['bad'] FROM range(0)",
        "SELECT false AND (rand() > 2) AND map(1L, true)['bad'] FROM range(0)",
    ] {
        let e = run(&[sql]).unwrap_err();
        assert!(e.contains("CAST_INVALID_INPUT"), "{sql}: {e}");
    }
}

#[test]
fn a_long_foldable_chain_is_bound_once() {
    let sql = format!("SELECT false{}", " AND false".repeat(2000));
    rows(&sql, &["false"]);
}

#[test]
fn a_null_map_is_null_before_its_key_is_read() {
    rows("SELECT CAST(NULL AS MAP<BIGINT, INT>)['abc']", &["NULL"]);
}

#[test]
fn a_local_struct_star_comes_before_an_outer_one() {
    rows(
        "SELECT (SELECT coalesce(t.*) FROM VALUES (named_struct('x', 2)) AS u(t)) \
         FROM VALUES (1) AS t(c)",
        &["2"],
    );
}

#[test]
fn a_try_cast_correlation_key_is_nullable() {
    rows(
        "SELECT o.id, (SELECT i.y FROM VALUES ('bad', 10), ('1', 20) AS i(s, y) \
         WHERE try_cast(i.s AS INT) = o.id) FROM VALUES (0), (1) AS o(id) ORDER BY o.id",
        &["0|NULL", "1|20"],
    );
}

#[test]
fn a_parenthesized_lookup_key_names_the_field() {
    rows(
        "SELECT (s[('k')], 0).k FROM (SELECT named_struct('k', 7) AS s) q",
        &["7"],
    );
}

#[test]
fn a_repeated_name_sorts_past_a_having_with_a_computed_column() {
    rows(
        "SELECT 1 AS a, 2 AS a, a + 10 AS c FROM VALUES (1, 1), (2, 2) t(a, g) \
         GROUP BY a HAVING a > 1 ORDER BY a",
        &["1|2|12"],
    );
}

/// With case-sensitive names a column answers only its own spelling of `DEFAULT`.
#[test]
fn a_case_sensitive_default_column_answers_its_own_spelling() {
    let set = |items: &str| {
        run(&[
            "SET spark.sql.caseSensitive=true",
            "DECLARE v INT DEFAULT 5",
            &format!("SET VAR (v) = (SELECT {items} FROM VALUES(1) AS t(DEFAULT))"),
        ])
        .unwrap_err()
    };
    let e = set("DEFAULT + missing");
    assert!(
        e.contains("UNRESOLVED_COLUMN") && e.contains("`missing`"),
        "{e}"
    );
    for items in ["default + missing", "DEFAULT + default"] {
        let e = set(items);
        assert!(e.contains("DEFAULT_PLACEMENT_INVALID"), "{items}: {e}");
    }
}

#[test]
fn a_default_inside_an_expression_of_a_variable_row_query() {
    const DECLARE: &str = "DECLARE OR REPLACE VARIABLE v INT DEFAULT 5";
    for sql in [
        "SET VAR (v) = (VALUES(DEFAULT + 1))",
        "SET VAR (v) = (VALUES(missing + DEFAULT))",
        "SET VAR (v) = (SELECT DEFAULT + missing)",
    ] {
        let e = run(&[DECLARE, sql]).unwrap_err();
        assert!(e.contains("DEFAULT_PLACEMENT_INVALID"), "{sql}: {e}");
    }
    let sql = "SET VAR (v) = (SELECT (DEFAULT + missing) AS x)";
    let e = run(&[DECLARE, sql]).unwrap_err();
    assert!(e.contains("DEFAULT_PLACEMENT_INVALID"), "{sql}: {e}");
    // More items than targets: `DEFAULT` is no keyword but an unresolved column.
    for sql in [
        "SET VAR (v) = (SELECT 1 AS one, DEFAULT + missing AS x FROM VALUES(1) AS t(a))",
        "SET VAR (v) = (SELECT 1 AS one, DEFAULT + 1 AS x)",
        "SET VAR (v) = (VALUES(1, DEFAULT + 1))",
    ] {
        let e = run(&[DECLARE, sql]).unwrap_err();
        assert!(
            e.contains("UNRESOLVED_COLUMN") && e.to_ascii_lowercase().contains("`default`"),
            "{sql}: {e}"
        );
    }
    // `missing` is what does not resolve: `default` is a column (also past the five suggested
    // names), or the unresolved name is in the `WHERE` below the select list.
    for sql in [
        "SET VAR (v) = (SELECT DEFAULT + missing FROM VALUES(1) AS t(default))",
        "SET VAR (v) = (SELECT DEFAULT + missing FROM VALUES(1,2,3,4,5,6,7) \
         AS t(alpha,beta,gamma,delta,epsilon,zeta,default))",
        "SET VAR (v) = (SELECT DEFAULT + 1 FROM VALUES(1) AS t(a) WHERE missing = 1)",
    ] {
        let e = run(&[DECLARE, sql]).unwrap_err();
        assert!(
            e.contains("UNRESOLVED_COLUMN") && e.contains("`missing`"),
            "{sql}: {e}"
        );
    }
}

/// `DEFAULT` is the keyword by the row's width once `*` is expanded.
#[test]
fn a_set_var_row_with_a_star_counts_its_expanded_columns() {
    let set = |row: &str| {
        run(&[
            "DECLARE v INT DEFAULT 7",
            "DECLARE w INT DEFAULT 8",
            &format!("SET VAR (v, w) = ({row})"),
            "SELECT v, w",
        ])
    };
    let wide = set("SELECT *, DEFAULT + 1 FROM VALUES (1, 2, 3) t(a, b, c)").unwrap_err();
    assert!(wide.contains("UNRESOLVED_COLUMN"), "{wide}");
    let fits = set("SELECT *, DEFAULT + 1 FROM VALUES (1) t(a)").unwrap_err();
    assert!(fits.contains("DEFAULT_PLACEMENT_INVALID"), "{fits}");
    assert_eq!(
        set("SELECT *, DEFAULT FROM VALUES (1) t(a)"),
        Ok(vec!["1|8".to_owned()])
    );
}
