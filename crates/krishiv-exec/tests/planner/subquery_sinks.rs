// SPDX-License-Identifier: Apache-2.0
//! How often an uncorrelated scalar subquery written several times in one operator is computed: once
//! when it is deterministic, once per occurrence when it is not. Sharing across operators is SAIL-08a.

use super::env;

/// The `Subquery` nodes of the physical plan of `sql`: one per subquery sink.
fn sinks(sql: &str) -> (usize, String) {
    let env = env();
    let plan = env.plan(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let explain = plan.plan.explain_all().to_string();
    (explain.matches("Subquery scalar").count(), explain)
}

#[track_caller]
fn assert_sinks(sql: &str, expected: usize) {
    let (found, explain) = sinks(sql);
    assert_eq!(found, expected, "{sql}\n{explain}");
}

#[test]
fn a_scalar_subquery_written_twice_runs_once() {
    assert_sinks(
        "SELECT a + (SELECT max(a) FROM t), a - (SELECT max(a) FROM t) FROM t",
        1,
    );
}

#[test]
fn two_scalar_subqueries_over_one_cte_run_once() {
    assert_sinks(
        "WITH c AS (SELECT max(a) AS m FROM t) \
         SELECT a + (SELECT m FROM c), a - (SELECT m FROM c) FROM t",
        1,
    );
}

/// Each `rand()` has its own seed, so the two occurrences are different queries.
#[test]
fn a_nondeterministic_scalar_subquery_runs_once_per_occurrence() {
    assert_sinks(
        "SELECT (SELECT rand() FROM t LIMIT 1), (SELECT rand() FROM t LIMIT 1) FROM t",
        2,
    );
}

/// Spark 4.2.0 reuses the subquery over an unseeded `TABLESAMPLE` (`ReusedSubquery`).
#[test]
fn a_sample_subquery_written_twice_runs_once() {
    let sub = "(SELECT max(a) FROM t TABLESAMPLE (50 PERCENT))";
    assert_sinks(&format!("SELECT {sub}, {sub} FROM t"), 1);
}

/// One written occurrence is one value, though `BETWEEN` compares it twice.
#[test]
fn a_nondeterministic_subquery_under_between_runs_once() {
    assert_sinks(
        "SELECT (SELECT rand() FROM t LIMIT 1) BETWEEN 0.2 AND 0.8 FROM t",
        1,
    );
}
