// SPDX-License-Identifier: Apache-2.0
//! Spark's DPP filtering-side test (`has_selective_predicate`): a filter
//! over a relation Spark's `ConvertToLocalRelation` folds into a local
//! relation does not count; a filter over a table, or one that keeps a
//! nondeterministic condition, does.

use krishiv_optimizer::has_selective_predicate;

use crate::support::{ctx, resolve};

fn selective(sql: &str) -> bool {
    has_selective_predicate(resolve(sql, &ctx()).root())
}

#[test]
fn a_filter_over_a_table_is_selective() {
    assert!(selective("SELECT * FROM orders WHERE o_orderkey = 1"));
}

#[test]
fn a_filter_over_values_folds_away() {
    assert!(!selective(
        "SELECT * FROM VALUES (1), (2) AS t(a) WHERE a = 1"
    ));
}

#[test]
fn a_filter_over_a_select_without_from_folds_away() {
    assert!(!selective("SELECT a FROM (SELECT 1 AS a) s WHERE a = 1"));
    assert!(!selective("SELECT 1 AS a WHERE 1 = 1"));
}

#[test]
fn a_nondeterministic_filter_over_values_does_not_fold() {
    assert!(selective(
        "SELECT * FROM VALUES (1), (2) AS t(a) WHERE a = rand()"
    ));
    assert!(selective(
        "SELECT * FROM (SELECT rand() AS a) s WHERE a = 1"
    ));
}

#[test]
fn a_filter_over_a_join_with_values_does_not_fold() {
    assert!(selective(
        "SELECT * FROM orders JOIN VALUES (1) AS t(a) ON o_orderkey = a WHERE a = 1"
    ));
}

/// What is below a security barrier says nothing of the plan above it.
#[test]
fn a_filter_below_a_barrier_is_not_looked_at() {
    let sql = "SELECT * FROM orders WHERE o_orderkey = 1";
    let root = std::sync::Arc::clone(resolve(sql, &ctx()).root());
    assert!(has_selective_predicate(&root));
    let guarded = crate::barrier::behind_barrier(root);
    assert!(!has_selective_predicate(&guarded));
}
