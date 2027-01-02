// SPDX-License-Identifier: Apache-2.0
//! `ivm::incrementalize` and the output keys (design `0.4-M1-incrementalization.md` §1-§2.1): the rewrite agrees with
//! `classify` on the reason corpus, ΔQ's shape per operator rule, and one case per `unique_keys` rule.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_optimizer::ivm::{
    Classification, IvmOptions, Rewrite, classify, incrementalize, maintained_join_condition,
    output_key, total_order, unique_keys,
};
use krishiv_optimizer::{Options, optimize_with_udfs_options};
use krishiv_plan::Plan;
use krishiv_plan::ivm::{IvmOp, SERVE_INDEX_ID};
use krishiv_udf_sdk::UdfLibrary;

use crate::ivm_classify::{CORPUS, Rows};

/// `sql` resolved, then optimized by the IVM pass subset (the refresher's input).
pub(crate) fn subset(sql: &str) -> Plan {
    let plan = crate::as_of::resolve(sql);
    optimize_with_udfs_options(
        &plan,
        &Rows,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

fn rewrite(plan: &Plan, sql: &str) -> Rewrite {
    incrementalize(plan, &IvmOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

/// Design §1 and oracle item 6: on every corpus query, after the subset, `incrementalize` is `Full` with `classify`'s
/// reason or incremental with its annotations, and every ΔQ numbers its operators.
#[test]
fn incrementalize_agrees_with_classify_on_the_corpus() {
    let mut wrong = Vec::new();
    for (sql, _) in CORPUS {
        let plan = subset(sql);
        match (classify(&plan), rewrite(&plan, sql)) {
            (Classification::Full(a), Rewrite::Full(b)) if a == b => {}
            (Classification::Incremental { annotations, .. }, Rewrite::Incremental(inc))
                if annotations == inc.annotations() =>
            {
                if let Err(e) = inc.delta().operator_ids() {
                    wrong.push(format!("{sql}: {e:?}"));
                }
            }
            (c, r) => wrong.push(format!("{sql}\n  classify {c:?}\n  rewrite  {r:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `total_order` appends the output columns a limited sort leaves open, once; it leaves every other plan as it is.
#[test]
fn a_limited_sort_gets_a_total_order_once() {
    let plan = subset("SELECT a, c FROM t ORDER BY c DESC LIMIT 3");
    let total = total_order(plan.root()).unwrap();
    assert!(!Arc::ptr_eq(&total, plan.root()));
    assert!(Arc::ptr_eq(&total_order(&total).unwrap(), &total));
    for sql in [
        "SELECT a, c FROM t ORDER BY c DESC, a LIMIT 3",
        "SELECT a, c FROM t ORDER BY c",
        "SELECT a, c FROM t LIMIT 3",
        "SELECT a, sum(c) FROM t GROUP BY a",
    ] {
        let plan = subset(sql);
        assert!(
            Arc::ptr_eq(&total_order(plan.root()).unwrap(), plan.root()),
            "{sql}"
        );
    }
}

/// `total_order` adds every right column to the order of an as-of join's right rows, once, and only where the join is
/// maintained: both kinds of refresh then take the same one of several rows with the nearest value.
#[test]
fn an_as_of_join_gets_a_total_order_once() {
    let sql = "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d";
    let plan = super::as_of::resolve(sql);
    let total = total_order(plan.root()).unwrap();
    assert!(!Arc::ptr_eq(&total, plan.root()));
    assert!(Arc::ptr_eq(&total_order(&total).unwrap(), &total));
    // A forward match on numbers has a distance, so its refreshes are full ones.
    let sql = "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a <= u.a) ON t.b = u.d";
    let plan = super::as_of::resolve(sql);
    assert!(Arc::ptr_eq(&total_order(plan.root()).unwrap(), plan.root()));
}

/// ΔQ per operator rule, as `EXPLAIN INCREMENTAL` prints it.
const SHAPES: &[(&str, &str)] = &[
    (
        "top_n",
        "SELECT a, c FROM t ORDER BY c DESC LIMIT 3 OFFSET 2",
    ),
    (
        "top_n_of_aggregate",
        "SELECT a, sum(c) AS s FROM t GROUP BY a ORDER BY s LIMIT 5",
    ),
    (
        "as_of",
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d",
    ),
    (
        "window",
        "SELECT a, sum(c) OVER (PARTITION BY a ORDER BY b) AS s FROM t WHERE c > 0",
    ),
    ("linear", "SELECT a, c + 1 AS c1 FROM t WHERE a > 1"),
    ("union_all_constant", "SELECT a FROM t UNION ALL VALUES (1)"),
    ("distinct", "SELECT DISTINCT a FROM t"),
    (
        "aggregate_having",
        "SELECT a, sum(c) AS s FROM t GROUP BY a HAVING sum(c) > 1",
    ),
    ("recompute_float", "SELECT i, stddev(d) FROM n GROUP BY i"),
    // Review 2f04f7dc1 F1: a user's `any_value` of a collated key is the stored representative, so the node is a
    // weight count per group whose `v` shows the representative, as the key `k` does.
    (
        "collated_key_representative",
        "SELECT s COLLATE UTF8_LCASE AS k, any_value(s COLLATE UTF8_LCASE) AS v FROM n GROUP BY 1",
    ),
    (
        "three_way_join",
        "SELECT n_name, count(*) FROM orders, customer, nation \
         WHERE o_custkey = c_custkey AND c_nationkey = n_nationkey GROUP BY n_name",
    ),
    // No Project between the joins (review e789755b1 F5): on different keys a chain of 2-way links, on one key tuple
    // one n-way join.
    (
        "join_chain",
        "SELECT * FROM orders JOIN customer ON o_custkey = c_custkey JOIN nation ON c_nationkey = n_nationkey",
    ),
    (
        "join_one_key",
        "SELECT * FROM t x JOIN t y ON x.a = y.a JOIN u z ON y.a = z.a",
    ),
    // Two keys, written in another order in the second join: slot i of every input is the same key.
    (
        "join_keys_in_another_order",
        "SELECT * FROM t x JOIN t y ON x.a = y.a AND x.b = y.b JOIN t z ON y.b = z.b AND y.a = z.a",
    ),
    // One key expression in two equalities: both slots stay.
    (
        "join_repeated_key",
        "SELECT * FROM t x JOIN t y ON x.a = y.a AND x.a = y.c",
    ),
    (
        "with_self_join",
        "WITH c AS (SELECT a, c FROM t WHERE c > 0) SELECT x.a FROM c x JOIN c y ON x.a = y.a",
    ),
    ("theta_join", "SELECT t.a, u.d FROM t JOIN u ON t.a < u.a"),
    ("cross_join", "SELECT t.a, u.d FROM t CROSS JOIN u"),
    (
        "scalar_subquery_in_filter",
        "SELECT a, b FROM t WHERE a > (SELECT max(a) FROM u)",
    ),
    (
        "scalar_subquery_in_select",
        "SELECT a, (SELECT count(*) FROM u) AS n FROM t",
    ),
    (
        "scalar_subquery_above_join",
        "SELECT t.b, u.d FROM t JOIN u ON t.a = u.a WHERE t.b > (SELECT max(d) FROM u)",
    ),
    (
        "recursive_cte",
        "WITH RECURSIVE r(x) AS (SELECT a FROM t UNION ALL \
         SELECT CAST(u.d AS INT) FROM r JOIN u ON r.x = u.a) SELECT * FROM r",
    ),
];

/// A join without an equality has no key slot, and its whole condition is the residual.
#[test]
fn a_join_without_an_equality_keeps_its_whole_condition() {
    for (sql, conjuncts) in [
        (
            "SELECT t.a, u.d FROM t JOIN u ON t.a < u.a AND t.b < u.d",
            2,
        ),
        ("SELECT t.a, u.d FROM t CROSS JOIN u", 0),
    ] {
        let Rewrite::Incremental(inc) = rewrite(&subset(sql), sql) else {
            panic!("{sql}: not incremental");
        };
        let mut joins = Vec::new();
        let mut stack = vec![inc.delta()];
        while let Some(node) = stack.pop() {
            if matches!(node.op(), IvmOp::DeltaThetaJoin) {
                joins.push(maintained_join_condition(node).unwrap());
            }
            stack.extend(node.inputs());
        }
        let [join] = joins.as_slice() else {
            panic!("{sql}: {joins:?}");
        };
        assert!(join.null_safe.is_empty(), "{sql}");
        assert_eq!(join.residual.len(), conjuncts, "{sql}");
    }
}

#[test]
fn delta_plans_follow_the_rule_table() {
    for (name, sql) in SHAPES {
        let Rewrite::Incremental(inc) = rewrite(&subset(sql), sql) else {
            panic!("{sql}: not incremental");
        };
        insta::assert_snapshot!(format!("ivm_delta_{name}"), inc.delta().to_string(), sql);
    }
}

/// A join conjunct that may raise stays behind the subquery conjunct written before it: both filter the join's rows,
/// in written order, while the equality stays the join's key. The plan is not optimized first: the subset would push
/// the subquery's conjunct below the join.
#[test]
fn a_raising_join_conjunct_stays_behind_a_scalar_subquery() {
    let sql = "SELECT t.b, u.d FROM t JOIN u \
               ON t.a = u.a AND (SELECT max(a) FROM u) > 3 AND 1 / (t.a - u.a) < 0";
    let Rewrite::Incremental(inc) = rewrite(&crate::as_of::resolve(sql), sql) else {
        panic!("{sql}: not incremental");
    };
    insta::assert_snapshot!(
        "ivm_delta_scalar_subquery_in_join_condition",
        inc.delta().to_string(),
        sql
    );
}

/// One case per `unique_keys` rule (design §2.1): `(query, unique_keys, output_key)`, over the resolved plan.
/// `(query, unique_keys, output_key)`.
type KeyCase = (
    &'static str,
    &'static [&'static [usize]],
    Option<&'static [usize]>,
);

const KEYS: &[KeyCase] = &[
    // Aggregates: the GROUP BY columns, wherever they are in the output; a global aggregate has one row.
    ("SELECT a, count(*) FROM t GROUP BY a", &[&[0]], Some(&[0])),
    ("SELECT count(*), a FROM t GROUP BY a", &[&[1]], Some(&[1])),
    ("SELECT count(*) FROM t", &[&[]], Some(&[])),
    // A limit keeps the keys.
    (
        "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n LIMIT 3",
        &[&[0]],
        Some(&[0]),
    ),
    (
        "SELECT a, b, sum(c) FROM t GROUP BY a, b",
        &[&[0, 1]],
        Some(&[0, 1]),
    ),
    // A window adds columns and keeps the rows.
    (
        "SELECT a, n, rank() OVER (ORDER BY n) AS r FROM (SELECT a, count(*) AS n FROM t GROUP BY a)",
        &[&[0]],
        Some(&[0]),
    ),
    // DISTINCT: every column.
    ("SELECT DISTINCT a, c FROM t", &[&[0, 1]], Some(&[0, 1])),
    // A renamed key column counts; an expression over it, or a key left out, does not.
    (
        "SELECT a AS x, sum(c) FROM t GROUP BY a",
        &[&[0]],
        Some(&[0]),
    ),
    ("SELECT a + 1, count(*) FROM t GROUP BY a", &[], None),
    ("SELECT sum(c) FROM t GROUP BY a", &[], None),
    // F9: the key is mapped through the project to root positions.
    (
        "SELECT sum(c) / count(*) AS r, a AS id FROM t GROUP BY a",
        &[&[1]],
        Some(&[1]),
    ),
    // F7: under ROLLUP the subtotal row and a real `a = NULL` group share `a`, so the grouping id is part of the
    // key: projected as `grouping_id()` it is a key; dropped, there is none.
    ("SELECT a, sum(c) FROM t GROUP BY ROLLUP (a)", &[], None),
    (
        "SELECT a, grouping_id() AS g, sum(c) FROM t GROUP BY ROLLUP (a)",
        &[&[0, 1]],
        Some(&[0, 1]),
    ),
    // `grouping(a)` determines the grouping id under ROLLUP (a) (§2.1 allows carrying the key through it), but the
    // rule carries only `grouping_id()`: no key, never a wrong one (review e789755b1 N2).
    (
        "SELECT a, grouping(a) AS g, sum(c) FROM t GROUP BY ROLLUP (a)",
        &[],
        None,
    ),
    (
        "SELECT a, b, grouping_id() AS g, count(*) FROM t GROUP BY CUBE (a, b)",
        &[&[0, 1, 2]],
        Some(&[0, 1, 2]),
    ),
    // A filter above (HAVING) keeps the key.
    (
        "SELECT a, sum(c) AS s FROM t GROUP BY a HAVING sum(c) > 1",
        &[&[0]],
        Some(&[0]),
    ),
    // F8: a scan proves no key in 0.4 (Iceberg identifier fields and Delta's PK are not enforced); UNION ALL,
    // generators: none.
    ("SELECT a, c FROM t", &[], None),
    (
        "SELECT a, count(*) FROM t GROUP BY a UNION ALL SELECT a, count(*) FROM u GROUP BY a",
        &[],
        None,
    ),
    (
        "SELECT a, explode(array(s, s)) FROM (SELECT a, count(*) AS s FROM t GROUP BY a)",
        &[],
        None,
    ),
    // Inner equi-join: a side joined on a key of the other side keeps its keys.
    (
        "SELECT x.a, x.b, x.s, y.n FROM (SELECT a, b, sum(c) AS s FROM t GROUP BY a, b) x \
         JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) y ON x.a = y.a",
        &[&[0, 1]],
        None,
    ),
    // Each side unique on the join column: both keys, minimal.
    (
        "SELECT x.a, y.a, x.s, y.n FROM (SELECT a, sum(c) AS s FROM t GROUP BY a) x \
         JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) y ON x.a = y.a",
        &[&[0], &[1]],
        None,
    ),
    // Joined on a non-key column: only the union of one key of each side.
    (
        "SELECT x.a, y.a, x.s FROM (SELECT a, sum(c) AS s FROM t GROUP BY a) x \
         JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) y ON x.s = y.n",
        &[&[0, 1]],
        None,
    ),
    // Left semi join: the left side's keys; an outer join: none.
    (
        "SELECT a, s FROM (SELECT a, sum(c) AS s FROM t GROUP BY a) g LEFT SEMI JOIN u ON g.a = u.a",
        &[&[0]],
        None,
    ),
    (
        "SELECT g.a, d FROM (SELECT a, sum(c) AS s FROM t GROUP BY a) g LEFT JOIN u ON g.a = u.a",
        &[],
        None,
    ),
];

#[test]
fn unique_keys_follow_the_rules() {
    let mut wrong = Vec::new();
    for (sql, keys, key) in KEYS {
        let plan = crate::as_of::resolve(sql);
        let want: Vec<Vec<usize>> = keys.iter().map(|k| k.to_vec()).collect();
        let got = (unique_keys(plan.root()), output_key(plan.root()));
        if got != (want.clone(), key.map(<[usize]>::to_vec)) {
            wrong.push(format!(
                "{sql}\n  want {want:?} {key:?}\n  got  {:?} {:?}",
                got.0, got.1
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Design §2.1: the subset changes no output key (a pass that did would be an IVM-safe-subset bug), on the corpus
/// and the key cases.
#[test]
fn the_incremental_pass_subset_keeps_the_keys() {
    let mut wrong = Vec::new();
    for sql in CORPUS
        .iter()
        .map(|(sql, _)| *sql)
        .chain(KEYS.iter().map(|k| k.0))
    {
        let (plan, optimized) = (crate::as_of::resolve(sql), subset(sql));
        let before = (unique_keys(plan.root()), output_key(plan.root()));
        let after = (unique_keys(optimized.root()), output_key(optimized.root()));
        if before != after {
            wrong.push(format!(
                "{sql}\n  resolved {before:?}\n  subset   {after:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The incremental plan carries the keys; a declared key holding a proven one puts the serving index at the root with
/// id 0 (design §2.1), and one holding none is refused.
#[test]
fn a_declared_key_takes_the_serve_index_slot() {
    let sql = "SELECT a, b, sum(c) AS s FROM t GROUP BY a, b";
    let plan = subset(sql);
    let Rewrite::Incremental(bag) = rewrite(&plan, sql) else {
        panic!("not incremental");
    };
    assert_eq!(bag.unique_keys(), vec![vec![0, 1]]);
    assert_eq!(bag.output_key(), Some(vec![0, 1]));

    let options = IvmOptions::default().with_primary_key(vec![1, 0, 2]);
    let Ok(Rewrite::Incremental(keyed)) = incrementalize(&plan, &options) else {
        panic!("not incremental");
    };
    assert_eq!(keyed.output_key(), Some(vec![1, 0, 2]));
    assert_eq!(keyed.delta().op(), &IvmOp::ServeIndex { pk: vec![1, 0, 2] });
    let ids: Vec<u32> = keyed
        .delta()
        .operator_ids()
        .expect("ids")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(ids[0], SERVE_INDEX_ID);
    let bag_ids: Vec<u32> = bag
        .delta()
        .operator_ids()
        .expect("ids")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(ids[1..], bag_ids[..]);

    let options = IvmOptions::default().with_primary_key(vec![0]);
    assert!(incrementalize(&plan, &options).is_err());
}
