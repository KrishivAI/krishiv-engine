// SPDX-License-Identifier: Apache-2.0
//! Exchanges placed by the property pass (ADR 0012): where a node's
//! required distribution is not met, and nowhere else.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_exec::planner::{ExplainNode, MemoryTable, MemoryTables};
use krishiv_optimizer::TableStats;
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{MemoryCatalog, ResolutionConf, TableColumn};

use super::{Env, env_of, table};

/// `t` (10 rows, as [`super::env`]) and `big`, the same rows with
/// statistics claiming 100 million: a build of `big` is too large to
/// broadcast.
pub(super) fn env() -> Env {
    let (schema, batches) = table(10);
    let columns: Vec<TableColumn> = schema
        .fields()
        .iter()
        .map(|f| TableColumn {
            name: f.name().clone(),
            data_type: krishiv_types::DataType::from_arrow(f.data_type()).unwrap(),
            nullable: f.is_nullable(),
            char_varchar: None,
        })
        .collect();
    let catalog = MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "t", columns.clone(), None)
        .with_table(&["default"], "big", columns, None);
    let big =
        MemoryTable::new(Arc::clone(&schema), batches.clone()).with_statistics(Some(TableStats {
            rows: 100_000_000,
            columns: HashMap::new(),
        }));
    let tables = MemoryTables::new()
        .with_table(
            &["spark_catalog", "default", "t"],
            Arc::new(MemoryTable::new(schema, batches)),
        )
        .with_table(&["spark_catalog", "default", "big"], Arc::new(big));
    Env {
        ctx: context(catalog, ResolutionConf::default()),
        tables: Arc::new(tables),
    }
}

/// The plan of `sql` as `EXPLAIN` prints it.
fn explain(env: &Env, sql: &str) -> String {
    env.plan(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .explain()
        .to_string()
}

/// Every exchange of `n`, depth first, as `name detail`.
fn exchanges(n: &ExplainNode, out: &mut Vec<String>) {
    if n.name.contains("Exchange") {
        out.push(format!("{} {}", n.name, n.detail).trim().to_owned());
    }
    for c in &n.children {
        exchanges(c, out);
    }
}

fn exchanges_of(env: &Env, sql: &str) -> Vec<String> {
    let plan = env.plan(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    exchanges(plan.explain(), &mut out);
    out
}

#[test]
fn a_large_build_is_partitioned_and_a_small_one_broadcast() {
    let env = env();
    insta::assert_snapshot!(explain(&env, "SELECT x.s, y.b FROM big x JOIN big y ON x.a = y.a"), @"
    Project [s#2, b#4]
    +- HashJoin Inner, [a#0] = [a#3], RuntimeFilter #1: a#0 -> spark_catalog.default.big.a
       :- Exchange hashpartitioning(a#0)
       :  +- Project [a#0, s#2]
       :     +- Scan spark_catalog.default.big [a#0, s#2], PushedFilters: [isnotnull(a#0)]
       +- Exchange hashpartitioning(a#3)
          +- Project [a#3, b#4]
             +- Scan spark_catalog.default.big [a#0, b#1], PushedFilters: [isnotnull(a#0)] (ids +3)
    ");
    assert_eq!(
        exchanges_of(&env, "SELECT x.s FROM big x JOIN t y ON x.a = y.a"),
        ["BroadcastExchange"]
    );
}

/// `spark.sql.autoBroadcastJoinThreshold` (Spark's `canBroadcastBySize`,
/// `ops/reports/2026-11-03-broadcast-threshold-semantics.md`): a negative
/// value turns broadcasting by size off, 0 broadcasts only an empty build,
/// and a hint broadcasts whatever the threshold.
#[test]
fn the_broadcast_threshold_setting_decides_by_size() {
    let env = env();
    let with = |threshold: &str, sql: &str| {
        let mut config = krishiv_common::config::Config::new();
        config
            .set("spark.sql.autoBroadcastJoinThreshold", threshold)
            .unwrap();
        let plan = env
            .plan_with(sql, config)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let mut out = Vec::new();
        exchanges(plan.explain(), &mut out);
        out
    };
    let small = "SELECT x.s FROM big x JOIN t y ON x.a = y.a";
    let partitioned = [
        "Exchange hashpartitioning(a#0)",
        "Exchange hashpartitioning(a#3)",
    ];
    assert_eq!(with("10m", small), ["BroadcastExchange"]);
    assert_eq!(with("-1", small), partitioned);
    assert_eq!(with("-10", small), partitioned);
    assert_eq!(with("0", small), partitioned);
    // Raised past the large build's estimate, it is broadcast too.
    assert_eq!(
        with("1p", "SELECT x.s FROM big x JOIN big y ON x.a = y.a"),
        ["BroadcastExchange"]
    );
    assert_eq!(
        with(
            "-1",
            "SELECT /*+ BROADCAST(y) */ x.s FROM big x JOIN t y ON x.a = y.a"
        ),
        ["BroadcastExchange"]
    );
}

#[test]
fn hints_choose_the_distribution() {
    let env = env();
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT /*+ SHUFFLE_HASH(y) */ x.s FROM t x JOIN t y ON x.a = y.a"
        ),
        [
            "Exchange hashpartitioning(a#0)",
            "Exchange hashpartitioning(a#3)"
        ]
    );
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT /*+ MERGE(y) */ x.s FROM t x JOIN t y ON x.a = y.a"
        ),
        [
            "Exchange hashpartitioning(a#0)",
            "Exchange hashpartitioning(a#3)"
        ]
    );
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT /*+ BROADCAST(y) */ x.s FROM big x JOIN big y ON x.a = y.a"
        ),
        ["BroadcastExchange"]
    );
}

#[test]
fn the_null_aware_anti_join_always_broadcasts() {
    let env = env();
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT s FROM big WHERE a NOT IN (SELECT /*+ SHUFFLE_HASH */ a FROM big)"
        ),
        ["BroadcastExchange"]
    );
}

#[test]
fn an_aggregate_on_the_join_key_reuses_the_join_partitioning() {
    let env = env();
    // The join placed rows by `x.a` and, equally, by `y.a`: grouping by
    // either needs no exchange; grouping by another column does.
    for key in ["x.a", "y.a"] {
        let sql =
            format!("SELECT {key}, count(*) FROM big x JOIN big y ON x.a = y.a GROUP BY {key}");
        assert_eq!(
            exchanges_of(&env, &sql),
            [
                "Exchange hashpartitioning(a#0)",
                "Exchange hashpartitioning(a#3)"
            ],
            "{sql}"
        );
    }
    let sql = "SELECT x.b, count(*) FROM big x JOIN big y ON x.a = y.a GROUP BY x.b";
    assert_eq!(
        exchanges_of(&env, sql),
        [
            "Exchange hashpartitioning(b#1)",
            "Exchange hashpartitioning(a#0)",
            "Exchange hashpartitioning(a#3)"
        ]
    );
    // A left outer join's build columns are NULL on unmatched rows: only
    // the probe's keys place its output.
    let sql = "SELECT y.a, count(*) FROM big x LEFT JOIN big y ON x.a = y.a GROUP BY y.a";
    assert_eq!(exchanges_of(&env, sql).len(), 3, "{sql}");
}

#[test]
fn a_join_on_an_aggregated_key_exchanges_only_the_other_side() {
    let env = env();
    let sql = "SELECT x.s, g.n FROM big x JOIN \
               (SELECT a, count(*) AS n FROM big GROUP BY a) g ON x.a = g.a";
    insta::assert_snapshot!(explain(&env, sql), @"
    Project [s#2, n#7]
    +- HashJoin Inner, [a#0] = [a#4], RuntimeFilter #1: a#0 -> spark_catalog.default.big.a
       :- Exchange hashpartitioning(a#0)
       :  +- Scan spark_catalog.default.big [a#0, s#2], PushedFilters: [isnotnull(a#0)]
       +- Project [a#0, count(1)#4611686018427387907 AS n#3] (ids +4)
          +- HashAggregate keys=[a#0], functions=[count(1)], sorted runs candidate: [a#0]
             +- Exchange hashpartitioning(a#0)
                +- PartialHashAggregate keys=[a#0], functions=[count(1)], sorted runs candidate: [a#0]
                   +- Project [a#0]
                      +- Scan spark_catalog.default.big [a#0], PushedFilters: [isnotnull(a#0)]
    ");
    // Through a CTE reference, which renames the definition's columns.
    let sql = "WITH g AS (SELECT a, count(*) AS n FROM big GROUP BY a) \
               SELECT x.s, g.n FROM big x JOIN g ON x.a = g.a";
    assert_eq!(
        exchanges_of(&env, sql),
        [
            "Exchange hashpartitioning(a#4)",
            "Exchange hashpartitioning(a#0)"
        ],
        "{sql}"
    );
    // Both sides aggregated on their keys: no exchange above the
    // aggregates.
    let sql = "SELECT g.n, h.n FROM \
               (SELECT a, count(*) AS n FROM big GROUP BY a) g JOIN \
               (SELECT a, count(*) AS n FROM big GROUP BY a) h ON g.a = h.a";
    assert_eq!(exchanges_of(&env, sql).len(), 2, "{sql}");
    // The probe aggregated on its key: only the build is exchanged.
    let sql = "SELECT g.n, y.s FROM (SELECT a, count(*) AS n FROM big GROUP BY a) g \
               JOIN big y ON g.a = y.a";
    let found = exchanges_of(&env, sql);
    assert_eq!(found.len(), 2, "{sql}: {found:?}");
    assert!(
        found.iter().all(|e| e.starts_with("Exchange hash")),
        "{found:?}"
    );
    // Two single partitions are placed alike already.
    let sql = "SELECT /*+ SHUFFLE_HASH(y) */ x.c FROM (SELECT count(*) AS c FROM t) x \
               JOIN (SELECT count(*) AS c FROM t) y ON x.c = y.c";
    assert_eq!(
        exchanges_of(&env, sql),
        ["Exchange SinglePartition", "Exchange SinglePartition"],
        "{sql}"
    );
}

#[test]
fn global_operators_gather_into_one_partition() {
    let env = env();
    assert_eq!(
        exchanges_of(&env, "SELECT count(*) FROM big"),
        ["Exchange SinglePartition"]
    );
    assert_eq!(
        exchanges_of(&env, "SELECT a FROM big LIMIT 3"),
        ["Exchange SinglePartition"]
    );
    assert_eq!(
        exchanges_of(&env, "SELECT a FROM big ORDER BY a DESC"),
        ["Exchange rangepartitioning(a#0 DESC NULLS LAST)"]
    );
    // One row is one partition already; a single partition is clustered.
    assert!(exchanges_of(&env, "SELECT count(*) FROM (SELECT 1 AS x) GROUP BY x").is_empty());
    // A global aggregate's result is one partition: the limit above needs
    // no second gather.
    assert_eq!(
        exchanges_of(&env, "SELECT count(*) FROM big LIMIT 1"),
        ["Exchange SinglePartition"]
    );
}

/// A subquery sees all its rows in one partition: a scalar one must fail
/// on a second row and `EXISTS` must not be false for a partition that
/// holds no match.
#[test]
fn a_subquery_is_gathered_to_one_partition() {
    let env = env();
    for sql in [
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM big WHERE a > 5)",
        "SELECT a FROM t WHERE b > (SELECT b FROM big WHERE a = 1)",
    ] {
        assert_eq!(
            exchanges_of(&env, sql),
            ["Exchange SinglePartition"],
            "{sql}"
        );
    }
}

/// A projection that renames a hash key keeps the placement: a grouping on
/// the alias needs no further exchange.
#[test]
fn an_alias_of_a_hash_key_keeps_the_placement() {
    let env = env();
    let join = "SELECT x.a AS k FROM big x JOIN big y ON x.a = y.a";
    let joined = exchanges_of(&env, join);
    assert_eq!(joined.len(), 2, "{joined:?}");
    assert_eq!(
        exchanges_of(
            &env,
            &format!("SELECT k, count(*) FROM ({join}) GROUP BY k")
        ),
        joined
    );
}

#[test]
fn a_nested_loop_join_broadcasts_its_build() {
    let env = env();
    assert_eq!(
        exchanges_of(&env, "SELECT x.a FROM big x JOIN big y ON x.a < y.a"),
        ["BroadcastExchange"]
    );
}

#[test]
fn exchanges_keep_the_rows() {
    // On one worker an exchange runs as its input: a partitioned join
    // returns the broadcast join's rows.
    let env = env();
    let rows = |hint: &str| {
        let (_, mut rows) = env.rows(&format!(
            "SELECT /*+ {hint}(y) */ x.a, y.s, count(*) FROM t x JOIN t y \
             ON x.a = y.a GROUP BY x.a, y.s"
        ));
        rows.sort();
        rows
    };
    let broadcast = rows("BROADCAST");
    // `a` is NULL for every fourth row (3 and 7), which an inner join drops;
    // each remaining key matches itself once.
    assert_eq!(
        broadcast,
        [
            "0|s0|1", "1|s1|1", "2|s2|1", "4|s4|1", "5|s5|1", "6|s6|1", "8|s8|1", "9|s9|1"
        ]
    );
    assert_eq!(rows("SHUFFLE_HASH"), broadcast);
}

/// A window requires its partitions clustered (P2-T055): an exchange by
/// the partitioning keys below its sort, a single partition without
/// keys, and none where the input is placed so already.
#[test]
fn a_window_requires_its_partitioning() {
    let env = env();
    insta::assert_snapshot!(
        explain(&env, "SELECT a, rank() OVER (PARTITION BY a ORDER BY b) AS r FROM t"),
        @"
    Project [a#0, _we0#4 AS r#3]
    +- Window [_we0], partition=[a#0], order=[b#1 ASC NULLS FIRST]
       +- Sort [a#0 ASC NULLS FIRST, b#1 ASC NULLS FIRST]
          +- Exchange hashpartitioning(a#0)
             +- Scan spark_catalog.default.t [a#0, b#1]
    "
    );
    insta::assert_snapshot!(explain(&env, "SELECT a, sum(b) OVER () AS w FROM t"), @"
    Project [a#0, _we0#4 AS w#3]
    +- Window [_we0], partition=[], order=[]
       +- Sort []
          +- Exchange SinglePartition
             +- Scan spark_catalog.default.t [a#0, b#1]
    ");
    insta::assert_snapshot!(
        explain(&env, "SELECT a, row_number() OVER (ORDER BY b) AS w FROM t"),
        @"
    Project [a#0, _we0#4 AS w#3]
    +- Window [_we0], partition=[], order=[b#1 ASC NULLS FIRST]
       +- Sort [b#1 ASC NULLS FIRST]
          +- Exchange SinglePartition
             +- Scan spark_catalog.default.t [a#0, b#1]
    "
    );
    // Grouped by the partitioning key below: already clustered.
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT a, sum(c) OVER (PARTITION BY a) FROM (SELECT a, count(*) AS c FROM t GROUP BY a)"
        ),
        vec!["Exchange hashpartitioning(a#0)".to_owned()]
    );
    // Grouped by the same keys: clustered already, so only the
    // aggregate's exchange remains.
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT a, b, sum(c) OVER (PARTITION BY a, b) FROM \
             (SELECT a, b, count(*) AS c FROM t GROUP BY a, b)"
        ),
        vec!["Exchange hashpartitioning(a#0, b#1)".to_owned()]
    );
    // Placed by a subset of the partitioning keys (`a` of `a, b`): rows
    // with equal `a, b` share a partition, so no exchange.
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT a, b, sum(c) OVER (PARTITION BY a, b) FROM \
             (SELECT a, max(b) AS b, count(*) AS c FROM t GROUP BY a)"
        ),
        vec!["Exchange hashpartitioning(a#0)".to_owned()]
    );
    // Placed by more keys than the partitioning (`a, b` for `a`): rows with
    // equal `a` may be apart, so the window exchanges by `a` above the
    // aggregate's exchange.
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT a, sum(c) OVER (PARTITION BY a) FROM \
             (SELECT a, b, count(*) AS c FROM t GROUP BY a, b)",
        ),
        vec![
            "Exchange hashpartitioning(a#0)".to_owned(),
            "Exchange hashpartitioning(a#0, b#1)".to_owned(),
        ]
    );
}

/// A window over rows already in the order it needs, within partitions
/// placed as it needs, reuses that order (design P2-T174 unit 4): one sort
/// for both windows. A window keyed otherwise sorts again.
#[test]
fn a_window_reuses_the_order_of_the_window_below() {
    let env = env();
    insta::assert_snapshot!(
        explain(
            &env,
            "SELECT a, r, sum(b) OVER (PARTITION BY a) AS w FROM \
             (SELECT a, b, rank() OVER (PARTITION BY a ORDER BY b) AS r FROM t)"
        ),
        @"
    Project [a#0, r#3, _we0#6 AS w#5]
    +- Window [_we0], partition=[a#0], order=[]
       +- Project [a#0, b#1, _we0#4 AS r#3]
          +- Window [_we0], partition=[a#0], order=[b#1 ASC NULLS FIRST]
             +- Sort [a#0 ASC NULLS FIRST, b#1 ASC NULLS FIRST]
                +- Exchange hashpartitioning(a#0)
                   +- Scan spark_catalog.default.t [a#0, b#1]
    "
    );
    insta::assert_snapshot!(
        explain(
            &env,
            "SELECT a, r, sum(b) OVER (PARTITION BY a ORDER BY a) AS w FROM \
             (SELECT a, b, rank() OVER (PARTITION BY a ORDER BY b) AS r FROM t)"
        ),
        @"
    Project [a#0, r#3, _we0#6 AS w#5]
    +- Window [_we0], partition=[a#0], order=[a#0 ASC NULLS FIRST]
       +- Sort [a#0 ASC NULLS FIRST, a#0 ASC NULLS FIRST]
          +- Project [a#0, b#1, _we0#4 AS r#3]
             +- Window [_we0], partition=[a#0], order=[b#1 ASC NULLS FIRST]
                +- Sort [a#0 ASC NULLS FIRST, b#1 ASC NULLS FIRST]
                   +- Exchange hashpartitioning(a#0)
                      +- Scan spark_catalog.default.t [a#0, b#1]
    "
    );
}

/// The same windows give the same rows whether the upper one reuses the
/// lower one's order or sorts again (`ORDER BY a` within `PARTITION BY a`
/// is one peer group, the whole partition), on enough rows for several
/// drivers and sort buckets.
#[test]
fn a_reused_window_order_gives_the_rows_of_a_new_sort() {
    let env = env_of(20_000);
    let query = |order: &str| {
        let sql = format!(
            "SELECT k, b, r, sum(b) OVER (PARTITION BY k {order}) AS w, \
             count(*) OVER (PARTITION BY k {order}) AS c FROM \
             (SELECT k, b, rank() OVER (PARTITION BY k ORDER BY b DESC) AS r FROM \
             (SELECT a % 97 AS k, b FROM t))"
        );
        let mut rows = env.rows(&sql).1;
        rows.sort();
        (env.plan(&sql).unwrap().explain().to_string(), rows)
    };
    let (reused, rows) = query("");
    let (sorted, again) = query("ORDER BY k");
    assert_eq!(reused.matches("Sort [").count(), 1, "{reused}");
    assert_eq!(sorted.matches("Sort [").count(), 2, "{sorted}");
    assert_eq!(rows.len(), 20_000);
    assert_eq!(rows, again);
}

/// `DISTRIBUTE BY` (Spark's `RepartitionByExpression`) always places a hash
/// exchange on its expressions, computed below it and dropped above it; a
/// grouping on the same column above needs no second one, as in Spark.
#[test]
fn distribute_by_places_a_hash_exchange_on_its_expressions() {
    let env = env();
    insta::assert_snapshot!(explain(&env, "SELECT a FROM t DISTRIBUTE BY b + 1"), @"
    Project [a#0]
    +- Project [a#0, b#1]
       +- Exchange hashpartitioning(_key2#4611686018427387904)
          +- Project [(b#1 + 1L)]
             +- Scan spark_catalog.default.t [a#0, b#1]
    ");
    assert_eq!(
        exchanges_of(
            &env,
            "SELECT a, count(*) FROM (SELECT a FROM big DISTRIBUTE BY a) GROUP BY a"
        ),
        ["Exchange hashpartitioning(a#0)"]
    );
    let (_, mut rows) = env.rows("SELECT a, s FROM t DISTRIBUTE BY s SORT BY a");
    rows.sort();
    let (_, mut want) = env.rows("SELECT a, s FROM t");
    want.sort();
    assert_eq!(rows, want);
}
