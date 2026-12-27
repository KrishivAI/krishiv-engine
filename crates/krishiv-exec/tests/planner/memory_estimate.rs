// SPDX-License-Identifier: Apache-2.0
//! Estimated memory on planned joins, sorts and top-Ns (MEM-EST, design `0.4-MEM-EST` 4.1-4.2):
//! a hash join's build from its rows and column widths, a sort-merge join's key groups from the
//! target, a top-N's kept rows from its limit.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_exec::ExecutorConfig;
use krishiv_exec::planner::{ExplainNode, MemoryBasis, MemoryEstimate, MemoryTable, MemoryTables};
use krishiv_optimizer::{ColumnStats, TableStats};
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{MemoryCatalog, ResolutionConf, TableColumn};

use super::{Env, table};

const DIM_ROWS: u64 = 1_000_000;

/// `fact` (100 million rows), `dim` (a million rows, `s` of mean length `s_width`) and `bare`
/// (no statistics), all `(a INT, b BIGINT, s STRING)`.
fn env(s_width: f64) -> Env {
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
    let mut catalog = MemoryCatalog::new("spark_catalog");
    let mut tables = MemoryTables::new();
    for (name, rows) in [
        ("fact", Some(100_000_000)),
        ("dim", Some(DIM_ROWS)),
        ("bare", None),
    ] {
        catalog = catalog.with_table(&["default"], name, columns.clone(), None);
        let stats = rows.map(|rows| TableStats {
            rows,
            columns: HashMap::from([(
                "s".to_owned(),
                ColumnStats {
                    avg_width: Some(s_width),
                    ..ColumnStats::default()
                },
            )]),
        });
        let table = MemoryTable::new(Arc::clone(&schema), batches.clone()).with_statistics(stats);
        tables = tables.with_table(&["spark_catalog", "default", name], Arc::new(table));
    }
    Env {
        ctx: context(catalog, ResolutionConf::default()),
        tables: Arc::new(tables),
    }
}

fn find<'a>(node: &'a ExplainNode, name: &str) -> Option<&'a ExplainNode> {
    if node.name == name {
        return Some(node);
    }
    node.children.iter().find_map(|c| find(c, name))
}

/// The memory estimate of the `join` node of `sql`'s plan under `config`.
fn memory(env: &Env, sql: &str, join: &str, config: Config) -> MemoryEstimate {
    let plan = env
        .plan_with(sql, config)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let node = find(plan.explain(), join).unwrap_or_else(|| panic!("no {join} in {plan}"));
    node.facts
        .as_ref()
        .and_then(|f| f.memory)
        .unwrap_or_else(|| panic!("{join} has no memory estimate"))
}

const JOIN: &str = "SELECT fact.b, dim.s FROM fact JOIN dim ON fact.a = dim.a";

#[test]
fn a_hash_build_counts_its_rows_twice_at_their_width() {
    let m = memory(&env(30.0), JOIN, "HashJoin", Config::new());
    assert_eq!(m.basis, MemoryBasis::Statistics);
    assert!(!m.lower_bound);
    // The build holds the key `a` (4 bytes) and the payload `a` and `s` (a 16-byte view and 30
    // bytes) behind an 8-byte hash, in the arena and its finalize copy, plus the index.
    let arena = DIM_ROWS * (8 + 4 + 4 + 16 + 30);
    assert!(m.peak_bytes > 2 * arena, "{m:?}");
    assert!(m.min_bytes < m.peak_bytes / 100, "{m:?}");
}

#[test]
fn a_semi_join_build_holds_no_payload() {
    let inner = memory(&env(30.0), JOIN, "HashJoin", Config::new());
    let semi = memory(
        &env(30.0),
        "SELECT fact.b FROM fact LEFT SEMI JOIN dim ON fact.a = dim.a",
        "HashJoin",
        Config::new(),
    );
    // The inner join's payload, `a` again and `s`, twice; the keys and the index are the same.
    assert_eq!(
        inner.peak_bytes - semi.peak_bytes,
        2 * DIM_ROWS * (4 + 16 + 30)
    );
}

#[test]
fn a_wider_build_column_moves_the_estimate_by_its_bytes() {
    let narrow = memory(&env(30.0), JOIN, "HashJoin", Config::new());
    let wide = memory(&env(130.0), JOIN, "HashJoin", Config::new());
    // 100 more bytes a row, twice (the arena and its copy); the index holds no payload.
    assert_eq!(wide.peak_bytes - narrow.peak_bytes, 2 * 100 * DIM_ROWS);
}

#[test]
fn a_build_without_statistics_has_a_default_basis() {
    let m = memory(
        &env(30.0),
        "SELECT fact.b, bare.s FROM fact JOIN bare ON fact.a = bare.a",
        "HashJoin",
        Config::new(),
    );
    assert_eq!(m.basis, MemoryBasis::Default);
    // `s` took its typed default length, so the real build may be larger.
    assert!(m.lower_bound, "{m:?}");
}

#[test]
fn a_sort_merge_join_holds_one_key_group_per_driver() {
    let mut config = Config::new();
    config
        .set("krishiv.exec.join.strategy", "sortMerge")
        .unwrap();
    config
        .set("krishiv.exec.join.smj.bufferBytes", "1m")
        .unwrap();
    let plan = env(30.0).plan_with(JOIN, config.clone()).unwrap();
    // Each input is sorted, and each sort carries its own estimate.
    let join = find(plan.explain(), "SortMergeJoin").unwrap();
    for sort in &join.children {
        assert_eq!(sort.name, "Sort", "{join}");
        let held = sort.facts.as_ref().and_then(|f| f.memory);
        assert!(held.is_some_and(|m| m.peak_bytes > 0), "{join}");
    }
    let m = memory(&env(30.0), JOIN, "SortMergeJoin", config);
    let drivers = ExecutorConfig::default().compute_threads as u64;
    assert_eq!((m.peak_bytes, m.min_bytes), (drivers << 20, drivers << 20));
}

const TOP: &str = "SELECT a, s FROM dim ORDER BY a LIMIT 100";

#[test]
fn a_top_n_holds_two_tops_of_its_limit_per_driver() {
    let narrow = memory(&env(30.0), TOP, "TopN", Config::new());
    let wide = memory(&env(130.0), TOP, "TopN", Config::new());
    assert_eq!(narrow.basis, MemoryBasis::Statistics);
    assert_eq!(narrow.peak_bytes, narrow.min_bytes);
    // 100 more bytes in each of the 100 kept rows, held twice on every driver; `s` is no key.
    let drivers = ExecutorConfig::default().compute_threads as u64;
    assert_eq!(wide.peak_bytes - narrow.peak_bytes, 2 * drivers * 100 * 100);
}

#[test]
fn a_top_n_keeps_no_more_rows_than_its_input() {
    let few = memory(
        &env(30.0),
        "SELECT a, s FROM (SELECT * FROM dim LIMIT 10) ORDER BY a LIMIT 1000",
        "TopN",
        Config::new(),
    );
    let many = memory(
        &env(30.0),
        "SELECT a, s FROM dim ORDER BY a LIMIT 1000",
        "TopN",
        Config::new(),
    );
    assert!(few.peak_bytes * 50 < many.peak_bytes, "{few:?} {many:?}");
}

#[test]
fn a_sort_estimate_grows_with_its_row_width() {
    let sql = "SELECT a, s FROM dim ORDER BY a";
    let narrow = memory(&env(30.0), sql, "Sort", Config::new());
    let wide = memory(&env(130.0), sql, "Sort", Config::new());
    assert_eq!(narrow.basis, MemoryBasis::Statistics);
    assert!(wide.peak_bytes > narrow.peak_bytes, "{narrow:?} {wide:?}");
}

const NESTED: &str = "SELECT fact.b, dim.s FROM fact JOIN dim ON fact.a < dim.a";

#[test]
fn a_nested_loop_build_holds_its_rows_once_at_their_width() {
    let narrow = memory(&env(30.0), NESTED, "NestedLoopJoin", Config::new());
    let wide = memory(&env(130.0), NESTED, "NestedLoopJoin", Config::new());
    assert_eq!(narrow.basis, MemoryBasis::Statistics);
    assert_eq!(narrow.peak_bytes, narrow.min_bytes);
    // The broadcast build (`dim`, the smaller side) is held once per process.
    assert_eq!(wide.peak_bytes - narrow.peak_bytes, 100 * DIM_ROWS);
}

#[test]
fn a_nested_loop_returning_build_rows_adds_their_match_bitmap() {
    let inner = memory(&env(30.0), NESTED, "NestedLoopJoin", Config::new());
    let full = memory(
        &env(30.0),
        "SELECT fact.b, dim.s FROM fact FULL JOIN dim ON fact.a < dim.a",
        "NestedLoopJoin",
        Config::new(),
    );
    assert_eq!(full.peak_bytes - inner.peak_bytes, DIM_ROWS.div_ceil(8));
}

#[test]
fn an_aggregate_estimates_its_groups_and_has_a_default_basis_without_their_count() {
    let env = env(30.0);
    let m = memory(
        &env,
        "SELECT a, sum(b) FROM dim GROUP BY a",
        "HashAggregate",
        Config::new(),
    );
    // `dim.a` has no distinct count: every row may be its own group.
    assert_eq!(m.basis, MemoryBasis::Default);
    assert!(m.peak_bytes >= DIM_ROWS * 12, "{m:?}");
    assert!(m.min_bytes < m.peak_bytes, "{m:?}");
}

#[test]
fn a_global_aggregate_is_small_whatever_its_input() {
    let m = memory(
        &env(30.0),
        "SELECT sum(b), count(*) FROM fact",
        "HashAggregate",
        Config::new(),
    );
    assert_eq!(m.basis, MemoryBasis::Statistics);
    assert_eq!(m.peak_bytes, m.min_bytes);
    assert!(m.peak_bytes < 64 << 20, "{m:?}");
}

#[test]
fn a_collected_column_moves_the_estimate_with_its_width() {
    let sql = "SELECT a, collect_list(s) FROM dim GROUP BY a";
    let narrow = memory(&env(30.0), sql, "HashAggregate", Config::new());
    let wide = memory(&env(130.0), sql, "HashAggregate", Config::new());
    assert_eq!(wide.peak_bytes - narrow.peak_bytes, 100 * DIM_ROWS);
}

#[test]
fn a_window_estimates_its_largest_partition() {
    let env = env(30.0);
    let over = |sql: &str| memory(&env, sql, "Window", Config::new());
    let whole = over("SELECT sum(b) OVER () FROM fact");
    let keyed = over("SELECT sum(b) OVER (PARTITION BY a) FROM fact");
    // `fact.a` has no distinct count.
    assert_eq!(keyed.basis, MemoryBasis::Default);
    assert_eq!(whole.basis, MemoryBasis::Statistics);
    assert!(whole.min_bytes < whole.peak_bytes, "{whole:?}");
}

#[test]
fn a_filter_over_a_window_keeps_its_estimate() {
    let m = memory(
        &env(30.0),
        "SELECT * FROM (SELECT a, row_number() OVER (ORDER BY b) AS n FROM dim) WHERE n <= 100000",
        "Window",
        Config::new(),
    );
    assert!(m.min_bytes <= m.peak_bytes && m.peak_bytes > 0, "{m:?}");
}

#[test]
fn the_sort_under_a_window_carries_an_estimate() {
    let plan = env(30.0)
        .plan_with(
            "SELECT sum(b) OVER (PARTITION BY a ORDER BY b) FROM dim",
            Config::new(),
        )
        .unwrap();
    let window = find(plan.explain(), "Window").unwrap();
    let sort = find(window, "Sort").unwrap_or_else(|| panic!("no Sort in {plan}"));
    let held = sort.facts.as_ref().and_then(|f| f.memory);
    assert!(held.is_some_and(|m| m.peak_bytes > 0), "{plan}");
}
