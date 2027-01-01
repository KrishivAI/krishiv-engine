// SPDX-License-Identifier: Apache-2.0
//! When a refresh recomputes because so much changed, and the join order that a view's state keeps.

use std::collections::BTreeMap;

use crate::mv::maintain::tests::{FEED, GROUPED, World, root};
use crate::mv::store::RefreshCost;

const CHAIN: &str =
    "SELECT s.v, d.name, e.zone FROM s JOIN d ON s.k = d.k JOIN e ON d.name = e.name";

#[test]
fn cost_numbers_in_history() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    assert_eq!(
        w.last().cost,
        None,
        "a first refresh has nothing to compare"
    );
    // One of the at most 4 + 4 rows that a change of every row removes and adds.
    w.ok("INSERT INTO s VALUES (1, 12)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    let numbers = |changed, estimate| {
        Some(RefreshCost {
            changed_rows: Some(changed),
            estimate_permille: Some(estimate),
            threshold_permille: Some(300),
        })
    };
    assert_eq!(w.last().cost, numbers(1, 125));
    let before = w.state();

    // Three of 4 + 4.
    w.ok("DELETE FROM s WHERE k = 1");
    assert_eq!(w.refresh(GROUPED), ["cost_model_full"]);
    assert_eq!(w.last().cost, numbers(3, 375));
    let after = w.state();
    assert_ne!(root(&after).query_id, root(&before).query_id);

    // The recompute's state is the next one to go on from.
    w.ok("INSERT INTO s VALUES (2, 22)");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert_eq!(root(&w.state()).query_id, root(&after).query_id);
}

#[test]
fn cost_never_consulted_outside_auto() {
    let w = World::new();
    w.create("INCREMENTAL ALWAYS", GROUPED);
    w.ok("DELETE FROM s WHERE k = 1");
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert_eq!(w.last().cost, None);

    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("DELETE FROM s WHERE k = 1");
    w.ok("REFRESH MATERIALIZED VIEW v FULL");
    w.assert_holds(GROUPED);
    assert_eq!(w.last().reasons, ["full_requested"]);
    assert_eq!(w.last().cost, None);
}

#[test]
fn the_threshold_is_a_setting() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("SET krishiv.ivm.recomputeThreshold.mixedPercent = 10");
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(GROUPED), ["cost_model_full"]);
    assert_eq!(w.last().cost.unwrap().threshold_permille, Some(100));
}

/// A refresh in which the largest table did not change has a limit of its own.
#[test]
fn changes_of_the_smaller_tables_have_their_own_threshold() {
    let query = "SELECT s.v, d.name FROM s JOIN d ON s.k = d.k";
    let w = World::new();
    w.ok("INSERT INTO s VALUES (1, 13), (1, 14), (2, 23), (2, 24), (2, 25)");
    w.create("INCREMENTAL AUTO", query);
    w.ok("INSERT INTO d VALUES (3, 'three')");
    assert_eq!(w.refresh(query), [""; 0]);
    assert_eq!(w.last().cost.unwrap().threshold_permille, Some(800));

    w.ok("SET krishiv.ivm.recomputeThreshold.dimensionPercent = 5");
    w.ok("INSERT INTO d VALUES (4, 'four')");
    assert_eq!(w.refresh(query), ["cost_model_full"]);
    assert_eq!(w.last().cost.unwrap().threshold_permille, Some(50));

    // The largest table changed too: the other limit holds.
    w.ok("INSERT INTO d VALUES (5, 'five')");
    w.ok("INSERT INTO s VALUES (1, 15)");
    assert_eq!(w.refresh(query), [""; 0]);
    assert_eq!(w.last().cost.unwrap().threshold_permille, Some(300));
}

/// A commit without file statistics does not say how many rows it added: the refresh stays incremental.
#[test]
fn an_unknown_number_of_changed_rows_is_no_reason_to_recompute() {
    let w = World::new();
    w.create("INCREMENTAL AUTO", GROUPED);
    w.ok("INSERT INTO s VALUES (1, 1), (1, 2), (1, 3), (1, 4), (1, 5), (1, 6)");
    let log = w.dir.path().join("wh/s/_delta_log");
    let commits = std::fs::read_dir(&log).unwrap().map(|f| f.unwrap().path());
    let newest = commits
        .filter(|f| f.extension().is_some_and(|e| e == "json"))
        .max()
        .unwrap();
    let mut lines = String::new();
    for line in std::fs::read_to_string(&newest).unwrap().lines() {
        let mut action: serde_json::Value = serde_json::from_str(line).unwrap();
        if let Some(add) = action.get_mut("add") {
            assert!(add.as_object_mut().unwrap().remove("stats").is_some());
        }
        lines += &format!("{action}\n");
    }
    std::fs::write(&newest, lines).unwrap();
    assert_eq!(w.refresh(GROUPED), [""; 0]);
    assert_eq!(w.last().cost, Some(RefreshCost::default()));
}

/// The state keeps the row counts its joins were ordered by, however the tables grow, until it is made again.
#[test]
fn the_join_order_stays_with_the_state() {
    let w = World::new();
    w.ok("SET krishiv.ivm.recomputeThreshold.mixedPercent = 100");
    w.ok(&format!(
        "CREATE TABLE e (name STRING, zone INT) USING delta {FEED}"
    ));
    w.ok("INSERT INTO e VALUES ('one', 1)");
    w.create("INCREMENTAL AUTO", CHAIN);
    w.assert_holds(CHAIN);
    let first = w.state();
    let rows = |of: &BTreeMap<String, u64>| {
        let mut rows: Vec<u64> = of.values().copied().collect();
        rows.sort_unstable();
        rows
    };
    assert_eq!(rows(&root(&first).source_rows), [1, 2, 3]);

    w.ok("INSERT INTO e VALUES ('two', 2), ('three', 3), ('four', 4), ('five', 5), ('six', 6)");
    assert_eq!(w.refresh(CHAIN), [""; 0]);
    w.ok("INSERT INTO d VALUES (3, 'three')");
    w.ok("INSERT INTO s VALUES (3, 30)");
    assert_eq!(w.refresh(CHAIN), [""; 0]);
    assert_eq!(root(&w.state()).source_rows, root(&first).source_rows);

    w.ok("REFRESH MATERIALIZED VIEW v FULL");
    w.assert_holds(CHAIN);
    assert_eq!(rows(&root(&w.state()).source_rows), [3, 4, 6]);
    w.ok("INSERT INTO s VALUES (1, 12)");
    assert_eq!(w.refresh(CHAIN), [""; 0]);
}

/// The cheapest order joins the two small tables first, on an inequality no refresh can maintain: the view keeps the
/// written order instead of being recomputed. The view reads no other column of `d` and `e`: a wider one makes
/// `s` with `e` the cheapest first join, which a refresh can run.
#[test]
fn an_order_no_refresh_can_run_leaves_the_written_one() {
    let query = "SELECT s.v FROM s JOIN d ON s.k = d.k \
                 JOIN e ON s.v = e.zone AND d.k < e.zone";
    let w = World::new();
    w.ok("SET krishiv.ivm.recomputeThreshold.mixedPercent = 100");
    w.ok(&format!(
        "CREATE TABLE e (name STRING, zone INT) USING delta {FEED}"
    ));
    w.ok("INSERT INTO e VALUES ('one', 10)");
    w.ok("INSERT INTO s SELECT CAST(id % 2 + 1 AS INT), CAST(id % 20 AS INT) FROM range(200)");
    w.create("INCREMENTAL AUTO", query);
    w.assert_holds(query);
    w.ok("INSERT INTO s VALUES (2, 10)");
    assert_eq!(w.refresh(query), [""; 0]);
    w.ok("INSERT INTO d VALUES (3, 'three')");
    assert_eq!(w.refresh(query), [""; 0]);
}

/// As written, each join reads a grouped table on its whole key, so the rows stay unique on `id`. The cheapest order
/// joins the two small tables first, on an inequality: `id` is no longer proven unique, and the view keeps the
/// written order instead of failing.
#[test]
fn an_order_that_loses_the_primary_key_leaves_the_written_one() {
    let query = "SELECT a.id, b.y FROM (SELECT id, max(x) AS x FROM a GROUP BY id) a \
                 JOIN (SELECT b, max(y) AS y FROM b GROUP BY b) b ON a.x = b.b \
                 JOIN (SELECT c FROM c GROUP BY c) c ON b.y = c.c AND a.id < c.c";
    let w = World::new();
    w.ok("SET krishiv.ivm.recomputeThreshold.mixedPercent = 100");
    for table in ["a (id INT, x INT)", "b (b INT, y INT)", "c (c INT)"] {
        w.ok(&format!("CREATE TABLE {table} USING delta {FEED}"));
    }
    w.ok("INSERT INTO a VALUES (1, 1), (2, 2)");
    w.ok("INSERT INTO b SELECT CAST(id AS INT), CAST(id % 20 + 5 AS INT) FROM range(2000)");
    w.ok("INSERT INTO c VALUES (6)");
    w.create("PRIMARY KEY (id) INCREMENTAL AUTO", query);
    w.assert_holds(query);
    w.ok("INSERT INTO a VALUES (3, 21), (4, 3)");
    assert_eq!(w.refresh(query), [""; 0]);
    w.ok("INSERT INTO c VALUES (8)");
    assert_eq!(w.refresh(query), [""; 0]);
}

/// `regr_count` counts the rows with both arguments, also beside a sum of doubles.
#[test]
fn a_count_of_pairs_follows_its_source() {
    let query = "SELECT k IS NULL AS no_key, count(*) AS n, regr_count(v, k) AS pairs FROM s GROUP BY k IS NULL";
    let w = World::new();
    w.ok("SET krishiv.ivm.recomputeThreshold.mixedPercent = 100");
    w.create("INCREMENTAL AUTO", query);
    w.ok("INSERT INTO s VALUES (1, NULL), (2, NULL), (1, 12), (NULL, 5)");
    assert_eq!(w.refresh(query), [""; 0]);
    // A whole partition, and only a part of the group's rows.
    w.ok("DELETE FROM s WHERE k = 1");
    assert_eq!(w.refresh(query), [""; 0]);
}

/// State from before the counts were kept was made by the joins as written.
#[test]
fn state_without_row_counts_goes_on_in_the_written_order() {
    let query = "SELECT s.v, d.name FROM s JOIN d ON s.k = d.k";
    let w = World::new();
    w.create("INCREMENTAL AUTO", query);
    w.edit(|entry| entry.state.root.as_mut().unwrap().source_rows.clear());
    w.ok("INSERT INTO s VALUES (2, 21)");
    assert_eq!(w.refresh(query), [""; 0]);
    assert!(root(&w.state()).source_rows.is_empty());
}
