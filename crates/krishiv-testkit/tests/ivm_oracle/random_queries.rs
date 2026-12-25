// SPDX-License-Identifier: Apache-2.0
//! Random queries over the incremental shapes (P6-PULL-7): generated filter, join, projection, DISTINCT,
//! aggregate and UNION ALL queries, each planned by `ivm::incrementalize` and recomputed in full after every
//! epoch of random inserts, updates and deletes.
//!
//! What is compared today: the rewrite agrees with `classify`, and every key the incremental plan promises
//! (`unique_keys`, `output_key`) holds in the recomputed result after every epoch. No code on main executes a
//! whole ΔQ yet (M3's refresher), so incremental refresh against full refresh is not compared here.

use std::collections::BTreeSet;

use krishiv_common::config::Config;
use krishiv_optimizer::ivm::{Classification, IvmOptions, Rewrite, classify, incrementalize};
use krishiv_optimizer::{NoStatistics, Options, optimize_with_udfs_options};
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Plan, SourceId};
use krishiv_types::DataType;
use krishiv_udf_sdk::UdfLibrary;

use crate::changes::{Bag, Changes, Rng, apply, fixed_seeds, seeds};
use crate::reference::{Batch, Col, Table, Ty};

const T: [Col; 2] = [
    Col {
        name: "k",
        ty: Ty::Int,
    },
    Col {
        name: "v",
        ty: Ty::Int,
    },
];
const U: [Col; 2] = [
    Col {
        name: "k",
        ty: Ty::Int,
    },
    Col {
        name: "x",
        ty: Ty::Int,
    },
];

const QUERIES_PER_SEED: usize = 8;
const EPOCHS: usize = 4;

/// One random query over `t` and `u`.
fn query(rng: &mut Rng) -> String {
    let (from, value) = match rng.below(4) {
        0 => ("t JOIN u ON t.k = u.k", "u.x"),
        1 => ("t LEFT JOIN u ON t.k = u.k", "u.x"),
        _ => ("t", "t.v"),
    };
    let filter = match rng.below(5) {
        0 => " WHERE t.v > 0",
        1 => " WHERE t.v IS NULL OR t.k = 1",
        2 => " WHERE t.k IS NOT NULL",
        _ => "",
    };
    match rng.below(7) {
        0 => format!("SELECT t.k, {value} + 1 AS y FROM {from}{filter}"),
        1 => format!("SELECT DISTINCT t.k, {value} AS y FROM {from}{filter}"),
        2 => {
            let agg = aggregate(rng, value);
            let having = if rng.chance(30) {
                " HAVING count(*) > 1"
            } else {
                ""
            };
            format!("SELECT t.k, {agg} AS a FROM {from}{filter} GROUP BY t.k{having}")
        }
        3 => format!("SELECT {} AS a FROM {from}{filter}", aggregate(rng, value)),
        4 => format!("SELECT DISTINCT t.k FROM {from}{filter}"),
        5 => format!("SELECT t.k FROM {from}{filter} UNION ALL SELECT k FROM u"),
        _ => format!(
            "SELECT y, count(*) AS n FROM (SELECT DISTINCT t.k, {value} AS y FROM {from}{filter}) s GROUP BY y"
        ),
    }
}

fn aggregate(rng: &mut Rng, value: &str) -> String {
    let f = rng.pick(&["count", "sum", "avg", "min", "max"]);
    if rng.chance(20) {
        "count(*)".to_owned()
    } else {
        format!("{f}({value})")
    }
}

// The failure messages below name the query and the step, never the error or plan value: the parser and
// analyzer also carry the secret statements, so CodeQL reads any of their values as sensitive.

/// `sql` resolved over `t` and `u`, then optimized by the IVM pass subset (the refresher's input).
fn plan(sql: &str) -> Plan {
    let columns = |cols: &[Col]| {
        cols.iter()
            .map(|c| TableColumn {
                name: c.name.to_owned(),
                data_type: DataType::Integer,
                nullable: true,
                char_varchar: None,
            })
            .collect::<Vec<_>>()
    };
    let catalog = MemoryCatalog::new("spark_catalog")
        .with_table(&["default"], "t", columns(&T), None)
        .with_table(&["default"], "u", columns(&U), None);
    let Ok(lowered) =
        krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0))
    else {
        panic!("parse failed: {sql}")
    };
    let Ok(analyzed) =
        block_on(DefaultAnalyzer.analyze(&lowered, &context(catalog, ResolutionConf::default())))
    else {
        panic!("analysis failed: {sql}")
    };
    let Ok(optimized) = optimize_with_udfs_options(
        &analyzed.plan,
        &NoStatistics,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    ) else {
        panic!("optimization failed: {sql}")
    };
    optimized
}

/// The keys the incremental plan of `sql` promises; empty when every refresh recomputes. Panics when the
/// rewrite disagrees with `classify`.
fn promised_keys(sql: &str) -> Option<Vec<Vec<usize>>> {
    let plan = plan(sql);
    let Ok(rewrite) = incrementalize(&plan, &IvmOptions::default()) else {
        panic!("incremental rewrite failed: {sql}")
    };
    match (classify(&plan), rewrite) {
        (Classification::Full(a), Rewrite::Full(b)) if a == b => None,
        (Classification::Incremental { annotations, .. }, Rewrite::Incremental(inc))
            if annotations == inc.annotations() =>
        {
            assert!(inc.delta().operator_ids().is_ok(), "operator ids: {sql}");
            let mut keys = inc.unique_keys();
            keys.extend(inc.output_key());
            Some(keys)
        }
        _ => panic!("the rewrite disagrees with classify: {sql}"),
    }
}

/// Panics if two rows of `rows` agree on the columns of `key`.
fn assert_unique(rows: &[Vec<String>], key: &[usize], at: &str) {
    let mut seen = BTreeSet::new();
    for row in rows {
        let values: Vec<&String> = key.iter().map(|&i| &row[i]).collect();
        assert!(seen.insert(values), "{at}: key {key:?} repeats in {rows:?}");
    }
}

#[test]
fn random_queries_keep_the_keys_their_incremental_plan_promises() {
    let domain = vec![None, Some(0), Some(1), Some(2), Some(-3)];
    let domains = vec![domain.clone(), domain];
    let mut batch = Batch::new();
    let (mut incremental, mut keyed) = (0, 0);
    for seed in seeds() {
        let mut rng = Rng(seed);
        for n in 0..QUERIES_PER_SEED {
            let sql = query(&mut rng);
            let Some(keys) = promised_keys(&sql) else {
                continue;
            };
            incremental += 1;
            keyed += usize::from(!keys.is_empty());
            let mut t_changes = Changes::new(rng.next(), &domains);
            let mut u_changes = Changes::new(rng.next(), &domains);
            let (mut t, mut u) = (Bag::new(), Bag::new());
            for epoch in 0..EPOCHS {
                for (row, w) in t_changes.epoch(6) {
                    apply(&mut t, &row, w);
                }
                for (row, w) in u_changes.epoch(4) {
                    apply(&mut u, &row, w);
                }
                let tables = [
                    Table {
                        name: "t",
                        cols: &T,
                        bag: &t,
                    },
                    Table {
                        name: "u",
                        cols: &U,
                        bag: &u,
                    },
                ];
                let at = format!("seed {seed} query {n} epoch {epoch}: {sql}");
                let Ok(rows) = batch.run_tables(&tables, &sql) else {
                    panic!("full recomputation failed: {at}")
                };
                for key in &keys {
                    assert_unique(&rows, key, &at);
                }
            }
        }
    }
    if fixed_seeds() {
        assert!(incremental > 0 && keyed > 0, "{incremental} {keyed}");
    }
}
