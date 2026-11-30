// SPDX-License-Identifier: Apache-2.0
//! Bounds of the constraints a node holds, on resolved plans.

use std::sync::Arc;

use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{LogicalPlan, SourceId};
use krishiv_types::DataType;

use super::{MAX_NODE_CONSTRAINTS, Memo, same};

fn resolve(sql: &str) -> Arc<LogicalPlan> {
    let columns = ["a", "b"]
        .iter()
        .map(|n| TableColumn {
            name: (*n).to_owned(),
            data_type: DataType::Long,
            nullable: true,
            char_varchar: None,
        })
        .collect();
    let catalog = MemoryCatalog::new("spark_catalog").with_table(&["default"], "t", columns, None);
    let ctx = context(catalog, ResolutionConf::default());
    let plan =
        krishiv_sql::parse_and_lower(sql, &krishiv_sql::ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let root = Arc::clone(
        block_on(DefaultAnalyzer.analyze(&plan, &ctx))
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
            .plan
            .root(),
    );
    without_aliases(root)
}

fn without_aliases(plan: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let rebuilt = plan
        .map_children(|c| Ok::<_, ()>(without_aliases(c)))
        .unwrap_or_else(|()| unreachable!());
    crate::project::remove_alias(rebuilt)
}

/// A stack of projections that each keep `a` and alias it twice: every level
/// holds its renamed constraints and its input's once each (a constraint over
/// the kept `a` is in both), and never more than [`MAX_NODE_CONSTRAINTS`].
#[test]
fn a_repeated_alias_stack_holds_each_constraint_once_and_stays_capped() {
    let mut sql = "SELECT a FROM t WHERE a > 1L AND a < 9L AND a <> 4L AND b = a".to_owned();
    for _ in 0..60 {
        sql = format!("SELECT a, a AS c0, a AS c1 FROM ({sql})");
    }
    let root = resolve(&sql);
    let mut memo = Memo::for_root(&root);
    let mut at = Arc::clone(&root);
    loop {
        let held = memo.constraints(&at);
        assert!(held.len() <= MAX_NODE_CONSTRAINTS, "{} at {at}", held.len());
        for (i, c) in held.iter().enumerate() {
            assert!(!held[..i].iter().any(|o| same(o, c)), "{c} twice at {at}");
        }
        let mut first = None;
        at.for_each_child(&mut |c| {
            first.get_or_insert_with(|| Arc::clone(c));
        });
        let Some(next) = first else {
            break;
        };
        at = next;
    }
    // Each level adds the three spellings of the constraints over `a` to its
    // input's, so sixty levels reach the cap.
    assert_eq!(memo.constraints(&root).len(), MAX_NODE_CONSTRAINTS);
}
