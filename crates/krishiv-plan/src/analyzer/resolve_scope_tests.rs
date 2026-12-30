// SPDX-License-Identifier: Apache-2.0
//! Tests of `scope_signatures` and `relation_kids` (the expression walk is shared, once per pass).

use std::collections::HashMap;
use std::sync::Arc;

use super::{relation_kids, scope_signatures};
use crate::analyzer::bind::addr;
use crate::function::Builtin;
use crate::{Expr, LogicalPlan, SubqueryKind};

/// An expression `levels` deep in which each level reads the one below twice, one
/// `EXISTS` subquery at the bottom: 2^`levels` paths, about 2 x `levels` nodes.
fn shared_dag(levels: usize) -> (Arc<Expr>, Arc<LogicalPlan>) {
    let bottom = Expr::subquery(SubqueryKind::Exists, LogicalPlan::table(["s"]));
    let crate::ExprNode::Subquery { plan, .. } = &bottom.node else {
        unreachable!("built as a subquery")
    };
    let plan = Arc::clone(plan);
    // Under one `NOT`, so the copies of each level share the one subquery expression.
    let bottom = Expr::builtin(Builtin::Not, vec![bottom]);
    let top = (0..levels).fold(bottom, |e, _| {
        Expr::builtin(Builtin::And, vec![e.clone(), e])
    });
    (Arc::new(top), plan)
}

#[test]
fn a_shared_expression_dag_is_walked_once_per_pass() {
    let (pred, sub) = shared_dag(60);
    // 200 relations hold the same predicate.
    let root = Arc::new((0..200).fold(LogicalPlan::table(["t"]), |p, _| {
        p.filter(Arc::clone(&pred))
    }));
    let mut subs = HashMap::new();
    let kids = relation_kids(&root, &mut subs);
    assert_eq!(kids.len(), 2, "the input, then the subquery plan once");
    assert!(Arc::ptr_eq(&kids[1], &sub));
    let memo = subs.len();
    assert!(
        (60..=2 * 60 + 2).contains(&memo),
        "{memo} expressions memoized"
    );
    let mut p = Arc::clone(&kids[0]);
    for _ in 1..200 {
        let next = relation_kids(&p, &mut subs);
        assert!(Arc::ptr_eq(&next[1], &sub));
        p = Arc::clone(&next[0]);
    }
    assert_eq!(subs.len(), memo, "the other relations reuse the memo");

    // A scope inside the subquery signs every relation above it, all alike but nonzero.
    let scope = crate::analyzer::views::ViewScope {
        collation: Some(krishiv_types::Collation::UTF8_LCASE),
        ansi: None,
        timestamp_ntz: None,
    };
    let scopes = HashMap::from([(addr(&*sub), scope)]);
    let sigs = scope_signatures(&root, &scopes);
    assert_eq!(
        sigs.len(),
        200 + 2,
        "200 filters, the table and the subquery plan"
    );
    assert_ne!(sigs[&addr(&*sub)], 0);
    assert_eq!(
        sigs.values().filter(|&&s| s == 0).count(),
        1,
        "only `t` holds no scope"
    );
    assert_ne!(sigs[&addr(&*root)], 0);
}

#[test]
fn no_scopes_sign_nothing() {
    let (pred, _) = shared_dag(4);
    let root = Arc::new(LogicalPlan::table(["t"]).filter(pred));
    assert!(scope_signatures(&root, &HashMap::new()).is_empty());
}
