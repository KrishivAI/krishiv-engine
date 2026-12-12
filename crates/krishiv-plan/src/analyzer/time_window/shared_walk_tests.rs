// SPDX-License-Identifier: Apache-2.0
//! Tests that the helper-name walks visit a shared plan node once.

use super::*;

/// `df = df.union(&df)` repeated shares each child: the walks over the input visit each
/// distinct node once, so forty levels cost forty visits, not 2^40 (this test would not end).
#[test]
fn the_helper_name_walks_visit_a_shared_plan_once() {
    let mut p = Arc::new(LogicalPlan::table(["t"]));
    for _ in 0..40 {
        p = Arc::new(LogicalPlan::new(PlanNode::Union {
            inputs: vec![Arc::clone(&p), Arc::clone(&p)],
            by_name: false,
            allow_missing_columns: false,
        }));
    }
    assert!(input_names(&p).is_empty());
    assert!(column_names(&p).is_empty());
}
