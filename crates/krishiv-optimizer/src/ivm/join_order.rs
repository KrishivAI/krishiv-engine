// SPDX-License-Identifier: Apache-2.0
//! The join order of an incremental view ([`order_joins`]; design `0.4-ivm-shared-state-cost.md` S2). A refresh
//! keeps both inputs of every join, so the best order is the one whose intermediate results are smallest in
//! total, not the one that is fastest to run once.

use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_plan::Plan;

use crate::estimate::Memo;
use crate::join_order::{JoinCost, Settings, reorder};
use crate::{Statistics, Trace, prune_and_tidy};

/// `plan` (optimized with [`crate::Options::for_incremental`]) with each tree of inner joins in the order whose
/// arrangements are estimated to hold the fewest bytes: rows times the width of the columns still read, over
/// both inputs of every join. The output columns keep their positions.
///
/// Call it once, when the view's state is created, and store the plan it gives with the view: the state of every
/// later refresh has that plan's shape. [`super::incrementalize`] reads no statistics, so it keeps the order.
///
/// `stats` may hold row counts alone. A join column without a distinct count then has at most as many values as the
/// smallest table among the columns it equals has rows, so two foreign keys to one small table are not taken for a key.
///
/// A tree with an input of unknown size keeps its order. An outer, semi or anti join is an input of the tree above
/// it and keeps its place; the inner joins on each side of it may be ordered. The estimate counts every
/// intermediate result, also one that [`super::incrementalize`] does not arrange because the joins on both sides
/// of it have the same key.
///
/// # Errors
///
/// `INTERNAL_ERROR` when `plan` is not resolved or no thread can be started, or a rule's error.
pub fn order_joins(plan: &Plan, stats: &dyn Statistics) -> Result<Plan, KrishivError> {
    if !plan.root().is_resolved() {
        return Err(InternalError {
            message: "ordering the joins of a view needs a resolved plan".to_owned(),
        }
        .into());
    }
    let settings = Settings {
        cost: JoinCost::State,
        prune_first: false,
        ..Settings::default()
    };
    let root = plan.root();
    let ordered = krishiv_common::stack::on_big_stack(|| {
        let (ordered, _) = reorder(root, stats, true, settings, &mut Memo::default());
        if Arc::ptr_eq(&ordered, root) {
            return Ok(ordered);
        }
        prune_and_tidy(&ordered, Some(stats), &mut Trace::off())
    })
    .ok_or_else(|| InternalError {
        message: "cannot start an optimizer thread".to_owned(),
    })??;
    // Too deep a plan is the only failure: the order as written is right too.
    Ok(Plan::try_new(ordered).unwrap_or_else(|_| plan.clone()))
}
