// SPDX-License-Identifier: Apache-2.0
//! `rebuild`: a plan node with its children or expressions mapped, the same `Arc` when none changed.

use std::sync::Arc;

use super::LogicalPlan;

/// Visits a node's `Arc` slots of one kind (children or expressions).
pub(super) type Slots<T> = fn(&mut LogicalPlan, &mut dyn FnMut(&mut Arc<T>));

/// Maps `old` (the current slots, in visiting order) through `f` and writes
/// the results back with `slots` when any changed.
pub(super) fn rebuild<T, E>(
    plan: Arc<LogicalPlan>,
    old: Vec<Arc<T>>,
    f: &mut impl FnMut(Arc<T>) -> Result<Arc<T>, E>,
    slots: Slots<T>,
) -> Result<Arc<LogicalPlan>, E> {
    let mut new = Vec::with_capacity(old.len());
    let mut changed = false;
    for item in old {
        let next = f(Arc::clone(&item))?;
        changed |= !Arc::ptr_eq(&next, &item);
        new.push(next);
    }
    if !changed {
        return Ok(plan);
    }
    let mut plan = Arc::unwrap_or_clone(plan);
    let mut new = new.into_iter();
    slots(&mut plan, &mut |slot| {
        if let Some(next) = new.next() {
            *slot = next;
        }
    });
    Ok(Arc::new(plan))
}
