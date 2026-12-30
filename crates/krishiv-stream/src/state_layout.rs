// SPDX-License-Identifier: Apache-2.0
//! The place of each operator state in the query's state instances (design `0.4-state-format-1.md` §1.1): the slot
//! that starts its keys after the key group, and the id of the schema its values are written in.
//!
//! A slot is unique in the query and never used again; the manifest keeps the slots of the states it
//! holds and the first slot no state has had. One state instance holds every state of an operator
//! for a key-group range.

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError, KrishivStateSlotsExhausted};
use krishiv_state::{
    Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId, StateSlot, StateSlots,
    StateSnapshot, ValueSchemaId,
};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;

/// The slots a query has over its life.
pub const STATE_SLOTS: u32 = 1 << 16;

/// Where the rows of one state are and which schema its values have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatePlace {
    /// The slot of its keys.
    pub slot: StateSlot,
    /// The schema id its values are written with.
    pub value_schema: ValueSchemaId,
}

/// The states of one operator in its instances.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperatorLayout {
    /// The states of the plan, by name.
    pub states: BTreeMap<String, StatePlace>,
    /// The slots of the states the plan no longer has: the open deletes their rows.
    pub retired: Vec<StateSlot>,
}

impl OperatorLayout {
    /// The layout of an operator with the states `names`: a state of `stored` keeps its place, another
    /// takes the slot `next`, which moves on. A state only `stored` has is retired.
    ///
    /// # Errors
    /// `KRISHIV_STATE_SLOTS_EXHAUSTED` when no slot is left.
    pub fn assign<'a>(
        names: impl IntoIterator<Item = &'a str>,
        stored: &BTreeMap<String, StatePlace>,
        next: &mut u32,
    ) -> Result<Self, KrishivError> {
        let mut states = BTreeMap::new();
        for name in names {
            let place = match stored.get(name) {
                Some(place) => *place,
                None => StatePlace {
                    slot: take_slot(next)?,
                    value_schema: ValueSchemaId::default(),
                },
            };
            states.insert(name.to_owned(), place);
        }
        let retired = stored
            .iter()
            .filter(|(name, _)| !states.contains_key(*name))
            .map(|(_, place)| place.slot)
            .collect();
        Ok(Self { states, retired })
    }

    /// The place of state `name`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the operator has no such state.
    pub fn place(&self, name: &str) -> Result<StatePlace, KrishivError> {
        self.states.get(name).copied().ok_or_else(|| {
            InternalError {
                message: format!("the operator's state layout has no state `{name}`"),
            }
            .into()
        })
    }

    /// The slots a handle of the operator is opened with.
    #[must_use]
    pub fn slots(&self) -> StateSlots {
        StateSlots::new(
            self.states.values().map(|place| place.slot),
            self.retired.iter().copied(),
        )
    }
}

/// What a stateful operator restores from a checkpoint.
#[derive(Debug, Clone)]
pub struct RestoreFrom {
    /// The epoch of the checkpoint; a snapshot of a range that was idle at it is older.
    pub epoch: EpochId,
    /// The snapshots the checkpoint names, of this operator and perhaps of others; empty when the
    /// checkpoint has no state for the operator, which then starts empty.
    pub snapshots: Vec<StateSnapshot>,
}

/// Opens the one state instance of a task of `operator`, which holds every state of `layout` for the
/// task's key groups: empty without a checkpoint or without snapshots in it, else from the snapshots of the operator in it,
/// which the backend checks to cover the key groups.
///
/// # Errors
/// `INTERNAL_ERROR` when `restore` has snapshots but none of this operator; the errors of
/// [`StateBackend::open`].
pub async fn open_state(
    backend: &dyn StateBackend,
    ctx: &StreamTaskContext,
    operator: StateOperatorId,
    layout: &OperatorLayout,
    restore: Option<&RestoreFrom>,
) -> Result<Box<dyn StateHandle>, KrishivError> {
    let namespace = StateNamespace {
        query: ctx.query,
        operator,
    };
    let all = restore.map_or(&[][..], |r| r.snapshots.as_slice());
    let from: Vec<StateSnapshot> = (all.iter())
        .filter(|snapshot| snapshot.namespace == namespace)
        .cloned()
        .collect();
    if from.is_empty() && !all.is_empty() {
        return Err(InternalError {
            message: format!(
                "no snapshot of the state of operator {} to restore",
                operator.0
            ),
        }
        .into());
    }
    let groups = ctx.key_groups.clone();
    let slots = layout.slots();
    let from = restore.map(|r| Restore {
        epoch: r.epoch,
        snapshots: &from,
    });
    backend
        .open(&namespace, ctx.generation, groups, &slots, from)
        .await
}

fn take_slot(next: &mut u32) -> Result<StateSlot, KrishivError> {
    let slot = u16::try_from(*next).map_err(|_| KrishivStateSlotsExhausted {
        limit: STATE_SLOTS.to_string(),
    })?;
    *next += 1;
    Ok(StateSlot(slot))
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn slots(layout: &OperatorLayout) -> Vec<(&str, u16)> {
        let states = layout.states.iter();
        states.map(|(n, p)| (n.as_str(), p.slot.0)).collect()
    }

    #[test]
    fn a_state_keeps_its_slot_and_a_retired_one_is_never_used_again() {
        let mut next = 3;
        let first = OperatorLayout::assign(["l", "r"], &BTreeMap::new(), &mut next).unwrap();
        assert_eq!((slots(&first), next), (vec![("l", 3), ("r", 4)], 5));
        assert_eq!(first.retired, []);

        let second = OperatorLayout::assign(["a", "r"], &first.states, &mut next).unwrap();
        assert_eq!((slots(&second), next), (vec![("a", 5), ("r", 4)], 6));
        assert_eq!(second.retired, [StateSlot(3)]);
        assert_eq!(second.slots().live(), [StateSlot(5), StateSlot(4)]);
        assert_eq!(second.slots().retired(), [StateSlot(3)]);

        // `l` comes back: a new slot, not the one whose rows were deleted.
        let third = OperatorLayout::assign(["l", "r"], &second.states, &mut next).unwrap();
        assert_eq!(slots(&third), [("l", 6), ("r", 4)]);
        assert!(third.place("a").is_err());
    }

    #[test]
    fn the_last_slot_is_used_and_no_slot_wraps() {
        let mut next = STATE_SLOTS - 1;
        let last = OperatorLayout::assign(["s"], &BTreeMap::new(), &mut next).unwrap();
        assert_eq!((slots(&last), next), (vec![("s", u16::MAX)], STATE_SLOTS));
        let refused = OperatorLayout::assign(["s", "t"], &last.states, &mut next).unwrap_err();
        assert_eq!(
            refused.error_class(),
            ErrorClass::KrishivStateSlotsExhausted
        );
        assert_eq!(next, STATE_SLOTS);
    }
}
