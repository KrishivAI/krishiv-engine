// SPDX-License-Identifier: Apache-2.0
//! The place of each operator state in the query's state instances (design `0.4-state-format-1.md` §1.1): the slot
//! that starts its keys after the key group, and the id of the schema its values are written in.
//!
//! A slot is unique in the query and never used again; the manifest keeps the slots of the states it
//! holds and the first slot no state has had. One state instance holds every state of an operator
//! for a key-group range.

use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivStateSlotsExhausted,
};
use krishiv_state::key::window_bound;
use krishiv_state::{
    KeyGroup, Restore, SCHEMA_ID_BYTES, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlot, StateSlots, StateSnapshot, ValueSchemaId, put_schema_id, take_schema_id,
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

/// The first byte of a value that never expires (the header of a value with a TTL starts with another).
const NO_TTL: u8 = 0x00;

impl StatePlace {
    /// Starts a value that never expires and has `len` bytes of its own: the flag and the schema id.
    pub(crate) fn start_value(self, len: usize) -> BytesMut {
        let mut value = BytesMut::with_capacity(1 + SCHEMA_ID_BYTES + len);
        value.put_u8(NO_TTL);
        put_schema_id(self.value_schema, &mut value);
        value
    }

    /// The bytes after the flag and the schema id of `value`, which [`Self::start_value`] started.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` for another first byte or schema id.
    pub(crate) fn read_value(self, value: &[u8]) -> Result<&[u8], KrishivError> {
        let Some((&NO_TTL, rest)) = value.split_first() else {
            return Err(
                KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(
                    InternalError {
                        message: "a state value does not start as one without a TTL".to_owned(),
                    }
                    .into(),
                ),
            );
        };
        Ok(take_schema_id(rest, &[self.value_schema])?.1)
    }

    /// The half-open key range of the state's windowed keys in `group` with times up to `expired_us`.
    /// Keys without a time (`i64::MAX`) never expire.
    pub(crate) fn expired(self, group: KeyGroup, expired_us: i64) -> (Bytes, Bytes) {
        let end = expired_us.saturating_add(1);
        (
            window_bound(group, self.slot, i64::MIN),
            window_bound(group, self.slot, end),
        )
    }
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

#[cfg(any(test, feature = "test-store"))]
impl RestoreFrom {
    /// The restore of a checkpoint at the newest epoch of `snapshots`; `None` without snapshots.
    #[must_use]
    pub fn for_tests(snapshots: &[StateSnapshot]) -> Option<Self> {
        let epoch = snapshots.iter().map(|s| s.epoch).max()?;
        let snapshots = snapshots.to_vec();
        Some(Self { epoch, snapshots })
    }
}

/// Opens the one state instance of a task of `operator`, which holds every state of `layout` for the
/// task's key groups: empty without a checkpoint or without snapshots in it, else from the operator's snapshots in it
/// that hold some of those groups (several after a rescale). The backend checks that together they cover the groups.
///
/// # Errors
/// `INTERNAL_ERROR` when `restore` has snapshots but none of this operator for these key groups; the errors of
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
    let groups = ctx.key_groups.clone();
    let all = restore.map_or(&[][..], |r| r.snapshots.as_slice());
    let from: Vec<StateSnapshot> = (all.iter())
        .filter(|snapshot| {
            snapshot.namespace == namespace
                && snapshot.groups.start < groups.end
                && snapshot.groups.end > groups.start
        })
        .cloned()
        .collect();
    if from.is_empty() && !all.is_empty() {
        return Err(InternalError {
            message: format!(
                "no snapshot of the state of operator {} covers key groups {}..{}",
                operator.0, groups.start, groups.end
            ),
        }
        .into());
    }
    let slots = layout.slots();
    let from = restore.map(|r| Restore {
        epoch: r.epoch,
        snapshots: &from,
        // A `RestoreFrom` has no proof of a clean end; only a query's start does (`recovery/state.rs`).
        in_place: false,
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

/// The layout of a new operator with the states `names`, from slot 6 on.
#[cfg(test)]
pub(crate) fn test_layout<S: AsRef<str>>(names: &[S]) -> OperatorLayout {
    let names = names.iter().map(AsRef::as_ref);
    OperatorLayout::assign(names, &BTreeMap::new(), &mut 6).expect("free slots")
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
    fn a_value_reads_back_only_with_its_flag_and_schema_id() {
        let place = StatePlace {
            slot: StateSlot(2),
            value_schema: ValueSchemaId(1),
        };
        let mut value = place.start_value(3);
        value.put_slice(b"abc");
        assert_eq!(&value[..], b"\0\0\x01abc");
        assert_eq!(place.read_value(&value).unwrap(), b"abc");
        for damaged in [&b""[..], b"\0\0", b"\x01\0\x01abc", b"\0\0\x02abc"] {
            assert!(place.read_value(damaged).is_err(), "{damaged:?}");
        }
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
