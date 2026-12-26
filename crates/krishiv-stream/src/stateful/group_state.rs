// SPDX-License-Identifier: Apache-2.0
//! The one state per key of `applyInPandasWithState` (Spark's `GroupState`) and its timeout.

use bytes::Bytes;
use krishiv_exec::Result;

use super::layout::{GroupStateValue, NO_TIMEOUT, TimeIndex, internal};
use super::server::KeyedStateServer;
use super::{GroupStateTimeout, ProcessorKind, StateKey};

/// What a function did to the state of its group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupStateChange {
    /// It neither updated nor removed it.
    Unchanged,
    /// It updated it.
    Set(Bytes),
    /// It removed it.
    Removed,
}

impl KeyedStateServer {
    fn check_group_state(&self) -> Result<StateKey> {
        if matches!(self.kind, ProcessorKind::GroupState(_)) {
            self.key()
        } else {
            Err(internal(
                "the group state of a processor that has state variables",
            ))
        }
    }

    /// The state of the current key's group.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` without a current key or for `transformWithState`; a state error.
    pub async fn group_state(&mut self) -> Result<Option<Bytes>> {
        let key = self.check_group_state()?;
        Ok(self.read_group(&key).await?.and_then(|stored| stored.value))
    }

    async fn read_group(&mut self, key: &StateKey) -> Result<Option<GroupStateValue>> {
        let stored = self.store.get(&self.layout.group_state(key)?).await?;
        stored.as_ref().map(GroupStateValue::decode).transpose()
    }

    /// Stores what a call did to the current key's group: every call reports it once. `timeout_ms` is the time
    /// after which the group times out. As in Spark, a call that changes neither writes nothing: an earlier
    /// timeout stays, and when it is due it calls the group again in every epoch. A changed state without a
    /// timeout ends the earlier one.
    ///
    /// # Errors
    /// As [`group_state`](Self::group_state); `INTERNAL_ERROR` for a timeout without a timeout mode or a
    /// negative one; a memory error.
    pub async fn set_group_state(
        &mut self,
        change: GroupStateChange,
        timeout_ms: Option<i64>,
    ) -> Result<()> {
        let key = self.check_group_state()?;
        if timeout_ms.is_some() && self.time_index().is_none() {
            return Err(internal("a group timeout without a timeout mode"));
        }
        if timeout_ms.is_some_and(|ms| ms < 0) {
            return Err(internal("a group timeout before 1970"));
        }
        if change == GroupStateChange::Unchanged && timeout_ms.is_none() {
            return Ok(());
        }
        let old = self.read_group(&key).await?;
        let value = match change {
            GroupStateChange::Unchanged => old.as_ref().and_then(|old| old.value.clone()),
            GroupStateChange::Set(value) => Some(value),
            GroupStateChange::Removed => None,
        };
        let new = GroupStateValue {
            value,
            timeout_ms: timeout_ms.unwrap_or(NO_TIMEOUT),
        };
        self.write_group(&key, old.as_ref(), &new)
    }

    fn write_group(
        &mut self,
        key: &StateKey,
        old: Option<&GroupStateValue>,
        new: &GroupStateValue,
    ) -> Result<()> {
        if old == Some(new) {
            return Ok(());
        }
        let old_timeout = old.map_or(NO_TIMEOUT, |old| old.timeout_ms);
        if old_timeout != new.timeout_ms {
            let entry = |layout: super::layout::Layout, ms| {
                layout.time_entry(TimeIndex::Timeouts, key.group, ms, &key.user)
            };
            if old_timeout != NO_TIMEOUT {
                self.store.delete(entry(self.layout, old_timeout)?)?;
            }
            if new.timeout_ms != NO_TIMEOUT {
                let row = key.row.clone();
                let by_time = entry(self.layout, new.timeout_ms)?;
                self.store.put(by_time.clone(), row)?;
                self.due.added(key.group, new.timeout_ms, by_time);
            }
        }
        let at = self.layout.group_state(key)?;
        if new.value.is_none() && new.timeout_ms == NO_TIMEOUT {
            if old.is_some() {
                self.store.delete(at)?;
            }
            return Ok(());
        }
        self.store.put(at, new.encode())
    }

    /// Whether groups time out.
    #[must_use]
    pub fn has_group_timeout(&self) -> bool {
        matches!(
            self.kind,
            ProcessorKind::GroupState(
                GroupStateTimeout::ProcessingTime | GroupStateTimeout::EventTime
            )
        )
    }
}
