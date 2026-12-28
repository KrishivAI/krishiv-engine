// SPDX-License-Identifier: Apache-2.0
//! Timers, and the search for what is due: expired timers and timed-out groups.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use bytes::Bytes;
use krishiv_common::error::StatefulProcessorCannotPerformOperationWithInvalidTimeMode;
use krishiv_exec::Result;
use krishiv_state::KeyGroup;

use super::layout::{TimeIndex, internal, prefix_end};
use super::overlay::PAGE_ROWS;
use super::server::{HandleState, KeyedStateServer};
use super::{ExpiredKey, GroupStateTimeout, ProcessorKind, StateKey, TimeMode};

/// The time domains in the state keys of timers.
const PROCESSING_TIME: u8 = 1;
const EVENT_TIME: u8 = 2;

/// What the task knows about the times in its state.
#[derive(Debug, Default)]
pub(super) struct Due {
    /// Per key group a time at or before the earliest one of the index.
    earliest: BTreeMap<u16, i64>,
    /// While timers are fired: the end (exclusive, `None` for no end) of what is due.
    firing: Option<Option<i64>>,
    /// Timers and timeouts a handler set while they are fired and that are due already. They fire in the next
    /// epoch: a handler that always sets one in the past would never end otherwise.
    fresh: BTreeSet<Bytes>,
}

impl Due {
    fn lower(&mut self, group: KeyGroup, ms: i64) {
        let earliest = self.earliest.entry(group.get()).or_insert(ms);
        *earliest = ms.min(*earliest);
    }

    /// Notes the new entry `by_time` of the time index.
    pub(super) fn added(&mut self, group: KeyGroup, ms: i64, by_time: Bytes) {
        self.lower(group, ms);
        if let Some(end) = self.firing
            && end.is_none_or(|end| ms < end)
        {
            self.fresh.insert(by_time);
        }
    }
}

/// The search for the due entries of one epoch, a key group after the other.
#[derive(Debug)]
pub(super) struct Firing {
    index: TimeIndex,
    end: Option<i64>,
    groups: VecDeque<u16>,
    /// The group being served and where its next page starts.
    serving: Option<(KeyGroup, Option<Bytes>)>,
}

impl KeyedStateServer {
    /// The time index of the processor, when it has one.
    pub(super) fn time_index(&self) -> Option<TimeIndex> {
        match self.kind {
            ProcessorKind::TransformWithState(TimeMode::ProcessingTime) => {
                Some(TimeIndex::Timers(PROCESSING_TIME))
            }
            ProcessorKind::TransformWithState(TimeMode::EventTime) => {
                Some(TimeIndex::Timers(EVENT_TIME))
            }
            ProcessorKind::GroupState(
                GroupStateTimeout::ProcessingTime | GroupStateTimeout::EventTime,
            ) => Some(TimeIndex::Timeouts),
            ProcessorKind::TransformWithState(TimeMode::None)
            | ProcessorKind::GroupState(GroupStateTimeout::None) => None,
        }
    }

    /// The end (exclusive) of the times that are due: timers expire at the time itself, groups time out after
    /// it, as in Spark.
    fn due_end(&self) -> Option<i64> {
        match self.kind {
            ProcessorKind::TransformWithState(TimeMode::EventTime) => {
                self.watermark_ms.checked_add(1)
            }
            ProcessorKind::TransformWithState(_) => self.batch_ms.checked_add(1),
            ProcessorKind::GroupState(GroupStateTimeout::EventTime) => Some(self.watermark_ms),
            ProcessorKind::GroupState(_) => Some(self.batch_ms),
        }
    }

    /// Refuses a timer operation the processor may not do now; the time domain otherwise.
    pub(super) fn check_timers(&self, operation: &str) -> Result<u8> {
        let Some(TimeIndex::Timers(domain)) = self.time_index() else {
            return Err(StatefulProcessorCannotPerformOperationWithInvalidTimeMode {
                operation_type: operation.to_owned(),
                time_mode: "None".to_owned(),
            }
            .into());
        };
        match self.handle_state {
            HandleState::Initialized | HandleState::DataProcessed => Ok(domain),
            HandleState::Created | HandleState::TimerProcessed => {
                Err(self.invalid_handle_state(operation))
            }
        }
    }

    /// Registers a timer of the current key that expires at `expiry_ms`. One that exists already stays.
    ///
    /// # Errors
    /// `STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_TIME_MODE` without a time mode,
    /// `..._INVALID_HANDLE_STATE` in `init` or after the timers; `INTERNAL_ERROR` without a current key; a state
    /// or memory error.
    pub async fn register_timer(&mut self, expiry_ms: i64) -> Result<()> {
        let domain = self.check_timers("register_timer")?;
        let key = self.key()?;
        let by_key = self.layout.timer_by_key(&key, domain, expiry_ms)?;
        if self.store.get(&by_key).await?.is_some() {
            return Ok(());
        }
        let index = TimeIndex::Timers(domain);
        let by_time = self
            .layout
            .time_entry(index, key.group, expiry_ms, &key.user)?;
        self.store.put(by_key, Bytes::from_static(&[0]))?;
        self.store.put(by_time.clone(), key.row)?;
        self.due.added(key.group, expiry_ms, by_time);
        Ok(())
    }

    /// Deletes a timer of the current key. One that does not exist is no error, as in Spark. A handler of the
    /// same page of expired timers still sees it.
    ///
    /// # Errors
    /// As [`register_timer`](Self::register_timer).
    pub fn delete_timer(&mut self, expiry_ms: i64) -> Result<()> {
        let domain = self.check_timers("delete_timer")?;
        let key = self.key()?;
        self.remove_timer(domain, &key, expiry_ms)
    }

    fn remove_timer(&mut self, domain: u8, key: &StateKey, ms: i64) -> Result<()> {
        let by_key = self.layout.timer_by_key(key, domain, ms)?;
        let index = TimeIndex::Timers(domain);
        let by_time = self.layout.time_entry(index, key.group, ms, &key.user)?;
        self.due.fresh.remove(&by_time);
        self.store.delete(by_key)?;
        self.store.delete(by_time)
    }

    /// Deletes the timers a finished call handled, also one its handler registered again for the same time, as
    /// Spark does.
    pub(super) fn remove_fired(&mut self, fired: &[ExpiredKey]) -> Result<()> {
        if let Some(TimeIndex::Timers(domain)) = self.time_index() {
            for timer in fired {
                self.remove_timer(domain, &timer.key, timer.expiry_ms)?;
            }
        }
        Ok(())
    }

    /// Finds the earliest time of every key group of a restored task.
    pub(super) async fn load_due(&mut self) -> Result<()> {
        if let Some(index) = self.time_index() {
            for group in self.groups.clone() {
                let group = KeyGroup::new(group).ok_or_else(|| internal("no such key group"))?;
                self.reload_group(index, group).await?;
            }
        }
        Ok(())
    }

    async fn reload_group(&mut self, index: TimeIndex, group: KeyGroup) -> Result<()> {
        let prefix = self.layout.time_prefix(index, group)?;
        let to = prefix_end(&prefix)?;
        match self.first(prefix, &to).await? {
            Some(key) => {
                let (ms, _) = index.split(&key)?;
                self.due.earliest.insert(group.get(), ms);
            }
            None => {
                self.due.earliest.remove(&group.get());
            }
        }
        Ok(())
    }

    /// The next time something may be due, in milliseconds. It may be too early (after a timer was deleted),
    /// never too late.
    pub(super) fn next_due_ms(&self) -> Option<i64> {
        self.due.earliest.values().min().copied()
    }

    /// Starts the search for what is due in this epoch.
    pub(super) fn start_firing(&mut self) -> Option<Firing> {
        let index = self.time_index()?;
        let end = self.due_end();
        let due = self.due.earliest.iter();
        let groups = due
            .filter(|(_, ms)| end.is_none_or(|end| **ms < end))
            .map(|(group, _)| *group)
            .collect();
        self.due.firing = Some(end);
        Some(Firing {
            index,
            end,
            groups,
            serving: None,
        })
    }

    pub(super) fn end_firing(&mut self) {
        self.due.firing = None;
        self.due.fresh.clear();
    }

    /// The next due entries, all of one key group and in time order; none at the end. The search
    /// goes forward only, so an entry that stays (the timeout of a group whose call changed nothing) is
    /// returned once in an epoch and again in the next.
    pub(super) async fn next_due(&mut self, firing: &mut Firing) -> Result<Vec<ExpiredKey>> {
        loop {
            let (group, from) = match firing.serving.take() {
                Some((group, Some(from))) => (group, from),
                served => {
                    if let Some((group, _)) = served {
                        self.reload_group(firing.index, group).await?;
                    }
                    let Some(group) = firing.groups.pop_front() else {
                        return Ok(Vec::new());
                    };
                    let group = KeyGroup::new(u32::from(group))
                        .ok_or_else(|| internal("no such key group"))?;
                    (group, self.layout.time_prefix(firing.index, group)?)
                }
            };
            let to = match firing.end {
                Some(end) => self.layout.time_start(firing.index, group, end)?,
                None => prefix_end(&self.layout.time_prefix(firing.index, group)?)?,
            };
            let page = self.store.scan(&from, &to, PAGE_ROWS).await?;
            firing.serving = Some((group, page.next));
            let mut due = Vec::with_capacity(page.entries.len());
            for (key, row) in page.entries {
                if self.due.fresh.contains(&key) {
                    continue;
                }
                let (expiry_ms, user) = firing.index.split(&key)?;
                due.push(ExpiredKey {
                    key: StateKey { group, user, row },
                    expiry_ms,
                });
            }
            if !due.is_empty() {
                return Ok(due);
            }
        }
    }
}
