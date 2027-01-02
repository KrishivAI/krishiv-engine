// SPDX-License-Identifier: Apache-2.0
//! [`KeyedStateServer`]: what a user function sees of its state, whatever process it runs in.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;

use arrow_schema::SchemaRef;
use bytes::Bytes;
use krishiv_common::error::{
    IllegalStateStoreValueEmptyListValue,
    StatefulProcessorCannotPerformOperationWithInvalidHandleState,
    StatefulProcessorDuplicateStateVariableDefined,
};
use krishiv_exec::Result;
use krishiv_state::KeyGroup;

use super::definitions::{Modes, check_restart};
use super::expiry::{Expiries, is_live};
use super::layout::{
    Layout, TAG_LIST, TAG_LIST_LEN, TAG_MAP, TAG_VALUE, decode_u64, decode_value, internal,
    prefix_end, timer_ms,
};
use super::overlay::{PAGE_ROWS, Store};
use super::timers::Due;
use super::{ProcessorKind, StateKey, TimeMode};

/// What a state variable holds per key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VariableKind {
    /// One value (Spark's `ValueState`).
    Value,
    /// A list of values (`ListState`).
    List,
    /// Values by a user key (`MapState`).
    Map,
}

/// A state variable of a stateful processor, as its `init` defines it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableDefinition {
    /// The name.
    pub name: String,
    /// What it holds.
    pub kind: VariableKind,
    /// The schema of the user key of a [`VariableKind::Map`].
    pub key_schema: Option<SchemaRef>,
    /// The schema of a value.
    pub value_schema: SchemaRef,
    /// How long after the batch timestamp of its write a value lives, in milliseconds and more than 0; `None` for
    /// ever. In event time the watermark takes the place of the batch timestamp. Each value of a list and each entry
    /// of a map has its own expiry time.
    pub ttl_ms: Option<i64>,
}

/// A state variable, as [`KeyedStateServer::define`] numbers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VariableId(pub(super) usize);

/// An open iterator over the state of the current key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct IteratorId(u64);

/// One page of an iterator. A page may be empty and not the last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatePage {
    /// The values of a list, in order.
    Values(Vec<Bytes>),
    /// The entries of a map, in the order of the bytes of their keys.
    Entries(Vec<(Bytes, Bytes)>),
    /// The expiry times of timers in milliseconds, ascending.
    Timers(Vec<i64>),
}

/// Where a processor's handle is in its life (Spark's `StatefulProcessorHandleState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleState {
    /// `init` runs: variables are defined.
    Created,
    /// Input rows are processed.
    Initialized,
    /// All input rows are processed; expired timers are.
    DataProcessed,
    /// The expired timers are processed.
    TimerProcessed,
}

impl HandleState {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Created => "CREATED",
            Self::Initialized => "INITIALIZED",
            Self::DataProcessed => "DATA_PROCESSED",
            Self::TimerProcessed => "TIMER_PROCESSED",
        }
    }
}

/// What an iterator still has to read. One read to its end is not kept.
#[derive(Debug)]
struct Scan {
    from: Bytes,
    to: Bytes,
    over: Over,
}

#[derive(Debug, Clone, Copy)]
enum Over {
    List,
    /// The length of the prefix in front of the map key.
    Map(usize),
    Timers,
}

/// The state of one task, as the function of the current call sees it.
///
/// A call carries its keys; [`set_key`](Self::set_key) chooses one by its index, and all operations but those
/// that define and delete variables work on that key. Values are opaque bytes here: their encoding is the
/// caller's.
pub struct KeyedStateServer {
    pub(super) store: Store,
    pub(super) layout: Layout,
    pub(super) kind: ProcessorKind,
    pub(super) handle_state: HandleState,
    pub(super) due: Due,
    pub(super) expiries: Expiries,
    /// The key groups of the task.
    pub(super) groups: Range<u32>,
    /// The number of the epoch.
    pub(super) epoch: u64,
    /// The batch timestamp of the epoch.
    pub(super) batch_ms: i64,
    /// The watermark that expires timers.
    pub(super) watermark_ms: i64,
    /// Whether variables can have a time to live in event time.
    pub(super) event_time_ttl: bool,
    /// The definitions the state was written with that `init` did not repeat.
    pub(super) restored: Vec<VariableDefinition>,
    /// The modes the state was written with.
    pub(super) restored_modes: Option<Modes>,
    /// The variables by id; `None` once deleted.
    variables: Vec<Option<VariableDefinition>>,
    keys: Vec<StateKey>,
    current: Option<usize>,
    iterators: BTreeMap<IteratorId, Scan>,
    next_iterator: u64,
    /// The first iterator id of the current key: an older one is of an earlier key or call.
    first_iterator: u64,
}

impl fmt::Debug for KeyedStateServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedStateServer")
            .field("kind", &self.kind)
            .field("groups", &self.groups)
            .field("batch_ms", &self.batch_ms)
            .field("watermark_ms", &self.watermark_ms)
            .field("variables", &self.variables)
            .field("keys", &self.keys.len())
            .finish_non_exhaustive()
    }
}

impl KeyedStateServer {
    pub(super) fn new(
        store: Store,
        layout: Layout,
        kind: ProcessorKind,
        groups: Range<u32>,
    ) -> Self {
        Self {
            store,
            layout,
            kind,
            handle_state: HandleState::Created,
            due: Due::default(),
            expiries: Expiries::default(),
            groups,
            epoch: 0,
            batch_ms: 0,
            watermark_ms: 0,
            event_time_ttl: false,
            restored: Vec::new(),
            restored_modes: None,
            variables: Vec::new(),
            keys: Vec::new(),
            current: None,
            iterators: BTreeMap::new(),
            next_iterator: 0,
            first_iterator: 0,
        }
    }

    /// Starts (or with no keys ends) a call.
    pub(super) fn set_keys(&mut self, keys: Vec<StateKey>) {
        self.keys = keys;
        self.clear_key();
    }

    /// The time mode of `transformWithState`; `None` for the other API.
    #[must_use]
    pub fn time_mode(&self) -> Option<TimeMode> {
        match self.kind {
            ProcessorKind::TransformWithState(mode) => Some(mode),
            ProcessorKind::GroupState(_) => None,
        }
    }

    /// Whether a state variable can have a time to live: in processing time, and in event time when the query allows
    /// it.
    #[must_use]
    pub fn accepts_ttl(&self) -> bool {
        match self.kind {
            ProcessorKind::TransformWithState(TimeMode::ProcessingTime) => true,
            ProcessorKind::TransformWithState(TimeMode::EventTime) => self.event_time_ttl,
            _ => false,
        }
    }

    /// The state of the processor's handle.
    #[must_use]
    pub fn handle_state(&self) -> HandleState {
        self.handle_state
    }

    /// The number of the epoch that the calls belong to. The user's code is loaded again for each epoch, as Spark
    /// starts a Python runner for each micro-batch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The batch timestamp of the epoch in milliseconds: the processing time of all its calls.
    #[must_use]
    pub fn batch_timestamp_ms(&self) -> i64 {
        self.batch_ms
    }

    /// The event-time watermark of the epoch in milliseconds; 0 before the first one, as in Spark.
    #[must_use]
    pub fn watermark_ms(&self) -> i64 {
        self.watermark_ms
    }

    /// Makes the key at `index` of the call's keys the current one and closes the iterators of the one before.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the call has no such key.
    pub fn set_key(&mut self, index: usize) -> Result<()> {
        self.clear_key();
        if index >= self.keys.len() {
            return Err(internal(format!(
                "a stateful processor asked for key {index} of a call with {} keys",
                self.keys.len()
            )));
        }
        self.current = Some(index);
        Ok(())
    }

    /// Leaves the current key and closes its iterators.
    pub fn clear_key(&mut self) {
        self.current = None;
        self.iterators.clear();
        self.first_iterator = self.next_iterator;
    }

    /// The current key. Without one the error is Spark's `implicitKeyNotFound`: user code causes it by reading state in
    /// `init` or `close`.
    pub(super) fn key(&self) -> Result<StateKey> {
        self.current
            .and_then(|index| self.keys.get(index))
            .cloned()
            .ok_or_else(|| {
                internal("a state operation has no current key").reproducing_spark_internal()
            })
    }

    /// Defines a state variable. Only `init` may.
    ///
    /// # Errors
    /// `STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE` outside `init`,
    /// `STATEFUL_PROCESSOR_DUPLICATE_STATE_VARIABLE_DEFINED` for a name defined before, and
    /// the `STATE_STORE_*` error of [`check_restart`] when the restored state holds something else.
    pub fn define(&mut self, definition: VariableDefinition) -> Result<VariableId> {
        let operation = match definition.kind {
            VariableKind::Value => "get_value_state",
            VariableKind::List => "get_list_state",
            VariableKind::Map => "get_map_state",
        };
        self.check_created(operation)?;
        if definition.ttl_ms.is_some_and(|ms| ms <= 0) {
            return Err(internal(
                "the time to live of a state variable is not positive",
            ));
        }
        if definition.key_schema.is_some() != (definition.kind == VariableKind::Map) {
            return Err(internal(
                "a map state has a key schema, and only a map state has",
            ));
        }
        let defined = self.variables.iter().flatten();
        if defined
            .into_iter()
            .any(|variable| variable.name == definition.name)
        {
            return Err(StatefulProcessorDuplicateStateVariableDefined {
                state_var_name: definition.name,
            }
            .into());
        }
        if let Some(at) = self
            .restored
            .iter()
            .position(|stored| stored.name == definition.name)
        {
            check_restart(&self.restored[at], &definition)?;
            // The stored definition stays the one later starts are checked against. New values get the new TTL.
            let ttl_ms = definition.ttl_ms;
            self.variables.push(Some(VariableDefinition {
                ttl_ms,
                ..self.restored.remove(at)
            }));
        } else {
            self.store_definition(&definition.name, Some(&definition))?;
            self.variables.push(Some(definition));
        }
        Ok(VariableId(self.variables.len() - 1))
    }

    /// Deletes a variable and its state of all keys, when there is one. Only `init` may.
    ///
    /// # Errors
    /// `STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE` outside `init`; a state error.
    pub async fn delete_if_exists(&mut self, name: &str) -> Result<()> {
        self.check_created("delete_if_exists")?;
        let mut expires = false;
        self.restored.retain(|stored| {
            let found = stored.name == name;
            expires |= found && stored.ttl_ms.is_some();
            !found
        });
        for variable in &mut self.variables {
            if let Some(own) = variable.as_ref().filter(|own| own.name == name) {
                expires |= own.ttl_ms.is_some();
                *variable = None;
            }
        }
        self.store_definition(name, None)?;
        for group in self.groups.clone() {
            let group = KeyGroup::new(group).ok_or_else(|| internal("no such key group"))?;
            for tag in [TAG_VALUE, TAG_LIST, TAG_LIST_LEN, TAG_MAP] {
                let prefix = self.layout.variable_prefix(tag, name, group)?;
                self.delete_prefix(prefix).await?;
            }
            if expires {
                self.forget_expiries(name, group).await?;
            }
        }
        Ok(())
    }

    /// All variables the state holds: those of `init` and the restored ones it did not name.
    pub(super) fn definitions(&self) -> Vec<VariableDefinition> {
        let defined = self.variables.iter().flatten();
        defined.chain(&self.restored).cloned().collect()
    }

    fn check_created(&self, operation: &str) -> Result<()> {
        if self.handle_state == HandleState::Created {
            Ok(())
        } else {
            Err(self.invalid_handle_state(operation))
        }
    }

    pub(super) fn invalid_handle_state(
        &self,
        operation: &str,
    ) -> krishiv_common::error::KrishivError {
        StatefulProcessorCannotPerformOperationWithInvalidHandleState {
            operation_type: operation.to_owned(),
            handle_state: self.handle_state.name().to_owned(),
        }
        .into()
    }

    async fn delete_prefix(&mut self, prefix: Bytes) -> Result<()> {
        let to = prefix_end(&prefix)?;
        let mut from = Some(prefix);
        while let Some(start) = from {
            let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
            for (key, _) in page.entries {
                self.store.delete(key)?;
            }
            from = page.next;
        }
        Ok(())
    }

    /// The time to live of `variable`.
    pub(super) fn ttl_ms(&self, variable: VariableId) -> Option<i64> {
        let definition = self.variables.get(variable.0)?;
        definition.as_ref()?.ttl_ms
    }

    /// The state key of `variable`, which must be of `kind`, for the current key.
    fn entry(
        &self,
        variable: VariableId,
        kind: VariableKind,
        tag: u8,
        suffix: &[u8],
    ) -> Result<Bytes> {
        let definition = self
            .variables
            .get(variable.0)
            .and_then(Option::as_ref)
            .ok_or_else(|| internal("a state operation names an unknown state variable"))?;
        if definition.kind != kind {
            return Err(internal(format!(
                "the state variable {} is not a {kind:?} state",
                definition.name
            )));
        }
        self.layout
            .variable(tag, &definition.name, &self.key()?, suffix)
    }

    /// The value of a value state.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` without a current key or for a variable of another kind; a state error. So for all
    /// operations on variables below.
    pub async fn value(&mut self, variable: VariableId) -> Result<Option<Bytes>> {
        let key = self.entry(variable, VariableKind::Value, TAG_VALUE, &[])?;
        self.read_value(&key).await
    }

    async fn read_value(&mut self, key: &Bytes) -> Result<Option<Bytes>> {
        let Some(stored) = self.store.get(key).await? else {
            return Ok(None);
        };
        let (value, expiry) = decode_value(&stored)?;
        Ok(is_live(expiry, self.ttl_now_ms()).then_some(value))
    }

    /// Sets a value state.
    ///
    /// # Errors
    /// As [`value`](Self::value); a memory error.
    pub async fn set_value(&mut self, variable: VariableId, value: &[u8]) -> Result<()> {
        let key = self.entry(variable, VariableKind::Value, TAG_VALUE, &[])?;
        self.put_entry(variable, key, value).await
    }

    /// Removes a value state.
    ///
    /// # Errors
    /// As [`set_value`](Self::set_value).
    pub async fn clear_value(&mut self, variable: VariableId) -> Result<()> {
        let key = self.entry(variable, VariableKind::Value, TAG_VALUE, &[])?;
        self.delete_entry(variable, key).await
    }

    /// The number of values of a list state, with those that expired and are not removed yet.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub async fn list_len(&mut self, variable: VariableId) -> Result<u64> {
        let key = self.entry(variable, VariableKind::List, TAG_LIST_LEN, &[])?;
        match self.store.get(&key).await? {
            Some(stored) => decode_u64(&stored),
            None => Ok(0),
        }
    }

    /// Whether a list state has a value.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub async fn list_exists(&mut self, variable: VariableId) -> Result<bool> {
        if self.ttl_ms(variable).is_none() {
            return Ok(self.list_len(variable).await? > 0);
        }
        let prefix = self.entry(variable, VariableKind::List, TAG_LIST, &[])?;
        self.any_live(variable, prefix).await
    }

    /// Adds values at the end of a list state.
    ///
    /// # Errors
    /// `ILLEGAL_STATE_STORE_VALUE.EMPTY_LIST_VALUE` for no values, and as [`set_value`](Self::set_value).
    pub async fn list_append(&mut self, variable: VariableId, values: &[Bytes]) -> Result<()> {
        let mut len = self.list_len(variable).await?;
        self.check_not_empty(variable, values)?;
        for value in values {
            let key = self.entry(variable, VariableKind::List, TAG_LIST, &len.to_be_bytes())?;
            self.put_entry(variable, key, value).await?;
            len = len
                .checked_add(1)
                .ok_or_else(|| internal("a list state holds too many values"))?;
        }
        let key = self.entry(variable, VariableKind::List, TAG_LIST_LEN, &[])?;
        self.store
            .put(key, Bytes::copy_from_slice(&len.to_be_bytes()))
    }

    /// Replaces the values of a list state.
    ///
    /// # Errors
    /// As [`list_append`](Self::list_append); the list is then unchanged.
    pub async fn list_put(&mut self, variable: VariableId, values: &[Bytes]) -> Result<()> {
        self.check_not_empty(variable, values)?;
        self.list_clear(variable).await?;
        self.list_append(variable, values).await
    }

    /// Refuses a list without values, as Spark's `StateStoreErrors.emptyListValueWritten`: a list is emptied with
    /// [`list_clear`](Self::list_clear).
    fn check_not_empty(&self, variable: VariableId, values: &[Bytes]) -> Result<()> {
        if !values.is_empty() {
            return Ok(());
        }
        // The key of the length also checks the variable, its kind and the current key.
        self.entry(variable, VariableKind::List, TAG_LIST_LEN, &[])?;
        let name = self
            .variables
            .get(variable.0)
            .and_then(Option::as_ref)
            .map(|definition| definition.name.clone())
            .unwrap_or_default();
        Err(IllegalStateStoreValueEmptyListValue { state_name: name }.into())
    }

    /// Removes a list state.
    ///
    /// # Errors
    /// As [`set_value`](Self::set_value).
    pub async fn list_clear(&mut self, variable: VariableId) -> Result<()> {
        if self.ttl_ms(variable).is_some() {
            // Expired values may be gone, so the list may have gaps.
            let prefix = self.entry(variable, VariableKind::List, TAG_LIST, &[])?;
            self.delete_entries(prefix).await?;
        } else {
            for index in 0..self.list_len(variable).await? {
                let suffix = index.to_be_bytes();
                let key = self.entry(variable, VariableKind::List, TAG_LIST, &suffix)?;
                self.store.delete(key)?;
            }
        }
        let key = self.entry(variable, VariableKind::List, TAG_LIST_LEN, &[])?;
        self.store.delete(key)
    }

    /// Opens an iterator over the values of a list state.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub fn list_iterator(&mut self, variable: VariableId) -> Result<IteratorId> {
        let prefix = self.entry(variable, VariableKind::List, TAG_LIST, &[])?;
        self.open_iterator(prefix, Over::List)
    }

    /// The value of a map state at `map_key`.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub async fn map_get(&mut self, variable: VariableId, map_key: &[u8]) -> Result<Option<Bytes>> {
        let key = self.entry(variable, VariableKind::Map, TAG_MAP, map_key)?;
        self.read_value(&key).await
    }

    /// Sets the value of a map state at `map_key`.
    ///
    /// # Errors
    /// As [`set_value`](Self::set_value).
    pub async fn map_put(
        &mut self,
        variable: VariableId,
        map_key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let key = self.entry(variable, VariableKind::Map, TAG_MAP, map_key)?;
        self.put_entry(variable, key, value).await
    }

    /// Removes the value of a map state at `map_key`.
    ///
    /// With a time to live its expiry stays noted, as in Spark's `MapStateImplWithTTL.removeKey`: a value written for
    /// the same key later is removed at the expiry time of the removed one, when that comes first.
    ///
    /// # Errors
    /// As [`set_value`](Self::set_value).
    pub fn map_remove(&mut self, variable: VariableId, map_key: &[u8]) -> Result<()> {
        let key = self.entry(variable, VariableKind::Map, TAG_MAP, map_key)?;
        self.store.delete(key)
    }

    /// Whether a map state has an entry.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub async fn map_exists(&mut self, variable: VariableId) -> Result<bool> {
        let prefix = self.entry(variable, VariableKind::Map, TAG_MAP, &[])?;
        self.any_live(variable, prefix).await
    }

    /// The first entry of `[from, to)`.
    pub(super) async fn first(&mut self, from: Bytes, to: &Bytes) -> Result<Option<Bytes>> {
        let mut from = Some(from);
        while let Some(start) = from {
            let page = self.store.scan(&start, to, 1).await?;
            if let Some((key, _)) = page.entries.into_iter().next() {
                return Ok(Some(key));
            }
            from = page.next;
        }
        Ok(None)
    }

    /// Removes a map state.
    ///
    /// # Errors
    /// As [`set_value`](Self::set_value).
    pub async fn map_clear(&mut self, variable: VariableId) -> Result<()> {
        let prefix = self.entry(variable, VariableKind::Map, TAG_MAP, &[])?;
        if self.ttl_ms(variable).is_some() {
            self.delete_entries(prefix).await
        } else {
            self.delete_prefix(prefix).await
        }
    }

    /// Opens an iterator over the entries of a map state.
    ///
    /// # Errors
    /// As [`value`](Self::value).
    pub fn map_iterator(&mut self, variable: VariableId) -> Result<IteratorId> {
        let prefix = self.entry(variable, VariableKind::Map, TAG_MAP, &[])?;
        let len = prefix.len();
        self.open_iterator(prefix, Over::Map(len))
    }

    /// Opens an iterator over the timers of the current key.
    ///
    /// # Errors
    /// As [`register_timer`](Self::register_timer).
    pub fn timer_iterator(&mut self) -> Result<IteratorId> {
        let domain = self.check_timers("list_timers")?;
        let prefix = self.layout.timers_of_key(&self.key()?, domain)?;
        self.open_iterator(prefix, Over::Timers)
    }

    fn open_iterator(&mut self, prefix: Bytes, over: Over) -> Result<IteratorId> {
        let id = IteratorId(self.next_iterator);
        self.next_iterator += 1;
        let scan = Scan {
            to: prefix_end(&prefix)?,
            from: prefix,
            over,
        };
        self.iterators.insert(id, scan);
        Ok(id)
    }

    /// The next page of an iterator, or `None` at its end. An iterator sees writes made after it was opened to
    /// entries it did not reach yet. Expired values are left out.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an iterator of an earlier key or call; a state error.
    pub async fn next_page(&mut self, iterator: IteratorId) -> Result<Option<StatePage>> {
        let Some(scan) = self.iterators.get(&iterator) else {
            // An iterator of this key that is no longer kept was read to its end.
            if (self.first_iterator..self.next_iterator).contains(&iterator.0) {
                return Ok(None);
            }
            return Err(internal(
                "a state iterator is used after its key or call ended",
            ));
        };
        let (from, to, over) = (scan.from.clone(), scan.to.clone(), scan.over);
        let page = self.store.scan(&from, &to, PAGE_ROWS).await?;
        match (page.next, self.iterators.get_mut(&iterator)) {
            (Some(next), Some(scan)) => scan.from = next,
            _ => {
                self.iterators.remove(&iterator);
            }
        }
        let entries = page.entries.into_iter();
        let now_ms = self.ttl_now_ms();
        let live = |stored: &Bytes| -> Result<Option<Bytes>> {
            let (value, expiry) = decode_value(stored)?;
            Ok(is_live(expiry, now_ms).then_some(value))
        };
        let page = match over {
            Over::List => StatePage::Values(
                entries
                    .filter_map(|(_, value)| live(&value).transpose())
                    .collect::<Result<_>>()?,
            ),
            Over::Map(prefix) => StatePage::Entries(
                entries
                    .filter_map(|(key, value)| {
                        let value = live(&value).transpose()?;
                        Some(value.map(|value| (key.slice(prefix..), value)))
                    })
                    .collect::<Result<_>>()?,
            ),
            Over::Timers => StatePage::Timers(
                entries
                    .map(|(key, _)| timer_ms(&key))
                    .collect::<Result<_>>()?,
            ),
        };
        Ok(Some(page))
    }
}
