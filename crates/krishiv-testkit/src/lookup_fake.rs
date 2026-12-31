// SPDX-License-Identifier: Apache-2.0
//! A deterministic in-memory [`LookupSource`] for the lookup join's simulation tests (0.4 S18 part B, design note
//! §3 L3/L4).
//!
//! The table maps an `Int64` key `k` to zero or more `Utf8` values `v`. Every [`FakeLookupSource::set`] is a new
//! *version*; the fake keeps every key's history, so a test can ask which values a key held between two versions
//! ([`FakeLookupSource::values_between`]) and check the L4 property: a joined row's right side is a value the source
//! held at some instant between the call and its answer.
//!
//! Each call is logged ([`CallRecord`]): its keys, the version when it started and when it ended, and how it ended
//! (answered, failed or dropped). A call returns `Pending` a set number of times before it answers
//! ([`FakeLookupSource::set_delay_polls`]), waking itself each time, so a single-threaded executor interleaves calls
//! deterministically and a test can drop a call at each await point. Failures are injected with
//! [`FakeLookupSource::fail_next`].

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_connector_sdk::{BoxFuture, ConnectorError, LookupAnswer, LookupSource};

/// How a logged call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallOutcome {
    /// Still running: polled, neither answered nor dropped.
    InFlight,
    /// Returned an answer.
    Answered,
    /// Returned an injected error.
    Failed,
    /// Dropped before it finished (cancelled).
    Dropped,
}

/// One call to [`FakeLookupSource::lookup`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallRecord {
    /// The call's number, from 0 in call order.
    pub id: u64,
    /// The keys asked for, in key-batch order (`None` for a null key, which the engine must never send).
    pub keys: Vec<Option<i64>>,
    /// The table version when the call was first polled.
    pub start_version: u64,
    /// The table version when the call answered or failed; `None` while in flight or when dropped.
    pub end_version: Option<u64>,
    /// How the call ended.
    pub outcome: CallOutcome,
}

#[derive(Debug, Default)]
struct State {
    version: u64,
    /// Per key: `(version, values)` in version order; a key with no entry held no values.
    history: BTreeMap<i64, Vec<(u64, Vec<String>)>>,
    calls: Vec<CallRecord>,
    delay_polls: usize,
    fail_next: usize,
}

impl State {
    fn values_at(&self, key: i64, version: u64) -> &[String] {
        self.history
            .get(&key)
            .and_then(|h| h.iter().rev().find(|(v, _)| *v <= version))
            .map_or(&[], |(_, values)| values.as_slice())
    }
}

/// A deterministic in-memory lookup source over `(k BIGINT NOT NULL, v STRING)`; see the module docs.
#[derive(Clone, Debug)]
pub struct FakeLookupSource {
    schema: SchemaRef,
    key: Vec<String>,
    max_batch_keys: usize,
    state: Arc<Mutex<State>>,
}

impl FakeLookupSource {
    /// An empty table whose calls accept at most `max_batch_keys` keys (raised to 1 when 0).
    #[must_use]
    pub fn new(max_batch_keys: usize) -> Self {
        Self {
            schema: Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Utf8, true),
            ])),
            key: vec!["k".to_owned()],
            max_batch_keys: max_batch_keys.max(1),
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panicking test thread cannot leave the plain-data state half-written in a way later reads care about.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets `key`'s values (empty: the key misses) as a new version; returns that version.
    pub fn set(&self, key: i64, values: &[&str]) -> u64 {
        let mut s = self.state();
        s.version += 1;
        let version = s.version;
        s.history
            .entry(key)
            .or_default()
            .push((version, values.iter().map(|v| (*v).to_owned()).collect()));
        version
    }

    /// The current version (0 before the first [`set`](Self::set)).
    #[must_use]
    pub fn version(&self) -> u64 {
        self.state().version
    }

    /// Every call returns `Pending` `polls` times (waking itself) before it answers.
    pub fn set_delay_polls(&self, polls: usize) {
        self.state().delay_polls = polls;
    }

    /// The next `calls` calls fail with a `ConnectorError::io` instead of answering.
    pub fn fail_next(&self, calls: usize) {
        self.state().fail_next = calls;
    }

    /// The call log, in call order.
    #[must_use]
    pub fn calls(&self) -> Vec<CallRecord> {
        self.state().calls.clone()
    }

    /// The value lists `key` held at any version in `from..=to`, oldest first, without repeats.
    #[must_use]
    pub fn values_between(&self, key: i64, from: u64, to: u64) -> Vec<Vec<String>> {
        let s = self.state();
        let mut out: Vec<Vec<String>> = vec![s.values_at(key, from).to_vec()];
        if let Some(h) = s.history.get(&key) {
            for (_, values) in h.iter().filter(|(v, _)| *v > from && *v <= to) {
                if out.last() != Some(values) {
                    out.push(values.clone());
                }
            }
        }
        out
    }

    fn answer(&self, keys: &[Option<i64>], version: u64) -> Result<LookupAnswer, ConnectorError> {
        let s = self.state();
        let mut index = Vec::new();
        let mut k = Vec::new();
        let mut v = Vec::new();
        for (row, key) in keys.iter().enumerate() {
            let Some(key) = key else { continue };
            let row = u32::try_from(row).map_err(|_| io_error("key batch over u32::MAX rows"))?;
            for value in s.values_at(*key, version) {
                index.push(row);
                k.push(*key);
                v.push(value.clone());
            }
        }
        let rows = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(Int64Array::from(k)),
                Arc::new(StringArray::from(v)),
            ],
        )
        .map_err(|e| io_error(&e.to_string()))?;
        LookupAnswer::try_new(UInt32Array::from(index), rows, keys.len())
    }
}

fn io_error(message: &str) -> ConnectorError {
    ConnectorError::io(format!("fake lookup source: {message}"))
}

impl LookupSource for FakeLookupSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn lookup_key(&self) -> &[String] {
        &self.key
    }

    fn max_batch_keys(&self) -> usize {
        self.max_batch_keys
    }

    fn lookup<'a>(
        &'a self,
        keys: &'a RecordBatch,
    ) -> BoxFuture<'a, Result<LookupAnswer, ConnectorError>> {
        let keys: Result<Vec<Option<i64>>, &'static str> = keys
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.iter().collect())
            .ok_or("the key column is not BIGINT");
        Box::pin(Call {
            source: self,
            keys,
            id: None,
            polls_left: 0,
        })
    }
}

/// The future of one call; logs itself on first poll and marks itself dropped if it never finished.
struct Call<'a> {
    source: &'a FakeLookupSource,
    keys: Result<Vec<Option<i64>>, &'static str>,
    /// Index into the call log once polled.
    id: Option<usize>,
    polls_left: usize,
}

impl Future for Call<'_> {
    type Output = Result<LookupAnswer, ConnectorError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let keys = match &this.keys {
            Ok(keys) => keys.clone(),
            Err(e) => return Poll::Ready(Err(io_error(e))),
        };
        let id = if let Some(id) = this.id {
            id
        } else {
            let mut s = this.source.state();
            let id = s.calls.len();
            let record = CallRecord {
                id: id as u64,
                keys: keys.clone(),
                start_version: s.version,
                end_version: None,
                outcome: CallOutcome::InFlight,
            };
            s.calls.push(record);
            this.polls_left = s.delay_polls;
            this.id = Some(id);
            id
        };
        if this.polls_left > 0 {
            this.polls_left -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let (version, fail) = {
            let mut s = this.source.state();
            let fail = s.fail_next > 0;
            if fail {
                s.fail_next -= 1;
            }
            (s.version, fail)
        };
        let result = if fail {
            Err(io_error(&format!("injected failure of call {id}")))
        } else {
            this.source.answer(&keys, version)
        };
        let mut s = this.source.state();
        if let Some(record) = s.calls.get_mut(id) {
            record.end_version = Some(version);
            record.outcome = if result.is_ok() {
                CallOutcome::Answered
            } else {
                CallOutcome::Failed
            };
        }
        Poll::Ready(result)
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id else { return };
        let mut s = self.source.state();
        if let Some(record) = s.calls.get_mut(id)
            && record.outcome == CallOutcome::InFlight
        {
            record.outcome = CallOutcome::Dropped;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_connector_sdk::LookupSource;

    use super::{CallOutcome, FakeLookupSource};

    fn keys(k: Vec<Option<i64>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(k))])
            .unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn values(rows: &RecordBatch) -> Vec<String> {
        let v = rows
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| unreachable!("v is a string column"));
        (0..v.len()).map(|i| v.value(i).to_owned()).collect()
    }

    #[test]
    fn answers_every_value_of_each_key_and_skips_misses() {
        let fake = FakeLookupSource::new(8);
        fake.set(1, &["a", "b"]);
        fake.set(3, &["c"]);
        let batch = keys(vec![Some(3), Some(2), Some(1), None]);
        let answer = futures::executor::block_on(fake.lookup(&batch))
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(answer.key_index.values().to_vec(), vec![0, 2, 2]);
        assert_eq!(values(&answer.rows), vec!["c", "a", "b"]);
        let calls = fake.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].keys, vec![Some(3), Some(2), Some(1), None]);
        assert_eq!(calls[0].outcome, CallOutcome::Answered);
        assert_eq!((calls[0].start_version, calls[0].end_version), (2, Some(2)));
        assert_eq!(fake.max_batch_keys(), 8);
        assert_eq!(fake.lookup_key(), ["k".to_owned()]);
        assert_eq!(FakeLookupSource::new(0).max_batch_keys(), 1);
    }

    #[test]
    fn a_delayed_call_reads_the_version_at_its_answer() {
        let fake = FakeLookupSource::new(1);
        fake.set(1, &["old"]);
        fake.set_delay_polls(2);
        let batch = keys(vec![Some(1)]);
        let mut call = fake.lookup(&batch);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(call.as_mut().poll(&mut cx).is_pending());
        fake.set(1, &["new"]);
        assert!(call.as_mut().poll(&mut cx).is_pending());
        let Poll::Ready(Ok(answer)) = call.as_mut().poll(&mut cx) else {
            unreachable!("the call answers on the third poll")
        };
        assert_eq!(values(&answer.rows), vec!["new"]);
        let record = &fake.calls()[0];
        assert_eq!((record.start_version, record.end_version), (1, Some(2)));
        assert!(
            fake.values_between(1, 1, 2)
                .contains(&vec!["new".to_owned()])
        );
    }

    #[test]
    fn a_dropped_call_is_logged_as_dropped_and_an_unpolled_one_not_at_all() {
        let fake = FakeLookupSource::new(1);
        fake.set_delay_polls(1);
        let batch = keys(vec![Some(1)]);
        drop(fake.lookup(&batch));
        assert!(fake.calls().is_empty());
        let mut call = fake.lookup(&batch);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(call.as_mut().poll(&mut cx).is_pending());
        assert_eq!(fake.calls()[0].outcome, CallOutcome::InFlight);
        drop(call);
        let record = &fake.calls()[0];
        assert_eq!(record.outcome, CallOutcome::Dropped);
        assert_eq!(record.end_version, None);
    }

    #[test]
    fn injected_failures_fail_that_many_calls() {
        let fake = FakeLookupSource::new(1);
        fake.set(1, &["a"]);
        fake.fail_next(1);
        let batch = keys(vec![Some(1)]);
        let first = futures::executor::block_on(fake.lookup(&batch));
        assert!(first.is_err_and(|e| e.message.contains("injected failure of call 0")));
        let second = futures::executor::block_on(fake.lookup(&batch));
        let answer = second.unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(answer.key_index.values(), &[0]);
        let values = answer.rows.column(1).as_any().downcast_ref::<StringArray>();
        assert_eq!(values.map(|v| (v.len(), v.value(0))), Some((1, "a")));
        let outcomes: Vec<_> = fake.calls().iter().map(|c| c.outcome).collect();
        assert_eq!(outcomes, vec![CallOutcome::Failed, CallOutcome::Answered]);
    }

    #[test]
    fn a_key_column_that_is_not_bigint_fails_the_call() {
        let fake = FakeLookupSource::new(1);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["1"]))])
            .unwrap_or_else(|e| unreachable!("{e}"));
        let result = futures::executor::block_on(fake.lookup(&batch));
        assert!(result.is_err_and(|e| e.message.contains("not BIGINT")));
        assert!(fake.calls().is_empty());
    }

    #[test]
    fn values_between_lists_each_distinct_value_list_in_the_range() {
        let fake = FakeLookupSource::new(1);
        assert_eq!(fake.version(), 0);
        fake.set(1, &["a"]);
        fake.set(2, &["x"]);
        fake.set(1, &["a"]);
        fake.set(1, &[]);
        fake.set(1, &["b"]);
        assert_eq!(fake.version(), 5);
        let a = vec!["a".to_owned()];
        let b = vec!["b".to_owned()];
        assert_eq!(fake.values_between(1, 0, 0), vec![Vec::<String>::new()]);
        assert_eq!(fake.values_between(1, 1, 3), vec![a.clone()]);
        assert_eq!(fake.values_between(1, 2, 5), vec![a, vec![], b]);
        assert_eq!(fake.values_between(9, 0, 5), vec![Vec::<String>::new()]);
    }
}
