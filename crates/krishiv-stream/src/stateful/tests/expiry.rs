// SPDX-License-Identifier: Apache-2.0
//! The time to live of state variables. The expected values are what Spark 4.2.0 did in the runs of the S14 probe,
//! except where a test names Spark's source.

use std::ops::Range;
use std::sync::Mutex;

use super::super::operator::expired_values;
use super::super::overlay::PAGE_ROWS;
use super::*;

const VALUE: VariableId = VariableId(0);
const LIST: VariableId = VariableId(1);
const MAP: VariableId = VariableId(2);

const EVENT_TIME: ProcessorKind = ProcessorKind::TransformWithState(TimeMode::EventTime);

/// A state operation. Those that read note what they saw.
#[derive(Debug, Clone, Copy)]
enum Op {
    Put(&'static str),
    Get,
    Clear,
    Append(&'static str),
    /// Appends so many values.
    Fill(usize),
    /// The values of the list.
    Items,
    /// The number of values read from the list.
    Count,
    ListLen,
    ListExists,
    ListClear,
    MapPut(&'static str, &'static str),
    /// Writes so many entries.
    MapFill(usize),
    MapGet(&'static str),
    MapRemove(&'static str),
    /// The entries of the map.
    Entries,
    MapExists,
    MapClear,
}

/// The operations of the next calls, and what they saw.
#[derive(Debug, Default)]
struct Shared {
    ops: Mutex<Vec<Op>>,
    seen: Mutex<Vec<String>>,
}

/// Runs the operations for each key of each data call.
struct Processor {
    ttl_ms: Option<i64>,
    /// Deletes the value state before it defines it.
    deletes: bool,
    shared: Arc<Shared>,
    keys: usize,
}

fn text(bytes: &Bytes) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn or_none(value: Option<Bytes>) -> String {
    value.map_or_else(|| "none".to_owned(), |value| text(&value))
}

async fn items(state: &mut KeyedStateServer) -> Result<Vec<String>> {
    let iterator = state.list_iterator(LIST)?;
    let mut all = Vec::new();
    while let Some(page) = state.next_page(iterator).await? {
        let StatePage::Values(values) = page else {
            panic!("a list gives values");
        };
        all.extend(values.iter().map(text));
    }
    Ok(all)
}

async fn entries(state: &mut KeyedStateServer) -> Result<Vec<String>> {
    let iterator = state.map_iterator(MAP)?;
    let mut all = Vec::new();
    while let Some(page) = state.next_page(iterator).await? {
        let StatePage::Entries(entries) = page else {
            panic!("a map gives entries");
        };
        let entries = entries.iter();
        all.extend(entries.map(|(key, value)| format!("{}={}", text(key), text(value))));
    }
    Ok(all)
}

/// Runs `op` for the current key.
async fn run_op(state: &mut KeyedStateServer, op: Op) -> Result<Option<String>> {
    let seen = match op {
        Op::Put(value) => {
            state.set_value(VALUE, value.as_bytes()).await?;
            return Ok(None);
        }
        Op::Clear => {
            state.clear_value(VALUE).await?;
            return Ok(None);
        }
        Op::Append(value) => {
            let value = Bytes::from_static(value.as_bytes());
            state.list_append(LIST, &[value]).await?;
            return Ok(None);
        }
        Op::Fill(count) => {
            let values: Vec<Bytes> = (0..count).map(|n| n.to_string().into()).collect();
            state.list_append(LIST, &values).await?;
            return Ok(None);
        }
        Op::ListClear => {
            state.list_clear(LIST).await?;
            return Ok(None);
        }
        Op::MapPut(key, value) => {
            let (key, value) = (key.as_bytes(), value.as_bytes());
            state.map_put(MAP, key, value).await?;
            return Ok(None);
        }
        Op::MapFill(count) => {
            for n in 0..count {
                state.map_put(MAP, n.to_string().as_bytes(), b"x").await?;
            }
            return Ok(None);
        }
        Op::MapRemove(key) => {
            state.map_remove(MAP, key.as_bytes())?;
            return Ok(None);
        }
        Op::MapClear => {
            state.map_clear(MAP).await?;
            return Ok(None);
        }
        Op::Get => or_none(state.value(VALUE).await?),
        Op::Items => items(state).await?.join(","),
        Op::Count => items(state).await?.len().to_string(),
        Op::ListLen => state.list_len(LIST).await?.to_string(),
        Op::ListExists => state.list_exists(LIST).await?.to_string(),
        Op::MapGet(key) => or_none(state.map_get(MAP, key.as_bytes()).await?),
        Op::Entries => entries(state).await?.join(","),
        Op::MapExists => state.map_exists(MAP).await?.to_string(),
    };
    Ok(Some(seen))
}

impl ProcessorCaller for Processor {
    fn open<'a>(
        &'a mut self,
        _spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.deletes {
                state.delete_if_exists("v").await?;
            }
            let kinds = [
                ("v", VariableKind::Value, VALUE),
                ("l", VariableKind::List, LIST),
                ("m", VariableKind::Map, MAP),
            ];
            for (name, kind, id) in kinds {
                let mut definition = variable(name, kind);
                definition.ttl_ms = self.ttl_ms;
                assert_eq!(state.define(definition)?, id);
            }
            Ok(())
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        self.keys = match call {
            Call::Data(rows) => rows.keys.len(),
            _ => 0,
        };
        Ok(())
    }

    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async move {
            let ops = self.shared.ops.lock().unwrap().clone();
            for key in 0..self.keys {
                state.set_key(key)?;
                for op in &ops {
                    if let Some(seen) = run_op(state, *op).await? {
                        self.shared.seen.lock().unwrap().push(seen);
                    }
                }
            }
            Ok(CallStep::Done)
        })
    }
}

/// A query whose three variables have one time to live.
struct Ttl {
    query: Query,
    shared: Arc<Shared>,
}

impl Ttl {
    fn new() -> Self {
        Self {
            query: Query::new(PROCESSING, Script::default()),
            shared: Arc::default(),
        }
    }

    /// A query in event time that allows a time to live. The time of its epochs is the watermark, 0 for none.
    fn event_time() -> Self {
        let mut new = Self::new();
        new.query.kind = EVENT_TIME;
        new
    }

    /// Durable state over an object store in memory.
    #[cfg(all(feature = "slatedb", feature = "test-store"))]
    fn durable(mut new: Self) -> Self {
        use krishiv_state::slate::{SlateDbBackend, SlateDbOptions, StateStore};
        new.query.backend = Arc::new(SlateDbBackend::new(
            StateStore::for_tests(Arc::new(object_store::memory::InMemory::new())),
            object_store::path::Path::from("q"),
            &SlateDbOptions {
                block_cache_bytes: 1 << 20,
                max_unflushed_bytes: 1 << 23,
                ..SlateDbOptions::default()
            },
        ));
        new
    }

    async fn try_open(
        &self,
        groups: Range<u32>,
        (ttl_ms, deletes): (Option<i64>, bool),
        restore: &[StateSnapshot],
    ) -> Result<TaskRun> {
        let shared = Arc::clone(&self.shared);
        let mut spec = checks_spec(&self.query);
        spec.processor.event_time_ttl = self.query.kind == EVENT_TIME;
        let operator = StatefulOperator::new(StatefulOperatorSpec {
            restore: RestoreFrom::for_tests(restore),
            callers: Arc::new(move || {
                Ok(Box::new(Processor {
                    ttl_ms,
                    deletes,
                    shared: Arc::clone(&shared),
                    keys: 0,
                }) as Box<dyn ProcessorCaller>)
            }),
            ..spec
        })?;
        TaskRun::opened(operator, groups).await
    }

    /// The only task of the query, with a time to live of 10 ms.
    async fn open(&self, restore: &[StateSnapshot]) -> TaskRun {
        let task = self.try_open(0..KEY_GROUPS, (Some(10), false), restore);
        task.await.unwrap()
    }

    /// Runs an epoch at `ms` that does `ops` for each of `keys`: what they saw, and the snapshots.
    async fn epoch_of(
        &self,
        task: &mut TaskRun,
        (epoch, ms, kind): (u64, i64, BarrierKind),
        keys: &[i64],
        ops: &[Op],
    ) -> (Vec<String>, Vec<StateSnapshot>) {
        *self.shared.ops.lock().unwrap() = ops.to_vec();
        let times = if self.query.kind == EVENT_TIME {
            // The batch timestamp is far ahead and plays no part.
            Times {
                batch: 1_000_000_000_000_000,
                ..watermark_ms(ms)
            }
        } else {
            at_ms(ms)
        };
        task.start(epoch, times).await;
        if !keys.is_empty() {
            let data: Vec<_> = keys.iter().map(|key| (*key, 0, None)).collect();
            task.feed(0, &rows(&data));
        }
        let (_, snapshots) = task.end(epoch, kind).await.unwrap();
        let seen = std::mem::take(&mut *self.shared.seen.lock().unwrap());
        (seen, snapshots)
    }

    /// As [`epoch_of`](Self::epoch_of) for the key 1, with a checkpoint.
    async fn epoch(
        &self,
        task: &mut TaskRun,
        epoch: u64,
        ms: i64,
        ops: &[Op],
    ) -> (Vec<String>, Vec<StateSnapshot>) {
        let at = (epoch, ms, BarrierKind::Checkpoint);
        self.epoch_of(task, at, &[1], ops).await
    }

    /// An epoch without rows: how many values have expired since the task started.
    async fn no_data(&self, task: &mut TaskRun, epoch: u64, ms: i64) -> u64 {
        let at = (epoch, ms, BarrierKind::Checkpoint);
        self.epoch_of(task, at, &[], &[]).await;
        expired(task)
    }
}

fn expired(task: &mut TaskRun) -> u64 {
    expired_values(&mut task.local).unwrap()
}

#[tokio::test]
async fn a_read_does_not_extend_the_time_to_live_and_a_write_does() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    ttl.epoch(&mut task, 0, 0, &[Op::Put("x")]).await;
    assert_eq!(ttl.epoch(&mut task, 1, 5, &[Op::Get]).await.0, ["x"]);
    assert_eq!(ttl.epoch(&mut task, 2, 9, &[Op::Get]).await.0, ["x"]);
    // It expires at its time, not after it. The read comes before the removal and does not see it.
    assert_eq!(ttl.epoch(&mut task, 3, 10, &[Op::Get]).await.0, ["none"]);
    assert_eq!(expired(&mut task), 1);

    ttl.epoch(&mut task, 4, 20, &[Op::Put("y")]).await;
    ttl.epoch(&mut task, 5, 25, &[Op::Put("z")]).await;
    assert_eq!(ttl.epoch(&mut task, 6, 34, &[Op::Get]).await.0, ["z"]);
    assert_eq!(expired(&mut task), 1, "the first expiry time is replaced");
    assert_eq!(ttl.epoch(&mut task, 7, 35, &[Op::Get]).await.0, ["none"]);
    assert_eq!(expired(&mut task), 2);
}

#[tokio::test]
async fn each_list_value_and_map_entry_expires_on_its_own() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let first = [Op::Append("1"), Op::MapPut("a", "1")];
    ttl.epoch(&mut task, 0, 0, &first).await;
    let second = [Op::Append("2"), Op::MapPut("b", "2")];
    ttl.epoch(&mut task, 1, 5, &second).await;
    let reads = [
        Op::Items,
        Op::Entries,
        Op::MapGet("a"),
        Op::MapGet("b"),
        Op::ListExists,
        Op::MapExists,
    ];
    let both = ["1,2", "a=1,b=2", "1", "2", "true", "true"];
    assert_eq!(ttl.epoch(&mut task, 2, 9, &reads).await.0, both);
    let one = ["2", "b=2", "none", "2", "true", "true"];
    assert_eq!(ttl.epoch(&mut task, 3, 10, &reads).await.0, one);
    assert_eq!(expired(&mut task), 2);
    let none = ["", "", "none", "none", "false", "false"];
    assert_eq!(ttl.epoch(&mut task, 4, 15, &reads).await.0, none);
    assert_eq!(expired(&mut task), 4);
}

#[tokio::test]
async fn expired_values_of_keys_without_input_are_removed_also_in_epochs_without_data() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::Append("1"), Op::MapPut("a", "1")];
    let at = |epoch, ms| (epoch, ms, BarrierKind::Checkpoint);
    let keys: Vec<i64> = (1..=50).collect();
    ttl.epoch_of(&mut task, at(0, 0), &keys, &write).await;
    assert_eq!(ttl.no_data(&mut task, 1, 9).await, 0);
    assert_eq!(ttl.no_data(&mut task, 2, 10).await, 150);
    assert_eq!(ttl.no_data(&mut task, 3, 11).await, 150);

    ttl.epoch_of(&mut task, at(4, 20), &keys, &write).await;
    let (seen, _) = ttl.epoch_of(&mut task, at(5, 30), &[99], &[Op::Get]).await;
    assert_eq!(seen, ["none"]);
    assert_eq!(expired(&mut task), 300);
}

#[tokio::test]
async fn cleared_state_does_not_expire_later() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let write = [
        Op::Put("x"),
        Op::Append("1"),
        Op::Append("2"),
        Op::MapPut("a", "1"),
        Op::MapPut("b", "2"),
    ];
    ttl.epoch(&mut task, 0, 0, &write).await;
    let clear = [Op::Clear, Op::ListClear, Op::MapClear];
    ttl.epoch(&mut task, 1, 5, &clear).await;
    assert_eq!(ttl.no_data(&mut task, 2, 10).await, 0);

    // Written again, the values have only their new expiry time.
    ttl.epoch(&mut task, 3, 20, &write).await;
    ttl.epoch(&mut task, 4, 25, &clear).await;
    ttl.epoch(&mut task, 5, 26, &write).await;
    let reads = [Op::Get, Op::Items, Op::Entries];
    let all = ["x", "1,2", "a=1,b=2"];
    assert_eq!(ttl.epoch(&mut task, 6, 30, &reads).await.0, all);
    assert_eq!(ttl.epoch(&mut task, 7, 31, &reads).await.0, all);
    assert_eq!(expired(&mut task), 0);
    assert_eq!(ttl.no_data(&mut task, 8, 36).await, 5);
}

/// Spark's `MapStateImplWithTTL.removeKey` removes the entry and leaves its expiry time in the index.
#[tokio::test]
async fn a_map_key_that_was_removed_and_set_again_expires_at_its_first_time() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    ttl.epoch(&mut task, 0, 0, &[Op::MapPut("a", "1")]).await;
    ttl.epoch(&mut task, 1, 3, &[Op::MapRemove("a")]).await;
    ttl.epoch(&mut task, 2, 4, &[Op::MapPut("a", "2")]).await;
    let read = [Op::MapGet("a")];
    assert_eq!(ttl.epoch(&mut task, 3, 10, &read).await.0, ["2"]);
    assert_eq!(expired(&mut task), 1);
    assert_eq!(ttl.epoch(&mut task, 4, 11, &read).await.0, ["none"]);
    // The second expiry time counts as well, though its entry is gone.
    assert_eq!(ttl.no_data(&mut task, 5, 14).await, 2);
}

#[tokio::test]
async fn a_list_keeps_its_length_until_its_last_value_has_expired() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    ttl.epoch(&mut task, 0, 0, &[Op::Append("1")]).await;
    ttl.epoch(&mut task, 1, 5, &[Op::Append("2")]).await;
    assert_eq!(ttl.no_data(&mut task, 2, 10).await, 1);
    // The place of the expired value stays free, so the new value comes after the one that is left.
    let ops = [Op::ListLen, Op::Append("3"), Op::Items];
    assert_eq!(ttl.epoch(&mut task, 3, 11, &ops).await.0, ["2", "2,3"]);
    assert_eq!(ttl.no_data(&mut task, 4, 21).await, 3);
    let ops = [Op::ListLen, Op::Append("4"), Op::ListLen, Op::Items];
    assert_eq!(ttl.epoch(&mut task, 5, 22, &ops).await.0, ["0", "1", "4"]);
}

#[tokio::test]
async fn lists_and_maps_longer_than_a_page_expire_whole() {
    let count = PAGE_ROWS * 2 + 7;
    let values = u64::try_from(count).unwrap();
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let fill = [Op::Fill(count), Op::MapFill(count)];
    ttl.epoch(&mut task, 0, 0, &fill).await;
    // The live value is behind two pages of expired ones.
    ttl.epoch(&mut task, 1, 5, &[Op::Append("last")]).await;
    let reads = [Op::ListExists, Op::Items, Op::MapExists, Op::Entries];
    let (seen, _) = ttl.epoch(&mut task, 2, 10, &reads).await;
    assert_eq!(seen, ["true", "last", "false", ""]);
    assert_eq!(expired(&mut task), 2 * values);

    ttl.epoch(&mut task, 3, 20, &fill).await;
    assert_eq!(expired(&mut task), 2 * values + 1);
    let clear = [Op::ListClear, Op::MapClear, Op::Count, Op::Entries];
    assert_eq!(ttl.epoch(&mut task, 4, 21, &clear).await.0, ["0", ""]);
    assert_eq!(ttl.no_data(&mut task, 5, 30).await, 2 * values + 1);
}

/// A restarted task removes what expired while it was down, and the same again when the epoch did not commit.
async fn restarts(ttl: Ttl) {
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::Append("1"), Op::MapPut("a", "1")];
    let (_, first) = ttl.epoch(&mut task, 0, 0, &write).await;
    let late = [Op::Append("2")];
    let (_, second) = ttl.epoch(&mut task, 1, 5, &late).await;
    drop(task);

    let reads = [Op::Get, Op::Items, Op::Entries];
    // The epoch at 10 removes three values. The task ends before a checkpoint holds that, then after one that no
    // manifest names.
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let mut task = ttl.open(&second).await;
        let (seen, _) = ttl.epoch_of(&mut task, (2, 10, kind), &[1], &reads).await;
        assert_eq!(seen, ["none", "2", ""], "{kind:?}");
        assert_eq!(expired(&mut task), 3, "{kind:?}");
    }

    let mut task = ttl.open(&second).await;
    let (seen, third) = ttl.epoch(&mut task, 2, 10, &reads).await;
    assert_eq!(seen, ["none", "2", ""]);
    drop(task);
    // Committed: only the last value is left to expire.
    let mut task = ttl.open(&third).await;
    assert_eq!(ttl.no_data(&mut task, 3, 14).await, 0);
    assert_eq!(ttl.no_data(&mut task, 4, 15).await, 1);
    drop(task);

    let mut task = ttl.open(&first).await;
    assert_eq!(ttl.no_data(&mut task, 1, 1_000).await, 3);
}

#[tokio::test]
async fn a_restarted_task_removes_the_same_values() {
    restarts(Ttl::new()).await;
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_restarted_task_removes_the_same_values_from_durable_state() {
    restarts(Ttl::durable(Ttl::new())).await;
}

#[tokio::test]
async fn a_rescaled_query_removes_each_value_once() {
    let ttl = Ttl::new();
    let mut one = ttl.open(&[]).await;
    let keys: Vec<i64> = (0..200).collect();
    let at = (0, 0, BarrierKind::Checkpoint);
    let (_, snapshots) = ttl.epoch_of(&mut one, at, &keys, &[Op::Put("x")]).await;
    drop(one);

    let third = KEY_GROUPS / 3;
    let mut removed = 0;
    for groups in [0..third, third..2 * third, 2 * third..KEY_GROUPS] {
        let task = ttl.try_open(groups, (Some(10), false), &snapshots);
        let mut task = task.await.unwrap();
        let of_task = ttl.no_data(&mut task, 1, 10).await;
        assert!((1..200).contains(&of_task), "{of_task}");
        removed += of_task;
    }
    assert_eq!(removed, 200);
}

#[tokio::test]
async fn a_restart_with_another_duration_keeps_the_old_expiry_times() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let (_, snapshots) = ttl.epoch(&mut task, 0, 0, &[Op::Put("x")]).await;
    drop(task);

    let open = |ttl_ms| ttl.try_open(0..KEY_GROUPS, (ttl_ms, false), &snapshots);
    let mut task = open(Some(100)).await.unwrap();
    ttl.epoch(&mut task, 1, 5, &[Op::Append("1")]).await;
    let reads = [Op::Get, Op::Items];
    assert_eq!(ttl.epoch(&mut task, 2, 10, &reads).await.0, ["none", "1"]);
    assert_eq!(ttl.epoch(&mut task, 3, 104, &reads).await.0, ["none", "1"]);
    assert_eq!(ttl.epoch(&mut task, 4, 105, &reads).await.0, ["none", ""]);
    assert_eq!(expired(&mut task), 2);

    let error = open(None).await.map(|_| ()).unwrap_err().to_string();
    assert!(
        error.contains("STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE"),
        "{error}"
    );
}

#[tokio::test]
async fn a_restart_does_not_add_a_time_to_live() {
    let ttl = Ttl::new();
    let open = async |ttl_ms, restore: &[StateSnapshot]| {
        let task = ttl.try_open(0..KEY_GROUPS, (ttl_ms, false), restore);
        task.await
    };
    let mut task = open(None, &[]).await.unwrap();
    let (_, snapshots) = ttl.epoch(&mut task, 0, 0, &[Op::Put("x")]).await;
    assert_eq!(ttl.epoch(&mut task, 1, 1_000, &[Op::Get]).await.0, ["x"]);
    assert_eq!(expired(&mut task), 0);
    drop(task);
    let error = open(Some(10), &snapshots).await.map(|_| ());
    let error = error.unwrap_err().to_string();
    assert!(
        error.contains("STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE"),
        "{error}"
    );
}

#[tokio::test]
async fn a_deleted_variable_that_is_defined_again_has_no_old_expiry_times() {
    let ttl = Ttl::new();
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::MapPut("a", "1")];
    let (_, snapshots) = ttl.epoch(&mut task, 0, 0, &write).await;
    drop(task);

    let task = ttl.try_open(0..KEY_GROUPS, (Some(10), true), &snapshots);
    let mut task = task.await.unwrap();
    let ops = [Op::Get, Op::Put("y")];
    assert_eq!(ttl.epoch(&mut task, 1, 5, &ops).await.0, ["none"]);
    // Only the map entry, which was not deleted.
    assert_eq!(ttl.no_data(&mut task, 2, 10).await, 1);
    assert_eq!(ttl.epoch(&mut task, 3, 14, &[Op::Get]).await.0, ["y"]);
    assert_eq!(ttl.no_data(&mut task, 4, 15).await, 2);
}

#[tokio::test]
async fn in_event_time_a_value_expires_by_the_watermark() {
    let ttl = Ttl::event_time();
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::Append("1"), Op::MapPut("a", "1")];
    let reads = [Op::Get, Op::Items, Op::Entries];
    ttl.epoch(&mut task, 0, 100, &write).await;
    let all = ["x", "1", "a=1"];
    assert_eq!(ttl.epoch(&mut task, 1, 109, &reads).await.0, all);
    assert_eq!(expired(&mut task), 0);
    let none = ["none", "", ""];
    assert_eq!(ttl.epoch(&mut task, 2, 110, &reads).await.0, none);
    assert_eq!(expired(&mut task), 3);

    // One step of more than the time to live takes all that was written before it.
    ttl.epoch(&mut task, 3, 110, &write).await;
    assert_eq!(ttl.epoch(&mut task, 4, 5_000, &reads).await.0, none);
    assert_eq!(expired(&mut task), 6);
}

#[tokio::test]
async fn a_value_written_before_the_first_watermark_counts_from_it() {
    let ttl = Ttl::event_time();
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::Append("1"), Op::MapPut("a", "1")];
    let reads = [Op::Get, Op::Items, Op::Entries];
    ttl.epoch(&mut task, 0, 0, &write).await;
    let more = [Op::Append("2"), Op::MapPut("b", "2")];
    ttl.epoch(&mut task, 1, 0, &more).await;
    let all = ["x", "1,2", "a=1,b=2"];
    assert_eq!(ttl.epoch(&mut task, 2, 0, &reads).await.0, all);
    // The first watermark is far past the time to live, and nothing is lost to it.
    assert_eq!(ttl.epoch(&mut task, 3, 1_000, &reads).await.0, all);
    assert_eq!(ttl.epoch(&mut task, 4, 1_009, &reads).await.0, all);
    assert_eq!(expired(&mut task), 0);
    let none = ["none", "", ""];
    assert_eq!(ttl.epoch(&mut task, 5, 1_010, &reads).await.0, none);
    assert_eq!(expired(&mut task), 5);
    assert_eq!(ttl.no_data(&mut task, 6, 9_000).await, 5);
}

#[tokio::test]
async fn the_first_watermark_starts_the_values_of_keys_without_input() {
    let ttl = Ttl::event_time();
    let mut task = ttl.open(&[]).await;
    let keys: Vec<i64> = (1..=50).collect();
    let fill = [Op::Put("x"), Op::MapFill(PAGE_ROWS + 3)];
    let at = (0, 0, BarrierKind::Checkpoint);
    ttl.epoch_of(&mut task, at, &keys, &fill).await;
    assert_eq!(ttl.no_data(&mut task, 1, 100).await, 0);
    assert_eq!(ttl.no_data(&mut task, 2, 109).await, 0);
    let values = 50 * (u64::try_from(PAGE_ROWS).unwrap() + 4);
    assert_eq!(ttl.no_data(&mut task, 3, 110).await, values);
}

#[tokio::test]
async fn pending_values_can_be_replaced_and_cleared() {
    let ttl = Ttl::event_time();
    let mut task = ttl.open(&[]).await;
    let write = [
        Op::Put("x"),
        Op::Append("1"),
        Op::MapPut("a", "1"),
        Op::MapPut("b", "1"),
    ];
    ttl.epoch(&mut task, 0, 0, &write).await;
    let change = [
        Op::Put("y"),
        Op::ListClear,
        Op::MapRemove("a"),
        Op::MapRemove("b"),
        Op::MapPut("b", "2"),
    ];
    ttl.epoch(&mut task, 1, 0, &change).await;
    let reads = [Op::Get, Op::Items, Op::Entries];
    let left = ["y", "", "b=2"];
    assert_eq!(ttl.epoch(&mut task, 2, 100, &reads).await.0, left);
    assert_eq!(ttl.epoch(&mut task, 3, 109, &reads).await.0, left);
    assert_eq!(ttl.no_data(&mut task, 4, 110).await, 2);

    let mut task = ttl.open(&[]).await;
    ttl.epoch(&mut task, 0, 0, &write).await;
    // A write in the epoch of the first watermark, and one after it, replace a pending value as any other.
    let first = [Op::Put("z"), Op::MapRemove("a")];
    ttl.epoch(&mut task, 1, 100, &first).await;
    ttl.epoch(&mut task, 2, 105, &[Op::MapPut("b", "3")]).await;
    let (seen, _) = ttl.epoch(&mut task, 3, 110, &reads).await;
    assert_eq!(seen, ["none", "", "b=3"]);
    assert_eq!(expired(&mut task), 2);
    assert_eq!(ttl.no_data(&mut task, 4, 115).await, 3);
}

/// A task that restarts while values are pending gives them the same expiry times, also when the epoch of the first
/// watermark did not commit.
async fn pending_restarts(ttl: Ttl) {
    let mut task = ttl.open(&[]).await;
    let write = [Op::Put("x"), Op::Append("1"), Op::MapPut("a", "1")];
    ttl.epoch(&mut task, 0, 0, &write).await;
    let (_, pending) = ttl.epoch(&mut task, 1, 0, &[Op::Append("2")]).await;
    drop(task);

    let reads = [Op::Get, Op::Items, Op::Entries];
    let all = ["x", "1,2", "a=1"];
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let mut task = ttl.open(&pending).await;
        let (seen, _) = ttl.epoch_of(&mut task, (2, 100, kind), &[1], &reads).await;
        assert_eq!(seen, all, "{kind:?}");
        assert_eq!(expired(&mut task), 0, "{kind:?}");
    }

    let mut task = ttl.open(&pending).await;
    let (seen, started) = ttl.epoch(&mut task, 2, 100, &reads).await;
    assert_eq!(seen, all);
    drop(task);
    let mut task = ttl.open(&started).await;
    assert_eq!(ttl.no_data(&mut task, 3, 109).await, 0);
    assert_eq!(ttl.no_data(&mut task, 4, 110).await, 4);
}

#[tokio::test]
async fn a_restart_keeps_pending_values() {
    pending_restarts(Ttl::event_time()).await;
}

#[cfg(all(feature = "slatedb", feature = "test-store"))]
#[tokio::test]
async fn a_restart_keeps_pending_values_in_durable_state() {
    pending_restarts(Ttl::durable(Ttl::event_time())).await;
}

#[tokio::test]
async fn a_restarted_task_in_event_time_removes_the_same_values() {
    let ttl = Ttl::event_time();
    let mut task = ttl.open(&[]).await;
    let (_, snapshots) = ttl.epoch(&mut task, 0, 100, &[Op::Put("x")]).await;
    drop(task);
    for _ in 0..2 {
        let mut task = ttl.open(&snapshots).await;
        assert_eq!(ttl.epoch(&mut task, 1, 110, &[Op::Get]).await.0, ["none"]);
        assert_eq!(expired(&mut task), 1);
    }
}
