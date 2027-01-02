// SPDX-License-Identifier: Apache-2.0
//! The Delta MV sink's incremental MERGE (`mv/delta_apply.rs`) through krishiv-exec's
//! `commit_delta`: positions by stored values (keyed and bag), the state mismatches, the
//! commit's mark and vectors, replays and lost races; and the `MERGE` metrics against
//! delta-spark 4.4.1's (`tests/fixtures/delta-4.4.1/dvs/DVS.json`, scenario `unpartitioned`).

use object_store::path::Path as ObjPath;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_exec::ScanPushdowns;
use krishiv_exec::mv_table::{
    DeltaAttempt, MvDelta, MvSink, SinkCommit, TableCheck, commit_append, commit_delta,
};
use krishiv_types::batch::{Batch, Weights};

use super::sink::{batch, committed, group};
use super::*;
use crate::table::{DeltaTable, OpenOptions};

/// `(k, v)` rows with weights, as M1 emits them.
fn change(rows: &[(i64, i64, i64)]) -> Batch {
    let data = batch(&[]);
    let data = RecordBatch::try_new(
        data.schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Batch::with_weights(
        data,
        Weights::Column(Int64Array::from(
            rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        )),
    )
    .unwrap()
}

fn keyed(rows: &[(i64, i64, i64)]) -> MvDelta {
    MvDelta::new("cat.db.mv", Some(vec![0]), vec![change(rows)]).unwrap()
}

fn bag(rows: &[(i64, i64, i64)]) -> MvDelta {
    MvDelta::new("cat.db.mv", None, vec![change(rows)]).unwrap()
}

/// Every live row of `table`, in path then position order.
fn live_rows(env: &Env, table: &DeltaTable) -> Vec<RecordBatch> {
    let source = table
        .row_level_scan(None)
        .unwrap()
        .source(&ScanPushdowns::default())
        .unwrap();
    let mut units = table.units().to_vec();
    units.sort_by(|a, b| a.path.cmp(&b.path));
    let consumer = krishiv_memory::ConsumerHandle::register(Arc::clone(&env.pool), "read", None);
    let mut memory = consumer.reservation();
    let mut out = Vec::new();
    for u in &units {
        env.rt
            .block_on(source.read_unit(&env.mv.engine, &mut memory, u, |b| {
                out.push(b);
                Ok(())
            }))
            .unwrap();
    }
    out
}

impl Env {
    fn open_latest(&self) -> DeltaTable {
        self.rt
            .block_on(DeltaTable::open_with(
                self.mv.engine.clone(),
                OpenOptions::default(),
                &Config::default(),
            ))
            .unwrap()
    }

    /// The table's `(k, v)` rows, sorted.
    fn kv(&self) -> Vec<(i64, i64)> {
        let mut out: Vec<(i64, i64)> = live_rows(self, &self.open_latest())
            .iter()
            .flat_map(|b| {
                let k = b.column(0).as_primitive::<Int64Type>().clone();
                let v = b.column(1).as_primitive::<Int64Type>().clone();
                (0..b.num_rows())
                    .map(|i| (k.value(i), v.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect();
        out.sort_unstable();
        out
    }

    fn apply(&self, epoch: u64, checked: u64, delta: &MvDelta) -> krishiv_exec::Result<SinkCommit> {
        let sink = self.sink();
        self.rt.block_on(commit_delta(
            &sink,
            &group(epoch),
            v(checked),
            TABLE_ID,
            delta,
        ))
    }

    /// A bare MV table holding `rows`, one file (and one append, epochs 0, 1, ...) per batch.
    fn seeded(rows: Vec<RecordBatch>) -> Self {
        let mut env = Self::bare();
        let sink = env.sink();
        for (epoch, b) in (0_u64..).zip(rows) {
            let head = env.head();
            let version = committed(
                &env.rt
                    .block_on(commit_append(
                        &sink,
                        &group(epoch),
                        v(head),
                        TABLE_ID,
                        vec![b],
                    ))
                    .unwrap(),
            );
            env.sync();
            assert_eq!(version, env.head());
        }
        env
    }
}

/// `(k, v)` rows of one file.
fn file(rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        batch(&[]).schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// The key maps `resolve` builds are on the pool: a pool that cannot hold them refuses the
/// delta with `UnableToAcquireMemory` before it reads a file, and the table is not changed.
#[test]
fn a_delta_whose_keys_do_not_fit_the_pool_is_refused() {
    let env = Env::seeded(vec![file(&[(1, 10), (2, 20), (3, 30)])]);
    let head = env.head();
    let tiny: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(1 << 10),
            quantum: 1,
            ..krishiv_memory::MemoryConfig::default()
        });
    let retry = crate::commit::RetryLimits {
        max_attempts: 1,
        timeout: std::time::Duration::from_secs(30),
        backoff_min: std::time::Duration::from_millis(1),
        backoff_max: std::time::Duration::from_millis(2),
        own_commit: false,
    };
    let sink = env
        .mv
        .clone()
        .with_writer(super::super::MvWriter::new(tiny, retry));
    // Enough distinct keys that their maps exceed the pool's 1 KiB.
    let rows: Vec<_> = (0..200).map(|k| (k, k * 10, -1)).collect();
    let d = keyed(&rows);
    let err = env
        .rt
        .block_on(commit_delta(&sink, &group(10), v(head), TABLE_ID, &d))
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnableToAcquireMemory,
        "{err}"
    );
    assert_eq!(env.head(), head);
}

#[test]
fn a_keyed_change_updates_deletes_and_inserts_in_one_merge() {
    let env = Env::seeded(vec![file(&[(1, 10), (2, 20), (3, 30)])]);
    let head = env.head();
    let d = keyed(&[(1, 10, -1), (1, 11, 1), (2, 20, -1), (4, 40, 1)]);
    let version = committed(&env.apply(10, head, &d).unwrap());
    assert_eq!(version, head + 1);
    assert_eq!(env.kv(), [(1, 11), (3, 30), (4, 40)]);
    let actions = env.actions(version);
    let info = actions.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["operation"], "MERGE");
    let m = &info["operationMetrics"];
    assert_eq!(m["numSourceRows"], "3");
    assert_eq!(m["numTargetRowsUpdated"], "1");
    assert_eq!(m["numTargetRowsMatchedUpdated"], "1");
    assert_eq!(m["numTargetRowsDeleted"], "1");
    assert_eq!(m["numTargetRowsInserted"], "1");
    assert_eq!(m["numOutputRows"], "2");
    assert_eq!(m["numTargetDeletionVectorsAdded"], "1");
    assert_eq!(
        info["tags"]["krishiv.mv.sourceVersions"],
        r#"{"cat.db.src":"7"}"#
    );
    let mark = own();
    assert!(
        actions
            .iter()
            .any(|a| a["txn"]["appId"] == mark.delta_app_id() && a["txn"]["version"] == 10),
        "{actions:?}"
    );
    // The seeded file keeps one live row: a vector of its two other rows.
    let dv = actions
        .iter()
        .filter_map(|a| a.get("add"))
        .find_map(|a| a.get("deletionVector").filter(|d| !d.is_null()))
        .unwrap();
    assert_eq!(dv["cardinality"], 2);
    // The MV's own commit is clean for the next refresh.
    assert!(env.check(version).is_clean());
}

impl Env {
    /// Deletes the data files whose smallest `k` is one of `keys`: a merge that reads one fails.
    /// Returns how many there were.
    fn hide(&self, keys: &[i64]) -> usize {
        let table = self.open_latest();
        let actions: Vec<Value> = (0..=self.head()).flat_map(|v| self.actions(v)).collect();
        let mut hidden = 0;
        for u in table.units() {
            let stats = actions
                .iter()
                .filter_map(|a| a.get("add"))
                .find(|a| a["path"] == u.path.as_str())
                .and_then(|a| a["stats"].as_str())
                .unwrap();
            let stats: Value = serde_json::from_str(stats).unwrap();
            if keys.contains(&stats["minValues"]["k"].as_i64().unwrap()) {
                std::fs::remove_file(self.log.parent().unwrap().join(&u.path)).unwrap();
                hidden += 1;
            }
        }
        hidden
    }
}

/// Only the files whose key range holds a key of the change are read: the others are gone from the
/// disk, and the merge still lands. A key in such a file is still looked for there.
#[test]
fn a_merge_reads_only_the_files_a_key_can_be_in() {
    let env = Env::seeded(vec![
        file(&[(1, 10), (5, 50)]),
        file(&[(10, 100), (15, 150)]),
        file(&[(20, 200), (25, 250)]),
    ]);
    let head = env.head();
    assert_eq!(env.hide(&[1, 20]), 2);
    // An update inside the middle file, and a new key between two files.
    let d = keyed(&[(10, 100, -1), (10, 101, 1), (17, 170, 1)]);
    assert_eq!(committed(&env.apply(10, head, &d).unwrap()), head + 1);
    // A bag view's rows are looked for by every column.
    let d = bag(&[(15, 150, -1)]);
    assert_eq!(committed(&env.apply(11, head + 1, &d).unwrap()), head + 2);
    // A key inside a hidden file's range has to read it.
    let d = keyed(&[(3, 30, 1)]);
    env.apply(12, head + 2, &d).unwrap_err();
    assert_eq!(env.head(), head + 2);
}

/// Of a file that is read, only the pages a key can be in are: one in the middle is destroyed, and a
/// merge that looks for keys elsewhere lands on the right rows, also once the file has a deletion
/// vector.
#[test]
fn a_merge_reads_only_the_pages_a_key_can_be_in() {
    const ROWS: i64 = 400_000;
    let rows: Vec<(i64, i64)> = (0..ROWS).map(|k| (k, 7)).collect();
    let env = Env::seeded(vec![file(&rows)]);
    let head = env.head();
    let table = env.open_latest();
    let [unit] = table.units() else {
        panic!("one file")
    };
    // `k` is nearly all of the file (`v` is one value), and its dictionary is full after a third of
    // the rows: what lies past the middle is a page of plain values.
    let path = env.log.parent().unwrap().join(&unit.path);
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() * 3 / 5;
    bytes[at..at + 256].fill(0xff);
    std::fs::write(&path, bytes).unwrap();

    let d = keyed(&[(3, 7, -1), (3, 8, 1), (ROWS - 5, 7, -1), (ROWS + 5, 7, 1)]);
    assert_eq!(committed(&env.apply(10, head, &d).unwrap()), head + 1);
    // A bag view's rows, in the file that now has a deletion vector. The two rows marked before are
    // not found again.
    let d = bag(&[(4, 7, -1), (ROWS - 4, 7, -1)]);
    assert_eq!(committed(&env.apply(11, head + 1, &d).unwrap()), head + 2);
    // Each marked row on its own. Key 3 is there again with another value, so its old row is looked
    // for as a whole row.
    for gone in [
        keyed(&[(4, 7, -1)]),
        keyed(&[(ROWS - 5, 7, -1)]),
        keyed(&[(ROWS - 4, 7, -1)]),
        bag(&[(3, 7, -1)]),
    ] {
        let e = env.apply(12, head + 2, &gone).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivMvTableStateMismatch,
            "{e}"
        );
    }
    // Keys all over the file need the destroyed page too.
    let all: Vec<(i64, i64, i64)> = (1..400).map(|i| (i * 1_000, 7, -1)).collect();
    env.apply(12, head + 2, &keyed(&all)).unwrap_err();
    assert_eq!(env.head(), head + 2);
}

/// The rows a merge appends are in the order of the key, whatever order the change had.
#[test]
fn a_merge_writes_its_inserts_in_key_order() {
    let env = Env::seeded(vec![file(&[(1, 10)])]);
    let head = env.head();
    let rows: Vec<(i64, i64, i64)> = [7, 3, 9, 2, 8].iter().map(|k| (*k, k * 10, 1)).collect();
    committed(&env.apply(10, head, &keyed(&rows)).unwrap());
    let written = live_rows(&env, &env.open_latest())
        .iter()
        .map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .find(|k| k.len() == 5)
        .unwrap();
    assert_eq!(written, [2, 3, 7, 8, 9]);
}

/// Sorting is for speed only: a change whose batches fit the pool one by one lands in its own order
/// when the pool has no room to sort them and then write them.
#[test]
fn a_merge_without_room_to_sort_writes_its_inserts_as_they_are() {
    let env = Env::seeded(vec![file(&[(-1, 10)])]);
    let head = env.head();
    // 20 batches of 10,000 rows, the keys from the largest down.
    let batches: Vec<Batch> = (0..20_i64)
        .rev()
        .map(|b| {
            let rows: Vec<_> = (0..10_000).rev().map(|k| (b * 10_000 + k, k, 1)).collect();
            change(&rows)
        })
        .collect();
    let d = MvDelta::new("cat.db.mv", None, batches).unwrap();
    let bytes: usize = d
        .inserts()
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum();
    // Room to sort, or to write the sorted batch, and not for both.
    let small: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(bytes * 3),
            quantum: 1,
            ..krishiv_memory::MemoryConfig::default()
        });
    let retry = crate::commit::RetryLimits {
        max_attempts: 1,
        timeout: std::time::Duration::from_secs(30),
        backoff_min: std::time::Duration::from_millis(1),
        backoff_max: std::time::Duration::from_millis(2),
        own_commit: false,
    };
    let sink = env
        .mv
        .clone()
        .with_writer(super::super::MvWriter::new(small, retry));
    let done = env
        .rt
        .block_on(commit_delta(&sink, &group(10), v(head), TABLE_ID, &d))
        .unwrap();
    assert_eq!(committed(&done), head + 1);
    let keys: Vec<i64> = live_rows(&env, &env.open_latest())
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .filter(|k| *k >= 0)
        .collect();
    assert_eq!(keys.len(), 200_000);
    assert!(!keys.is_sorted(), "the pool had room to sort");
}

/// A full refresh of the empty table `env` in the order of `k`, in a pool of `limit` bytes: the keys as
/// the table holds them.
fn refreshed_in_order(env: &Env, limit: usize, rows: Vec<RecordBatch>) -> Vec<i64> {
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(limit),
            spill_scratch_reserve: 0,
            quantum: 1,
            ..krishiv_memory::MemoryConfig::default()
        });
    let retry = crate::commit::RetryLimits {
        max_attempts: 1,
        timeout: std::time::Duration::from_secs(30),
        backoff_min: std::time::Duration::from_millis(1),
        backoff_max: std::time::Duration::from_millis(2),
        own_commit: false,
    };
    let writer = super::super::MvWriter::new(Arc::clone(&pool), retry).with_order(vec![0]);
    let sink = env.mv.clone().with_writer(writer);
    let q = rows[0].schema();
    let done = env
        .rt
        .block_on(krishiv_exec::mv_table::commit_overwrite(
            &sink,
            &group(1),
            TABLE_ID,
            q,
            rows,
        ))
        .unwrap();
    committed(&done);
    assert_eq!(env.data_files(), 1, "no file of a given-up attempt stays");
    live_rows(env, &env.open_latest())
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

#[test]
fn a_full_refresh_writes_its_rows_in_the_order_asked_for() {
    let rows = || -> Vec<RecordBatch> {
        (0..20_i64)
            .map(|b| {
                let rows: Vec<_> = (0..1_000).map(|k| (k * 20 + (b * 7) % 20, k)).collect();
                file(&rows)
            })
            .collect()
    };
    let bytes: usize = rows().iter().map(RecordBatch::get_array_memory_size).sum();
    let sorted: Vec<i64> = (0..20_000).collect();
    assert_eq!(refreshed_in_order(&Env::bare(), 64 << 20, rows()), sorted);
    // Room for the writer and not for the sort.
    let mut kept = refreshed_in_order(&Env::bare(), bytes * 2, rows());
    assert!(!kept.is_sorted(), "the pool had room to sort");
    kept.sort_unstable();
    assert_eq!(kept, sorted);
}

/// A refresh that is cancelled while its rows are sorted drops the future, and the sort runs on.
#[test]
fn a_cancelled_sort_keeps_its_memory_until_it_ends() {
    let env = Env::bare();
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(1 << 20),
            spill_scratch_reserve: 0,
            quantum: 1,
            ..krishiv_memory::MemoryConfig::default()
        });
    let register = |name| krishiv_memory::ConsumerHandle::register(Arc::clone(&pool), name, None);
    let mut held = register("sort").reservation();
    held.try_grow(1 << 20).unwrap();
    let (started, has_started) = std::sync::mpsc::channel();
    let (end, may_end) = std::sync::mpsc::channel::<()>();
    let (ended, has_ended) = std::sync::mpsc::channel();
    let wait = std::time::Duration::from_secs(30);
    let engine = env.mv.engine.clone();
    let task = env.rt.spawn(async move {
        super::super::sink::held_blocking(&engine, held, move || {
            started.send(()).unwrap();
            may_end.recv_timeout(wait).unwrap();
            SendOnDrop(ended)
        })
        .await
        .map(|_| ())
    });
    has_started.recv_timeout(wait).unwrap();
    task.abort();
    assert!(env.rt.block_on(task).unwrap_err().is_cancelled());
    let mut other = register("other").reservation();
    assert!(other.try_grow(1 << 19).is_err(), "the sort still runs");
    end.send(()).unwrap();
    has_ended.recv_timeout(wait).unwrap();
    // The reservation goes right after the result.
    let deadline = std::time::Instant::now() + wait;
    while other.try_grow(1 << 19).is_err() {
        assert!(std::time::Instant::now() < deadline, "the memory stays");
        std::thread::yield_now();
    }
}

/// Says when it is dropped.
struct SendOnDrop(std::sync::mpsc::Sender<()>);

impl Drop for SendOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Rows that share their strings are written in order, each with its own copy.
#[test]
fn a_full_refresh_of_rows_that_share_their_strings_lands() {
    let rows = || -> Vec<RecordBatch> {
        (0..4_i64)
            .map(|b| {
                let value = "x".repeat(64 << 10);
                let one = arrow_array::StringViewArray::from(vec![value.as_str()]);
                let (_, buffers, _) = one.clone().into_parts();
                let views = vec![one.views()[0]; 256];
                let strings = arrow_array::StringViewArray::new(views.into(), buffers, None);
                let keys: arrow_array::Int64Array = (0..256).map(|i| Some(i * 4 + b)).collect();
                RecordBatch::try_from_iter_with_nullable([
                    ("k", Arc::new(keys) as arrow_array::ArrayRef, true),
                    ("s", Arc::new(strings) as arrow_array::ArrayRef, true),
                ])
                .unwrap()
            })
            .collect()
    };
    let sorted: Vec<i64> = (0..1_024).collect();
    let text = json!({"name": "s", "type": "string", "nullable": true, "metadata": {}});
    let env = Env::bare_of(&json!([field("k", true), text]));
    assert_eq!(refreshed_in_order(&env, 1 << 30, rows()), sorted);
}

/// A grant is rounded up to the pool's quantum, so the sorted copy can keep room that the check
/// counted for the writer: the merge then writes its inserts as they are.
#[test]
fn a_merge_whose_sorted_copy_leaves_no_room_for_the_writer_lands() {
    let env = Env::seeded(vec![file(&[(-1, 10)])]);
    let head = env.head();
    let rows: Vec<_> = (0..8_000).rev().map(|k| (k, k, 1)).collect();
    let d = bag(&rows);
    let bytes: usize = d
        .inserts()
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum();
    assert!(bytes * 4 <= 1 << 20, "no room to sort: {bytes}");
    let pool: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig {
            limit: Some(64 << 20),
            spill_scratch_reserve: 0,
            ..krishiv_memory::MemoryConfig::default()
        });
    let other = krishiv_memory::ConsumerHandle::register(Arc::clone(&pool), "other", None);
    let mut taken = other.reservation();
    taken.try_grow(63 << 20).unwrap();
    let retry = crate::commit::RetryLimits {
        max_attempts: 1,
        timeout: std::time::Duration::from_secs(30),
        backoff_min: std::time::Duration::from_millis(1),
        backoff_max: std::time::Duration::from_millis(2),
        own_commit: false,
    };
    let sink = env
        .mv
        .clone()
        .with_writer(super::super::MvWriter::new(pool, retry));
    let done = env
        .rt
        .block_on(commit_delta(&sink, &group(10), v(head), TABLE_ID, &d))
        .unwrap();
    assert_eq!(committed(&done), head + 1);
    let keys: Vec<i64> = live_rows(&env, &env.open_latest())
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .filter(|k| *k >= 0)
        .collect();
    assert_eq!(keys.len(), 8_000);
    assert!(!keys.is_sorted(), "the pool had room to sort");
}

/// What a merge needs only to find its rows is given back when they are found.
#[test]
fn the_positions_are_all_a_merge_holds_after_it_found_them() {
    let env = Env::seeded(vec![
        file(&[(1, 10), (5, 50)]),
        file(&[(10, 100), (15, 150)]),
    ]);
    let table = env.open_latest();
    let consumer = krishiv_memory::ConsumerHandle::register(Arc::clone(&env.pool), "find", None);
    let (mut memory, mut held) = (consumer.reservation(), consumer.reservation());
    let d = bag(&[(5, 50, -1), (10, 100, -1), (15, 150, -1)]);
    let found = env
        .rt
        .block_on(
            env.sink()
                .resolve(&table, &d, &consumer, &mut memory, &mut held),
        )
        .unwrap();
    assert_eq!(found.values().map(Vec::len).sum::<usize>(), 3);
    assert_eq!(held.size(), 3 * std::mem::size_of::<u64>());
    assert_eq!(consumer.held(), held.size() + memory.size());
}

#[test]
fn a_bag_retraction_deletes_the_first_copies_in_path_and_position_order() {
    // Two files, each with two copies of (5, 50).
    let env = Env::seeded(vec![
        file(&[(5, 50), (6, 60), (5, 50)]),
        file(&[(5, 50), (5, 50), (7, 70)]),
    ]);
    let before = env.open_latest();
    let mut paths: Vec<String> = before.units().iter().map(|u| u.path.clone()).collect();
    paths.sort();
    let head = env.head();
    let version = committed(
        &env.apply(10, head, &bag(&[(5, 50, -2), (8, 80, 1)]))
            .unwrap(),
    );
    assert_eq!(env.kv(), [(5, 50), (5, 50), (6, 60), (7, 70), (8, 80)]);
    // Both deleted copies are the first file's by path; the second is untouched.
    let actions = env.actions(version);
    let dvs: Vec<(&str, i64)> = actions
        .iter()
        .filter_map(|a| a.get("add"))
        .filter_map(|a| {
            let d = a.get("deletionVector").filter(|d| !d.is_null())?;
            Some((a["path"].as_str()?, d["cardinality"].as_i64()?))
        })
        .collect();
    assert_eq!(dvs, [(paths[0].as_str(), 2)]);
}

#[test]
fn a_delta_onto_a_table_with_another_id_is_a_lost_race_that_writes_nothing() {
    let env = Env::new();
    let head = env.head();
    let sink = env.sink();
    let d = keyed(&[(1, 10, 1)]);
    let attempt = env
        .rt
        .block_on(sink.apply_delta(&group(1), "another-table", v(head), &d))
        .unwrap();
    let DeltaAttempt::LostRace(e) = attempt else {
        panic!("{attempt:?}");
    };
    assert_eq!(e.error_class(), ErrorClass::DeltaMetadataChanged, "{e}");
    assert_eq!(env.data_files(), 0, "nothing was written");
    assert_eq!(env.head(), head, "nothing was committed");
}

#[test]
fn a_file_whose_rows_all_go_is_removed_whole() {
    let env = Env::seeded(vec![file(&[(1, 10)]), file(&[(2, 20)])]);
    let head = env.head();
    let version = committed(&env.apply(10, head, &keyed(&[(1, 10, -1)])).unwrap());
    assert_eq!(env.kv(), [(2, 20)]);
    let actions = env.actions(version);
    let info = actions.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["operationMetrics"]["numTargetFilesRemoved"], "1");
    assert_eq!(
        info["operationMetrics"]["numTargetDeletionVectorsAdded"],
        "0"
    );
    assert_eq!(
        actions.iter().filter(|a| a.get("remove").is_some()).count(),
        1
    );
}

#[test]
fn state_and_table_disagreeing_fail_with_the_mismatch_and_write_nothing() {
    let env = Env::seeded(vec![file(&[(1, 10), (2, 20)])]);
    let head = env.head();
    let files = env.data_files();
    for (d, what) in [
        // A keyed retraction of a key the table lacks.
        (keyed(&[(9, 90, -1)]), "missing key"),
        // A keyed retraction whose value differs: only the key is compared, so it matches.
        // A bag retraction whose value differs does not.
        (bag(&[(1, 11, -1)]), "different value"),
        // More copies retracted than the table holds.
        (bag(&[(1, 10, -2)]), "too many copies"),
        // A keyed pure insert of a key the table holds.
        (keyed(&[(2, 21, 1)]), "insert over a present key"),
    ] {
        let e = env.apply(10, head, &d).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivMvTableStateMismatch,
            "{what}: {e}"
        );
        assert!(e.message().contains("cat.db.mv"), "{e}");
        assert_eq!(env.head(), head, "{what}");
        assert_eq!(env.data_files(), files, "{what}: no file left behind");
    }
    // Keyed, a retraction compares the key only.
    committed(&env.apply(10, head, &keyed(&[(1, 11, -1)])).unwrap());
    assert_eq!(env.kv(), [(2, 20)]);
}

#[test]
fn a_global_aggregate_replaces_its_one_row() {
    let env = Env::seeded(vec![file(&[(3, 30)])]);
    let head = env.head();
    let d = MvDelta::new(
        "cat.db.mv",
        Some(vec![]),
        vec![change(&[(3, 30, -1), (4, 40, 1)])],
    )
    .unwrap();
    committed(&env.apply(10, head, &d).unwrap());
    assert_eq!(env.kv(), [(4, 40)]);
}

#[test]
fn a_replay_is_a_no_op_and_a_foreign_append_is_not_clean() {
    let mut env = Env::seeded(vec![file(&[(1, 10)])]);
    let head = env.head();
    let d = keyed(&[(1, 10, -1), (1, 12, 1)]);
    let version = committed(&env.apply(10, head, &d).unwrap());
    assert_eq!(
        env.apply(10, head, &d).unwrap(),
        SinkCommit::NoOp {
            version: v(version)
        }
    );
    env.sync();
    let foreign = env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    match env.apply(11, version, &keyed(&[(1, 12, -1)])).unwrap() {
        SinkCommit::NotClean(TableCheck::ModifiedExternally { version, .. }) => {
            assert_eq!(version, v(foreign));
        }
        other => panic!("{other:?}"),
    }
}

/// A compaction of file `compact` after the head the attempt resolved on, the attempt
/// retracting `(1, 10)` of file 0 (rows (1, 10), (3, 30); file 1 holds (2, 20)): its commit conflicts (the commit loop reads the whole table,
/// so a compaction of an unmarked file is a lost race too), its files are deleted, and
/// `commit_delta` resolves again on the new head.
fn a_compaction_is_a_lost_race_then_resolved_again(compact: usize) {
    let files = [file(&[(1, 10), (3, 30)]), file(&[(2, 20)])];
    let mut env = Env::seeded(files.to_vec());
    let head = env.head();
    let table = env.open_latest();
    // Units are told apart by their row counts (file 0 has two rows, file 1 one).
    let old = table
        .units()
        .iter()
        .find(|u| u.records == Some(2 - compact as u64))
        .unwrap()
        .clone();
    // The compaction: the same rows in a new file, the old one removed without a data change.
    let sink = env.sink();
    let compacted_rows = files[compact].clone();
    // Write the new file through an append of another mark, then rewrite that commit as a
    // compaction (dataChange false, no txn).
    let other_group = krishiv_exec::mv_table::MvCommit::new(other(), 0, Default::default());
    let appended = env
        .rt
        .block_on(sink.append(&other_group, TABLE_ID, v(head), vec![compacted_rows]))
        .unwrap();
    let TableVersion::Delta { version: appended } = appended else {
        unreachable!()
    };
    let new_add = env
        .actions(appended)
        .into_iter()
        .find_map(|a| a.get("add").cloned())
        .unwrap();
    let mut add_action = new_add;
    add_action["dataChange"] = json!(false);
    std::fs::write(
        env.log.join(format!("{appended:020}.json")),
        format!(
            "{}\n{}\n{}\n",
            info("OPTIMIZE", &json!({})),
            json!({"add": add_action}),
            remove(&old.path, false)
        ),
    )
    .unwrap();
    env.sync();
    // The attempt on the old head loses: its vector names the removed file.
    let d = keyed(&[(1, 10, -1)]);
    let before = env.data_files();
    let attempt = env
        .rt
        .block_on(sink.apply_delta(&group(10), TABLE_ID, v(head), &d))
        .unwrap();
    assert!(matches!(attempt, DeltaAttempt::LostRace(_)), "{attempt:?}");
    assert_eq!(
        env.data_files(),
        before,
        "the lost attempt's files are deleted"
    );
    // Through `commit_delta`: check(head) is clean (a compaction), the retry resolves on it.
    committed(&env.apply(10, head, &d).unwrap());
    assert_eq!(env.kv(), [(2, 20), (3, 30)]);
}

#[test]
fn a_compaction_of_a_marked_file_is_a_lost_race_then_resolved_again() {
    a_compaction_is_a_lost_race_then_resolved_again(0);
}

#[test]
fn a_compaction_of_another_file_is_a_lost_race_then_resolved_again() {
    a_compaction_is_a_lost_race_then_resolved_again(1);
}

// ---- delta-spark 4.4.1's MERGE metrics (DVS.json) ----

fn fixtures() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1/dvs")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

/// An `(id, v, n)` row of the `unpartitioned` scenario and its weight.
type DvsRow = (Option<i64>, Option<&'static str>, Option<i32>, i64);

/// `(id BIGINT, v STRING, n INT)` rows of the `unpartitioned` scenario.
fn dvs_rows(rows: &[DvsRow]) -> Batch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
        Field::new("n", DataType::Int32, true),
    ]));
    let data = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Batch::with_weights(
        data,
        Weights::Column(Int64Array::from(
            rows.iter().map(|r| r.3).collect::<Vec<_>>(),
        )),
    )
    .unwrap()
}

/// The metrics compared: every one but the times and the bytes added (Krishiv's Parquet
/// encoder writes other bytes); `numSourceRows` only where the Spark source holds no row the
/// MERGE leaves alone (an MV change never does).
const COMPARED: &[&str] = &[
    "numOutputRows",
    "numTargetBytesRemoved",
    "numTargetChangeFilesAdded",
    "numTargetDeletionVectorsAdded",
    "numTargetDeletionVectorsRemoved",
    "numTargetDeletionVectorsUpdated",
    "numTargetFilesAdded",
    "numTargetFilesRemoved",
    "numTargetRowsCopied",
    "numTargetRowsDeleted",
    "numTargetRowsInserted",
    "numTargetRowsMatchedDeleted",
    "numTargetRowsMatchedUpdated",
    "numTargetRowsNotMatchedBySourceDeleted",
    "numTargetRowsNotMatchedBySourceUpdated",
    "numTargetRowsUpdated",
];

/// Each MERGE shape of the oracle (insert-only, delete-only, keyed update, mixed) as the MV
/// change that makes the same rows, on a copy of the scenario's table at version 4: the
/// commit's metric names, the compared values, the vectors per file and the rows after.
#[test]
fn mv_merge_metrics_match_delta_spark() {
    let oracle: Value =
        serde_json::from_str(&std::fs::read_to_string(fixtures().join("DVS.json")).unwrap())
            .unwrap();
    let scenario = &oracle["scenarios"]["unpartitioned"];
    // The rows the source matches, as the table holds them at version 4.
    let old = [
        (Some(2), Some("b"), None, -1),
        (Some(4), Some("d"), Some(4), -1),
        (Some(7), Some("7"), Some(0), -1),
    ];
    let upd = |v: [&'static str; 3], n: [Option<i32>; 3]| {
        vec![
            (Some(2), Some(v[0]), n[0], 1),
            (Some(4), Some(v[1]), n[1], 1),
            (Some(7), Some(v[2]), n[2], 1),
        ]
    };
    let null_row = (None, Some("N"), Some(0), 1);
    let cases: Vec<(usize, Vec<DvsRow>, bool)> = vec![
        // WHEN MATCHED THEN UPDATE SET v = s.v
        (
            14,
            [old.to_vec(), upd(["B", "D", "G"], [None, Some(4), Some(0)])].concat(),
            false,
        ),
        // WHEN MATCHED THEN DELETE
        (15, old.to_vec(), false),
        // WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
        (
            16,
            [
                old.to_vec(),
                upd(["B", "D", "G"], [Some(20), Some(40), Some(70)]),
                vec![null_row],
            ]
            .concat(),
            true,
        ),
        // WHEN NOT MATCHED THEN INSERT *
        (17, vec![null_row], false),
    ];
    for (step, rows, source_rows) in cases {
        let expected = &scenario["steps"][step];
        assert!(
            expected["sql"].as_str().unwrap().starts_with("MERGE"),
            "step {step}"
        );
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        copy_dir(&fixtures().join("unpartitioned/before"), &dir);
        let mut env = Env::over(tmp, &dir);
        let head = env.head();
        let d = MvDelta::new("dvs", Some(vec![0]), vec![dvs_rows(&rows)]).unwrap();
        let sink = env.sink();
        let made = env
            .rt
            .block_on(sink.apply_delta(&group(1), &env.table_id(), v(head), &d))
            .unwrap();
        let DeltaAttempt::Done(made) = made else {
            panic!("step {step}: {made:?}")
        };
        let version = committed(&made);
        env.sync();
        let actions = env.actions(version);
        let got = &actions.iter().find_map(|a| a.get("commitInfo")).unwrap()["operationMetrics"];
        let want = &expected["commits"][0]["commitInfo"]["operationMetrics"];
        let names = |m: &Value| {
            let mut k: Vec<String> = m.as_object().unwrap().keys().cloned().collect();
            k.sort();
            k
        };
        assert_eq!(names(got), names(want), "step {step}: metric names");
        for k in COMPARED {
            assert_eq!(got[k], want[k], "step {step}: {k}");
        }
        if source_rows {
            assert_eq!(got["numSourceRows"], want["numSourceRows"], "step {step}");
        }
        // The vectors per file (their cardinalities), as delta-spark's commit has them.
        let dvs = |adds: Vec<&Value>| {
            let mut out: Vec<(String, i64)> = adds
                .into_iter()
                .filter_map(|a| {
                    let d = a.get("deletionVector").filter(|d| !d.is_null())?;
                    Some((a["path"].as_str()?.to_owned(), d["cardinality"].as_i64()?))
                })
                .collect();
            out.sort();
            out
        };
        assert_eq!(
            dvs(actions.iter().filter_map(|a| a.get("add")).collect()),
            dvs(expected["commits"][0]["add_dvs"]
                .as_array()
                .unwrap()
                .iter()
                .collect()),
            "step {step}: vectors"
        );
        // The rows after, as Spark read them.
        let mut got_rows: Vec<Value> = live_rows(&env, &env.open_latest())
            .iter()
            .flat_map(|b| {
                let id = b.column(0).as_primitive::<Int64Type>().clone();
                let s = arrow_cast::cast(b.column(1), &DataType::Utf8).unwrap();
                let s = s.as_string::<i32>().clone();
                let n = b.column(2).as_primitive::<Int32Type>().clone();
                (0..b.num_rows())
                    .map(|i| {
                        json!([
                            (!id.is_null(i)).then(|| id.value(i)),
                            (!s.is_null(i)).then(|| s.value(i)),
                            (!n.is_null(i)).then(|| n.value(i)),
                        ])
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut want_rows: Vec<Value> = expected["rows"].as_array().unwrap().clone();
        let key = |v: &Value| v.to_string();
        got_rows.sort_by_key(key);
        want_rows.sort_by_key(key);
        assert_eq!(got_rows, want_rows, "step {step}: rows");
    }
}

/// Two files on disk in the table's directory, as store paths.
fn guard_files(env: &Env, names: [&str; 2]) -> (Vec<std::path::PathBuf>, Vec<ObjPath>) {
    let dir = env.log.parent().unwrap();
    let on_disk: Vec<_> = names.iter().map(|n| dir.join(n)).collect();
    for f in &on_disk {
        std::fs::write(f, b"x").unwrap();
    }
    let paths = on_disk
        .iter()
        .map(|f| ObjPath::from_absolute_path(f).unwrap())
        .collect();
    (on_disk, paths)
}

fn guard(env: &Env, paths: Vec<ObjPath>) -> super::super::delta_apply::FileGuard {
    super::super::delta_apply::FileGuard {
        engine: env.mv.engine.clone(),
        paths,
        dv_files: Arc::new(std::sync::Mutex::new(Vec::new())),
        armed: true,
    }
}

#[test]
fn a_dropped_armed_guard_deletes_its_data_and_dv_files() {
    let env = Env::new();
    let (files, mut paths) = guard_files(&env, ["g1.parquet", "g2.bin"]);
    let dv = paths.pop().unwrap();
    let g = guard(&env, paths);
    g.dv_files.lock().unwrap().push(dv);
    drop(g);
    // The drop spawns the cleanup and cannot be awaited: poll for it, with a deadline far past any
    // load, so the test ends when the cleanup does and fails only if it never runs.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while !files.iter().all(|f| !f.exists()) {
        assert!(
            std::time::Instant::now() < deadline,
            "the dropped guard left a file: {files:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn a_guard_that_took_its_files_leaves_them_for_the_commit() {
    let env = Env::new();
    let (files, paths) = guard_files(&env, ["t1.parquet", "t2.parquet"]);
    let mut g = guard(&env, paths.clone());
    assert_eq!(g.take(), paths);
    // `take` disarms the guard, and a disarmed drop returns before it spawns any cleanup: nothing
    // is scheduled, so no wait is needed to see the files stay.
    assert!(!g.armed);
    drop(g);
    assert!(files.iter().all(|f| f.exists()), "{files:?}");
}

#[test]
fn delete_now_removes_the_files_and_disarms_the_drop() {
    let env = Env::new();
    let (files, paths) = guard_files(&env, ["d1.parquet", "d2.parquet"]);
    let mut g = guard(&env, paths);
    env.rt.block_on(g.delete_now());
    assert!(files.iter().all(|f| !f.exists()), "{files:?}");
    assert!(!g.armed);
}

impl Env {
    /// The `metaData.id` of the table's log (the Spark fixtures carry their own).
    fn table_id(&self) -> String {
        let mut names: Vec<_> = std::fs::read_dir(&self.log)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "json"))
            .collect();
        names.sort();
        for path in names {
            for line in std::fs::read_to_string(path).unwrap().lines() {
                let action: Value = serde_json::from_str(line).unwrap();
                if let Some(id) = action["metaData"]["id"].as_str() {
                    return id.to_owned();
                }
            }
        }
        panic!("no metaData in the log");
    }
}
