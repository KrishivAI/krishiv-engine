// SPDX-License-Identifier: Apache-2.0
//! The spill mode against the hash mode (design `0.4-delta-D1.md` §3.2 and the 2026-12-08
//! addendum): the same delete set for any listing order, under a pool small enough to spill,
//! the ordering checks, the hash mode's budget refusal and a whole run in the spill mode.

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::{
    ExecConfig, Executor, ExecutorConfig, QueryContext, QueryId, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{
    ConsumerHandle, MemoryConfig, MemoryPool, SpillConfig, SpillManager, TreePool,
};
use object_store::path::Path;
use tokio::sync::mpsc;

use super::compare::{
    ActionRow, Sorter, Stop, action_batch, delete_set_sorted, emit_rows, merge, newest_rows,
    path_batch,
};
use super::tests::{META, add, remove, shuffled};
use super::valid::valid_set_within;
use super::{
    DeleteSet, HiddenNames, HistoryFloor, Horizon, ListedEntry, Origin, VacuumOutcome,
    VacuumRequest, ValidSet, delete_set, delete_set_of, parents, vacuum, valid_set,
};
use crate::engine::tests::Fixture;
use crate::table::DeltaTable;

const CUT: i64 = 1_000_000;

type ValidTx = mpsc::Sender<Result<RecordBatch, KrishivError>>;

/// A query on a pool limited to `limit` bytes and a spill scope under `tmp`.
pub(super) struct Env {
    pub(super) sorter: Sorter,
    /// Spill files written.
    spills: Arc<std::sync::atomic::AtomicUsize>,
    pool: Arc<dyn MemoryPool>,
    _spill: SpillManager,
}

impl Env {
    pub(super) fn new(limit: Option<usize>, tmp: &std::path::Path) -> Self {
        Self::with_spill(limit, tmp, None)
    }

    /// [`Self::new`] with at most `max_bytes` of spill files.
    fn with_spill(limit: Option<usize>, tmp: &std::path::Path, max_bytes: Option<u64>) -> Self {
        let root = TreePool::new(&MemoryConfig {
            limit,
            quantum: 4 << 10,
            ..MemoryConfig::default()
        });
        let pool = root.child("query", None);
        // Spill directories must be private (the manager refuses a group-writable one).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(tmp, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let defaults = SpillConfig::default();
        let spill = SpillManager::open(&SpillConfig {
            dir: tmp.to_path_buf(),
            max_bytes: max_bytes.unwrap_or(defaults.max_bytes),
            ..defaults
        })
        .unwrap();
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Interactive,
            // Small batches, so a sort's merge needs little memory up front and a small pool spills.
            ExecConfig {
                batch_size: 256,
                ..ExecConfig::default()
            },
            Arc::clone(&pool),
        );
        let executor: Arc<dyn Executor> = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
        let scope = spill.scope().unwrap();
        let spills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&spills);
        scope.set_test_writer_hook(Arc::new(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }));
        let sorter = Sorter::new(executor, query, Some(scope));
        Self {
            sorter,
            spills,
            pool,
            _spill: spill,
        }
    }
}

fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A path as a listing or the log gives it: kept as it is, never encoded (`Path::from` would).
fn path(text: &str) -> Path {
    Path::parse(text).unwrap()
}

fn file(name: &str, modified_ms: i64, size: u64) -> ListedEntry {
    ListedEntry {
        path: path(name),
        is_dir: false,
        modified_ms,
        size,
    }
}

fn dir(name: &str) -> ListedEntry {
    ListedEntry {
        path: path(name),
        is_dir: true,
        modified_ms: 0,
        size: 0,
    }
}

/// Partition names `Path::from` would change: Hive-escaped values and characters stores encode.
const ODD: [&str; 5] = [
    "p=a%3Ab",
    "p=~x#1",
    "p=[1]{2}*",
    "p=a b",
    "p=\u{e9}\u{4e16}",
];

/// A synthetic table of `n` files over 50 partitions (one named so `-` sorts between a
/// directory and its children) and the [`ODD`] ones, old and new files, empty directories, nested empty
/// directories, a file listed twice and hidden entries; every fourth file valid. Returns the
/// listing and the valid files.
fn synthetic(n: usize) -> (Vec<ListedEntry>, Vec<String>) {
    let mut listing = Vec::new();
    let mut valid = Vec::new();
    for p in 0..50 {
        listing.push(dir(&format!("p={p}")));
    }
    listing.push(dir("p=1-x"));
    listing.extend(ODD.iter().map(|p| dir(p)));
    for i in 0..n {
        let part = if i % 97 == 0 {
            "p=1-x".to_owned()
        } else if i % 89 < ODD.len() {
            ODD[i % 89].to_owned()
        } else {
            format!("p={}", i % 50)
        };
        let path = format!("{part}/f{i}.parquet");
        let modified = if i % 3 == 0 { CUT + 1 } else { CUT - 1 };
        listing.push(file(&path, modified, 10 + i as u64));
        if i % 4 == 0 {
            valid.push(path);
        }
    }
    for k in 0..20 {
        listing.push(dir(&format!("empty{k}")));
        listing.push(dir(&format!("nest{k}")));
        listing.push(dir(&format!("nest{k}/inner")));
    }
    // A key twice: the newer entry wins in both modes.
    assert!(listed(&listing, "p=7/f7.parquet", CUT - 1));
    listing.push(file("p=7/f7.parquet", CUT + 5, 7));
    listing.push(file("_tmp/x.parquet", 0, 1));
    listing.push(dir("_tmp"));
    (listing, valid)
}

/// Whether `listing` holds `name` with the time `modified_ms`.
fn listed(listing: &[ListedEntry], name: &str, modified_ms: i64) -> bool {
    listing
        .iter()
        .any(|e| e.path.as_ref() == name && e.modified_ms == modified_ms)
}

fn hash_valid(valid: &[String]) -> ValidSet {
    let mut set = ValidSet::default();
    for v in valid {
        set.insert_file(path(v));
    }
    set
}

/// The valid side as the replay feeds it: one action a file, its path and parents (repeats
/// included), and an older action of the same key whose path must not count; shuffled.
fn feed(
    valid: Vec<String>,
) -> impl FnOnce(ValidTx, Arc<Stop>) -> BoxFuture<'static, Result<(), KrishivError>> {
    move |tx, _stop| {
        Box::pin(async move {
            let mut rows = Vec::new();
            for (seq, v) in (0i64..).zip(&valid) {
                let path = path(v);
                let row = |seq: i64, path: String| ActionRow {
                    key: v.clone(),
                    seq,
                    path: Some(path),
                };
                rows.extend(parents(&path).map(|p| row(seq, p.into())));
                rows.push(row(seq, v.clone()));
                rows.push(row(seq + 1_000_000, "p=1/f1.parquet".to_owned()));
            }
            for chunk in shuffled(rows, 7).chunks(333) {
                if tx.send(Ok(action_batch(chunk)?)).await.is_err() {
                    break;
                }
            }
            Ok(())
        })
    }
}

fn spilled(env: &Env, listing: Vec<ListedEntry>, valid: Vec<String>) -> DeleteSet {
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    current_thread()
        .block_on(delete_set_sorted(
            &env.sorter,
            Origin::Listing,
            listing,
            &hidden,
            CUT,
            feed(valid),
        ))
        .unwrap()
}

/// An inventory's files give no rows for their parents, in both modes alike.
#[test]
fn an_inventorys_files_say_nothing_of_their_parents_in_either_mode() {
    let tmp = tempfile::tempdir().unwrap();
    let env = Env::new(None, tmp.path());
    let (listing, valid) = synthetic(2_000);
    let hidden = HiddenNames::none();
    let hash = hash_valid(&valid);
    let expected = delete_set_of(Origin::Inventory, listing.clone(), &hidden, CUT, &hash);
    let ordinary = delete_set(listing.clone(), &hidden, CUT, &hash);
    let dirs = |s: &DeleteSet| s.entries.iter().filter(|d| d.is_dir).count();
    assert!(dirs(&expected) > dirs(&ordinary));
    let got = current_thread()
        .block_on(delete_set_sorted(
            &env.sorter,
            Origin::Inventory,
            listing,
            &hidden,
            CUT,
            feed(valid),
        ))
        .unwrap();
    assert_eq!(got, expected);
}

#[test]
fn spill_mode_matches_hash_mode_in_any_listing_order() {
    let tmp = tempfile::tempdir().unwrap();
    let (listing, valid) = synthetic(2_000);
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let expected = delete_set(listing.clone(), &hidden, CUT, &hash_valid(&valid));
    assert!(expected.entries.iter().any(|d| d.is_dir));
    assert!(expected.entries.iter().any(|d| !d.is_dir));
    let kept = |name: &str| expected.entries.iter().all(|d| d.path.as_ref() != name);
    assert!(kept("p=7/f7.parquet") && kept("p=6/f6.parquet"));
    for odd in ODD {
        let below = format!("{odd}/");
        let doomed = |d: &super::Doomed| d.path.as_ref().starts_with(&below);
        assert!(expected.entries.iter().any(doomed), "{odd}");
        assert!(valid.iter().any(|v| v.starts_with(&below)), "{odd}");
    }
    let mut twice = listing.clone();
    // The older entry comes last here, and must not win for it.
    assert!(listed(&twice, "p=6/f6.parquet", CUT + 1));
    twice.push(file("p=6/f6.parquet", CUT - 1, 13));
    let orders: Vec<Vec<ListedEntry>> = [
        listing.clone(),
        listing.iter().rev().cloned().collect(),
        twice,
    ]
    .into_iter()
    .chain((1..=4).map(|seed| shuffled(listing.clone(), seed)))
    .collect();
    for order in orders {
        let env = Env::new(None, tmp.path());
        assert_eq!(spilled(&env, order, valid.clone()), expected);
    }
}

/// An inventory's lengths are the user's: three of `i64::MAX` pass `u64::MAX`.
#[test]
fn a_total_past_the_largest_size_saturates_in_both_modes() {
    let tmp = tempfile::tempdir().unwrap();
    let huge = i64::MAX.unsigned_abs();
    let listing: Vec<ListedEntry> = ["a.parquet", "b.parquet", "c.parquet"]
        .map(|name| file(name, 0, huge))
        .into();
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let hashed = delete_set(listing.clone(), &hidden, CUT, &ValidSet::default());
    assert_eq!((hashed.entries.len(), hashed.size), (3, u64::MAX));
    let env = Env::new(None, tmp.path());
    assert_eq!(spilled(&env, listing, Vec::new()), hashed);
}

#[test]
fn a_tiny_pool_spills_and_gives_the_same_delete_set() {
    let tmp = tempfile::tempdir().unwrap();
    let (listing, valid) = synthetic(30_000);
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let expected = delete_set(listing.clone(), &hidden, CUT, &hash_valid(&valid));
    // Three sorts share the pool; while two merge (their buffers cannot spill) the third needs
    // room, so the pool holds a few merges' worth: 2 MiB at 256-row batches.
    let env = Env::new(Some(2 << 20), tmp.path());
    assert_eq!(spilled(&env, shuffled(listing, 11), valid), expected);
    assert!(
        env.spills.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "the sorts spilled"
    );
    assert_eq!(env.pool.reserved(), 0, "the pool is empty at the end");
}

fn batches(rows: Vec<RecordBatch>) -> super::compare::SortedStream {
    futures::stream::iter(rows.into_iter().map(Ok)).boxed()
}

fn rows_batch(paths: &[&str]) -> RecordBatch {
    use arrow_array::{BooleanArray, StringArray, UInt64Array};
    RecordBatch::try_new(
        super::compare::rows_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(paths.iter().copied())),
            Arc::new(BooleanArray::from(vec![false; paths.len()])),
            Arc::new(UInt64Array::from(vec![1u64; paths.len()])),
            Arc::new(BooleanArray::from(vec![false; paths.len()])),
        ],
    )
    .unwrap()
}

#[test]
fn an_unsorted_stream_stops_the_comparison() {
    let rt = current_thread();
    // Grouping rows going down.
    let err = rt
        .block_on(merge(
            batches(vec![rows_batch(&["b", "a"])]),
            batches(vec![]),
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    // The valid set going down (after its repeats are dropped).
    let err = rt
        .block_on(merge(
            batches(vec![rows_batch(&["c"])]),
            batches(vec![
                path_batch(vec!["b".into(), "b".into(), "a".into()]).unwrap(),
            ]),
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    // The listing going down, across two batches.
    let listing = |paths: &[&str]| {
        super::compare::listing_batch(&paths.iter().map(|p| file(p, 0, 1)).collect::<Vec<_>>())
            .unwrap()
    };
    let (tx, _rx) = mpsc::channel(16);
    let stop = Stop::new();
    let err = rt
        .block_on(emit_rows(
            Origin::Listing,
            batches(vec![listing(&["a", "c"]), listing(&["b"])]),
            CUT,
            tx,
            &stop,
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    // Repeats in the grouping rows and in the valid set are not faults.
    let doomed = rt
        .block_on(merge(
            batches(vec![rows_batch(&["a", "a", "b"])]),
            batches(vec![path_batch(vec!["a".into(), "a".into()]).unwrap()]),
        ))
        .unwrap();
    assert_eq!(
        doomed.iter().map(|d| d.path.as_ref()).collect::<Vec<_>>(),
        ["b"]
    );
}

/// A table whose valid set holds 20,000 long paths (about 2.6 MB in the hash mode), with an
/// untracked old file and an empty directory.
fn big_table() -> Fixture {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    let adds: String = (0..20_000)
        .map(|i| {
            add(
                &format!(
                    "p=a/part-{i:05}-0f3c2b7e-9a41-4d8e-b6a2-5c1e7d9f3a20-c000.snappy.parquet"
                ),
                None,
            )
        })
        .collect();
    f.write("_delta_log/00000000000000000001.json", &adds);
    let gone = "p=a/part-00000-0f3c2b7e-9a41-4d8e-b6a2-5c1e7d9f3a20-c000.snappy.parquet";
    let kept = "p=a/part-00001-0f3c2b7e-9a41-4d8e-b6a2-5c1e7d9f3a20-c000.snappy.parquet";
    f.write(
        "_delta_log/00000000000000000002.json",
        &remove(gone, Some(1)),
    );
    for file in [kept, gone, "p=a/old.parquet"] {
        f.write(file, "x");
    }
    std::fs::create_dir_all(f.dir.join("empty")).unwrap();
    f
}

#[test]
fn the_hash_mode_gives_way_when_its_budget_refuses() {
    let f = big_table();
    let table = f
        .block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))
        .unwrap();
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(1 << 10),
        quantum: 256,
        ..MemoryConfig::default()
    })
    .child("query", None);
    let budget = ConsumerHandle::register(Arc::clone(&pool), "test", None).reservation();
    let snapshot = Arc::clone(table.snapshot());
    let refused = f
        .block_on(
            f.engine.delta_blocking(move |e| {
                valid_set_within(e, &snapshot, &Horizon::at(0), "t", budget)
            }),
        )
        .unwrap()
        .unwrap();
    assert!(refused.is_none());
    assert_eq!(pool.reserved(), 0, "the refused set's grants are returned");

    let roomy = TreePool::new(&MemoryConfig::default()).child("query", None);
    let budget = ConsumerHandle::register(Arc::clone(&roomy), "test", None).reservation();
    let snapshot = Arc::clone(table.snapshot());
    let (kept, held) = f
        .block_on(
            f.engine.delta_blocking(move |e| {
                valid_set_within(e, &snapshot, &Horizon::at(0), "t", budget)
            }),
        )
        .unwrap()
        .unwrap()
        .unwrap();
    let snapshot = Arc::clone(table.snapshot());
    let plain = f
        .block_on(
            f.engine
                .delta_blocking(move |e| valid_set(e, &snapshot, &Horizon::at(0), "t")),
        )
        .unwrap()
        .unwrap();
    assert_eq!(kept, plain);
    assert!(
        roomy.reserved() >= held.size(),
        "the pool holds the set (in whole quanta)"
    );
    assert!(held.size() >= kept.estimated_bytes());
    drop(held);
    assert_eq!(roomy.reserved(), 0);
}

#[test]
fn a_run_over_its_budget_compares_in_the_spill_mode() {
    let later = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
        + 8 * 24 * 3_600_000;
    let request = |sorter: Option<Sorter>| VacuumRequest {
        dry_run: true,
        delete_concurrency: 2,
        now_ms: Some(later),
        sorter,
        ..VacuumRequest::default()
    };
    let run = |f: &Fixture, r: &VacuumRequest| {
        let table = f
            .block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))
            .unwrap();
        f.block_on(vacuum(&table, r)).unwrap()
    };
    let f = big_table();
    let hashed = run(&f, &request(None));
    let VacuumOutcome::DryRun(rows) = &hashed else {
        panic!("not a dry run");
    };
    assert!(rows.iter().any(|r| r.ends_with("p=a/old.parquet")));
    assert!(rows.iter().any(|r| r.contains("part-00000-")));
    assert!(!rows.iter().any(|r| r.contains("part-00001-")));
    assert!(rows.iter().any(|r| r.ends_with("empty")));

    let tmp = tempfile::tempdir().unwrap();
    // 2 MiB: below the valid set, enough for the three sorts (see the tiny-pool test).
    let env = Env::new(Some(2 << 20), tmp.path());
    assert_eq!(run(&f, &request(Some(env.sorter.clone()))), hashed);
    assert!(
        env.spills.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "the valid set spilled"
    );
    assert_eq!(env.pool.reserved(), 0);

    // The history a reader needs is kept in both modes.
    let read = |sorter: Option<Sorter>| VacuumRequest {
        floors: vec![HistoryFloor {
            version: 1,
            reader: "v".to_owned(),
        }],
        ..request(sorter)
    };
    let hashed = run(&f, &read(None));
    let VacuumOutcome::DryRun(rows) = &hashed else {
        panic!("not a dry run");
    };
    assert!(rows.iter().any(|r| r.ends_with("p=a/old.parquet")));
    assert!(!rows.iter().any(|r| r.contains("part-00000-")));
    let env = Env::new(Some(2 << 20), tmp.path());
    assert_eq!(run(&f, &read(Some(env.sorter.clone()))), hashed);
    assert!(env.spills.load(std::sync::atomic::Ordering::Relaxed) > 0);
    assert_eq!(env.pool.reserved(), 0);
}

#[test]
fn cancelling_the_statement_stops_the_spill_mode() {
    let tmp = tempfile::tempdir().unwrap();
    let (listing, valid) = synthetic(500);
    let env = Env::new(None, tmp.path());
    env.sorter.query().cancel();
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let err = current_thread()
        .block_on(delete_set_sorted(
            &env.sorter,
            Origin::Listing,
            listing,
            &hidden,
            CUT,
            feed(valid),
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::OperationCanceled);
}

#[test]
fn a_failing_valid_feed_stops_every_part() {
    let tmp = tempfile::tempdir().unwrap();
    let (listing, _) = synthetic(5_000);
    let env = Env::new(None, tmp.path());
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let failing = |_tx: mpsc::Sender<Result<RecordBatch, KrishivError>>,
                   _stop: Arc<Stop>|
     -> BoxFuture<'static, Result<(), KrishivError>> {
        Box::pin(async {
            Err(krishiv_common::error::InternalError {
                message: "feed failed".to_owned(),
            }
            .into())
        })
    };
    let err = current_thread()
        .block_on(delete_set_sorted(
            &env.sorter,
            Origin::Listing,
            listing,
            &hidden,
            CUT,
            failing,
        ))
        .unwrap_err();
    assert!(err.to_string().contains("feed failed"), "{err}");
    assert_eq!(env.pool.reserved(), 0);
}

#[test]
fn only_the_newest_action_of_a_key_keeps_its_paths() {
    let row = |key: &str, seq, path: Option<&str>| ActionRow {
        key: key.to_owned(),
        seq,
        path: path.map(str::to_owned),
    };
    let run = |rows: &[ActionRow]| {
        let (tx, mut rx) = mpsc::channel(16);
        let stop = Stop::new();
        current_thread().block_on(async {
            newest_rows(batches(vec![action_batch(rows)?]), tx, &stop).await?;
            let mut out = Vec::new();
            while let Some(batch) = rx.recv().await {
                let batch = batch?;
                let paths = arrow_array::cast::AsArray::as_string::<i32>(batch.column(0));
                out.extend(paths.iter().flatten().map(str::to_owned));
            }
            Ok::<_, KrishivError>(out)
        })
    };
    let kept = run(&[
        // An add with a parent row; an older add of the same key.
        row("a", 3, Some("p=1")),
        row("a", 3, Some("p=1/a")),
        row("a", 9, Some("old/a")),
        // An expired tombstone over an older add: nothing is kept.
        row("b", 1, None),
        row("b", 2, Some("p=1/b")),
        row("c", 4, Some("p=2/c")),
    ])
    .unwrap();
    assert_eq!(kept, ["p=1", "p=1/a", "p=2/c"]);
    for unsorted in [
        [row("b", 1, None), row("a", 2, None)],
        [row("a", 2, None), row("a", 1, None)],
    ] {
        let err = run(&unsorted).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::InternalError);
    }
}

/// A sort that fails while the log is fed to it: the statement gets the sort's error, not the
/// feed's "nobody reads this any more".
#[test]
fn a_failing_spill_is_the_error_reported() {
    let tmp = tempfile::tempdir().unwrap();
    let env = Env::with_spill(Some(2 << 20), tmp.path(), Some(1 << 10));
    let request = VacuumRequest {
        dry_run: true,
        sorter: Some(env.sorter.clone()),
        ..VacuumRequest::default()
    };
    let f = big_table();
    let table = f
        .block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))
        .unwrap();
    let err = f.block_on(vacuum(&table, &request)).unwrap_err();
    assert_ne!(err.error_class(), ErrorClass::InternalError, "{err}");
    assert!(err.to_string().contains("spill"), "{err}");
    assert_eq!(env.pool.reserved(), 0);
}

/// The listing is charged to the query: a pool that cannot hold it fails the statement with the
/// memory error, before anything is deleted.
#[test]
fn a_listing_the_pool_cannot_hold_is_its_memory_error() {
    let tmp = tempfile::tempdir().unwrap();
    let env = Env::new(Some(4 << 10), tmp.path());
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    for i in 0..200 {
        f.write(&format!("old-{i:04}.parquet"), "x");
    }
    let table = f
        .block_on(DeltaTable::open(f.engine.clone(), None, &Config::new()))
        .unwrap();
    let request = VacuumRequest {
        now_ms: Some(i64::MAX / 2),
        sorter: Some(env.sorter.clone()),
        ..VacuumRequest::default()
    };
    let err = f.block_on(vacuum(&table, &request)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(f.dir.join("old-0000.parquet").exists());
    assert!(!f.dir.join("_delta_log/00000000000000000001.json").exists());
    assert_eq!(env.pool.reserved(), 0);
}
