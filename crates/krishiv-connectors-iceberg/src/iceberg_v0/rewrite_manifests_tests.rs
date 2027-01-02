// SPDX-License-Identifier: Apache-2.0
//! Tests of `rewrite_manifests` (`maintenance/rewrite_manifests.rs`, PR-36e §4.2): the design's
//! recorded rows (`6, 1`, then `0, 0`), the argument texts, clustering, v3 row ids, the
//! `replace` snapshot, concurrent commits and the memory charge.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, Literal, ManifestContentType,
    ManifestFile, ManifestStatus, Operation, PrimitiveLiteral, Struct, TableMetadata, Transform,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::commit::{CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::cow_tests::{append, create};
use super::maintenance::rewrite_manifests::{
    ManifestsRewritten, RewriteManifestsArgs, cluster, entry_bytes, rewrite_manifests, roll_entries,
};
use super::manifest_read::MetadataReader;
use super::merge::{CopiedEntry, read_copies};
use super::overwrite_tests::create_with;
use super::provider_tests::{Env, env, env_on, ixn_schema};
use super::scan::read_manifest_files;
use super::sink_tests::{Catalog, expected, range, read_back};

const MAX: u64 = 1 << 30;

pub(super) fn clock() -> TestClock {
    TestClock {
        // Wall time: the appends before a rewrite stamp their snapshots with it, and a snapshot
        // older than the last one by over a minute is refused.
        now: AtomicI64::new(
            i64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis(),
            )
            .unwrap(),
        ),
        waits: Mutex::new(Vec::new()),
        max_jitter: AtomicBool::new(false),
    }
}

/// A table of `version` with `n` appends of ten rows each (one manifest per append: merging
/// waits for 100 manifests by default).
fn appended(
    env: &Env,
    version: u8,
    partitioned: bool,
    n: i64,
    props: &[(&str, &str)],
) -> Arc<Catalog> {
    let t = create(env, version, partitioned, props);
    let catalog = Catalog::new(&t);
    for i in 0..n {
        append(env, &catalog, range(i * 10, i * 10 + 10));
    }
    catalog
}

fn run(
    env: &Env,
    table: &dyn CommitTable,
    args: &RewriteManifestsArgs,
    memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
) -> Result<ManifestsRewritten, KrishivError> {
    env.rt.block_on(rewrite_manifests(
        table,
        MetadataReader::plain(&env.reg.file_io(), MAX),
        &clock(),
        args,
        memory,
    ))
}

fn manifests(env: &Env, m: &TableMetadata) -> Vec<ManifestFile> {
    let s = m.current_snapshot().unwrap();
    env.rt
        .block_on(read_manifest_files(
            &env.reg.file_io(),
            s.manifest_list(),
            m.format_version() as u8,
            MAX,
        ))
        .unwrap()
}

/// The `.avro` files under the table's metadata directory.
fn avro_files(m: &TableMetadata) -> usize {
    let dir = format!("{}/metadata", m.location());
    let dir = dir.strip_prefix("file://").unwrap_or(&dir).to_owned();
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "avro")
        })
        .count()
}

/// The design's recorded rows (§8): six appends rewrite into one manifest, `6, 1`; a second call
/// has one manifest under the target, `0, 0`, and sends no request.
#[test]
fn six_manifests_become_one_then_nothing_is_left_to_do() {
    let env = env();
    let catalog = appended(&env, 2, false, 6, &[]);
    let before = catalog.metadata();
    assert_eq!(manifests(&env, &before).len(), 6);
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(
        done,
        ManifestsRewritten {
            rewritten: 6,
            added: 1
        }
    );
    let after = catalog.metadata();
    let s = after.current_snapshot().unwrap();
    assert_eq!(s.summary().operation, Operation::Replace);
    assert_eq!(s.parent_snapshot_id(), before.current_snapshot_id());
    let p = &s.summary().additional_properties;
    assert_eq!(p["manifests-created"], "1");
    assert_eq!(p["manifests-kept"], "0");
    assert_eq!(p["manifests-replaced"], "6");
    assert_eq!(p["entries-processed"], "0");
    assert_eq!(p["changed-partition-count"], "0");
    let prev = &before
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties;
    for k in ["total-records", "total-data-files", "total-files-size"] {
        assert_eq!(p[k], prev[k], "{k}");
    }
    let list = manifests(&env, &after);
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].existing_files_count, Some(6));
    assert_eq!(list[0].added_files_count, Some(0));
    // Java's `minDataSequenceNumber`: the oldest entry's (the first append's 1), never the
    // rewrite snapshot's own sequence number (golden `rewrite_v3`).
    assert_eq!(list[0].min_sequence_number, 1);
    assert_eq!(list[0].sequence_number, 7);
    assert_eq!(read_back(&env, &catalog), expected(0..60));

    let snapshots = after.snapshots().count();
    let again = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(again, ManifestsRewritten::default());
    assert_eq!(catalog.metadata().snapshots().count(), snapshots);
}

/// The rewritten entries keep their snapshot ids and sequence numbers.
#[test]
fn entries_keep_their_snapshot_ids_and_sequence_numbers() {
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[]);
    let meta = catalog.metadata();
    let io = env.reg.file_io();
    let key = |m: &TableMetadata| {
        let mut v: Vec<(String, i64, Option<i64>, Option<i64>)> = manifests(&env, m)
            .iter()
            .flat_map(|mf| {
                env.rt
                    .block_on(read_copies(&io, m, mf, m.format_version(), MAX))
                    .unwrap()
            })
            .map(|c| {
                (
                    c.file.file_path().to_owned(),
                    c.snapshot_id,
                    c.data_sequence_number,
                    c.file_sequence_number,
                )
            })
            .collect();
        v.sort();
        v
    };
    let before = key(&meta);
    run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(key(&catalog.metadata()), before);
}

/// v3: the data files keep their `first_row_id`, and the new manifest gets one from the list.
#[test]
fn v3_row_ids_are_kept() {
    let env = env();
    let catalog = appended(&env, 3, false, 4, &[]);
    let io = env.reg.file_io();
    let ids = |m: &TableMetadata| {
        let mut v: Vec<(String, Option<i64>)> = manifests(&env, m)
            .iter()
            .flat_map(|mf| {
                env.rt
                    .block_on(read_copies(&io, m, mf, m.format_version(), MAX))
                    .unwrap()
            })
            .map(|c| (c.file.file_path().to_owned(), c.file.first_row_id()))
            .collect();
        v.sort();
        v
    };
    let before = ids(&catalog.metadata());
    assert!(before.iter().all(|(_, id)| id.is_some()));
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(done.rewritten, 4);
    let after = catalog.metadata();
    assert_eq!(ids(&after), before);
    let list = manifests(&env, &after);
    assert!(list.iter().all(|m| m.first_row_id.is_some()));
    assert_eq!(read_back(&env, &catalog), expected(0..40));
}

/// A v1 table (no snapshot-id inheritance, Java's `shouldStageManifests`): the new manifests
/// are written under the rewrite's snapshot id and every entry keeps its own adding snapshot
/// id, so nothing needs staging; the table reads the same rows.
#[test]
fn v1_entries_keep_their_snapshot_ids() {
    let env = env();
    let catalog = appended(&env, 1, true, 3, &[]);
    let io = env.reg.file_io();
    let ids = |m: &TableMetadata| {
        let mut v: Vec<(String, i64)> = manifests(&env, m)
            .iter()
            .flat_map(|mf| {
                env.rt
                    .block_on(read_copies(&io, m, mf, m.format_version(), MAX))
                    .unwrap()
            })
            .map(|c| (c.file.file_path().to_owned(), c.snapshot_id))
            .collect();
        v.sort();
        v
    };
    let before = ids(&catalog.metadata());
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!((done.rewritten, done.added), (3, 1));
    let after = catalog.metadata();
    assert_eq!(ids(&after), before);
    let new_id = after.current_snapshot().unwrap().snapshot_id();
    assert!(
        manifests(&env, &after)
            .iter()
            .all(|m| m.added_snapshot_id == new_id)
    );
    assert_eq!(read_back(&env, &catalog), expected(0..30));
}

/// A table without a snapshot: `0, 0`, no request.
#[test]
fn a_table_without_a_snapshot_rewrites_nothing() {
    let env = env();
    let catalog = appended(&env, 2, false, 0, &[]);
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(done, ManifestsRewritten::default());
    assert_eq!(catalog.metadata().snapshots().count(), 0);
}

/// Java's argument texts.
#[test]
fn bad_arguments_carry_javas_texts() {
    let env = env();
    let catalog = appended(&env, 2, true, 2, &[]);
    let cases = [
        (
            RewriteManifestsArgs {
                spec_id: Some(7),
                sort_by: None,
            },
            "Invalid spec id 7".to_owned(),
        ),
        (
            RewriteManifestsArgs {
                spec_id: None,
                sort_by: Some(Vec::new()),
            },
            "sort_by must not be empty when provided".to_owned(),
        ),
        (
            RewriteManifestsArgs {
                spec_id: None,
                sort_by: Some(vec!["x".to_owned(), "nope".to_owned()]),
            },
            format!(
                "Cannot set manifest sorting because specified field(s) [nope] were not found in \
                 current partition spec [\n  1000: x: identity({})\n]. Spec ID 0",
                catalog
                    .metadata()
                    .current_schema()
                    .field_by_name("x")
                    .unwrap()
                    .id
            ),
        ),
    ];
    for (args, text) in cases {
        let e = run(&env, &*catalog, &args, None).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivIcebergProcedureArgument);
        assert!(e.to_string().contains(&text), "{e}\nwanted: {text}");
    }
}

/// A partitioned table with a small target: several manifests, each partition value in one of
/// them, every row still read.
#[test]
fn a_small_target_clusters_partitions_into_several_manifests() {
    let env = env();
    let catalog = appended(
        &env,
        2,
        true,
        8,
        &[("commit.manifest.target-size-bytes", "4000")],
    );
    let before = manifests(&env, &catalog.metadata());
    let total: i64 = before.iter().map(|m| m.manifest_length).sum();
    let target = usize::try_from((total + 3999) / 4000).unwrap();
    assert!(target > 1, "{total}");
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(done.rewritten, before.len());
    assert!(done.added > 1 && done.added <= target, "{done:?} {target}");
    let meta = catalog.metadata();
    let io = env.reg.file_io();
    // Each partition value appears in one manifest only.
    let mut owner: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for mf in manifests(&env, &meta) {
        for c in env
            .rt
            .block_on(read_copies(&io, &meta, &mf, meta.format_version(), MAX))
            .unwrap()
        {
            let k = format!("{:?}", c.file.partition());
            let prev = owner.insert(k.clone(), mf.manifest_path.clone());
            assert!(prev.is_none_or(|p| p == mf.manifest_path), "{k} split");
        }
    }
    assert_eq!(read_back(&env, &catalog), expected(0..80));
}

/// `cluster` never splits equal keys and makes at most `target` groups.
#[test]
fn cluster_keeps_equal_keys_together() {
    let env = env();
    let catalog = appended(&env, 2, true, 3, &[]);
    let meta = catalog.metadata();
    let io = env.reg.file_io();
    let entries: Vec<_> = manifests(&env, &meta)
        .iter()
        .flat_map(|mf| {
            env.rt
                .block_on(read_copies(&io, &meta, mf, meta.format_version(), MAX))
                .unwrap()
        })
        .collect();
    let n = entries.len();
    for target in 1..=n + 2 {
        let groups = cluster(entries.clone(), &[0], target);
        assert!(groups.len() <= target.max(1));
        assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), n);
        let mut seen = std::collections::HashSet::new();
        for g in &groups {
            let keys: std::collections::HashSet<String> = g
                .iter()
                .map(|c| format!("{:?}", c.file.partition()))
                .collect();
            for k in keys {
                assert!(seen.insert(k), "a key in two groups at target {target}");
            }
        }
    }
    // A target far above the entry count allocates for the entries only.
    let groups = cluster(entries.clone(), &[0], 1_000_000_000);
    assert!(groups.len() <= n);
    assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), n);
    // Unpartitioned order: even groups in manifest order.
    let groups = cluster(entries, &[], 2);
    assert_eq!(groups.len(), 2.min(n));
}

/// A spec the call names: only its manifests are rewritten.
#[test]
fn spec_id_selects_the_manifests() {
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[]);
    let done = run(
        &env,
        &*catalog,
        &RewriteManifestsArgs {
            spec_id: Some(0),
            sort_by: None,
        },
        None,
    )
    .unwrap();
    assert_eq!(done.rewritten, 3);
}

/// A commit table that runs `foreign` against the table before the first request, then
/// answers that request with a conflict.
struct ForeignFirst<F: Fn() + Send + Sync> {
    inner: Arc<Catalog>,
    foreign: F,
    done: AtomicBool,
}

#[async_trait]
impl<F: Fn() + Send + Sync> CommitTable for ForeignFirst<F> {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        if !self.done.swap(true, Ordering::SeqCst) {
            // On a thread of its own: the foreign writer blocks on its own runtime.
            std::thread::scope(|t| {
                t.spawn(|| (self.foreign)());
            });
            return CommitOutcome::Conflict {
                stale: false,
                class: None,
            };
        }
        self.inner.commit(r, u).await
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        self.inner.load(all).await
    }

    async fn load_located(
        &self,
        all: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        self.inner.load_located(all).await
    }
}

/// §6.2 row 3: a concurrent append is kept; the rewrite commits on the rebase.
#[test]
fn a_concurrent_append_is_kept() {
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[]);
    let foreign = {
        let catalog = Arc::clone(&catalog);
        let env2 = super::provider_tests::env();
        move || append(&env2, &catalog, range(100, 110))
    };
    let table = ForeignFirst {
        inner: Arc::clone(&catalog),
        foreign,
        done: AtomicBool::new(false),
    };
    let done = run(&env, &table, &RewriteManifestsArgs::default(), None).unwrap();
    assert_eq!(done.rewritten, 3);
    let meta = catalog.metadata();
    let list = manifests(&env, &meta);
    assert_eq!(list.len(), 2, "the rewritten manifest and the foreign one");
    let p = &meta
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties;
    assert_eq!(p["manifests-kept"], "1");
    assert_eq!(p["total-records"], "40");
    let mut want = expected(0..30);
    want.extend(expected(100..110));
    want.sort();
    let mut got = read_back(&env, &catalog);
    got.sort();
    assert_eq!(got, want);
}

/// §6.2 row 3: a concurrent rewrite removed the inputs: Java's text as
/// `KRISHIV_ICEBERG_COMMIT_CONFLICT`, and this call's manifests are deleted.
#[test]
fn a_concurrent_rewrite_conflicts_and_cleans_up() {
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[]);
    let files_before = avro_files(&catalog.metadata());
    let foreign = {
        let catalog = Arc::clone(&catalog);
        move || {
            let env2 = super::provider_tests::env();
            run(&env2, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
        }
    };
    let table = ForeignFirst {
        inner: Arc::clone(&catalog),
        foreign,
        done: AtomicBool::new(false),
    };
    let e = run(&env, &table, &RewriteManifestsArgs::default(), None).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert!(
        e.to_string()
            .contains("could not be found in the latest snapshot"),
        "{e}"
    );
    // The foreign rewrite added one manifest and one list; this call left nothing.
    assert_eq!(avro_files(&catalog.metadata()), files_before + 2);
    assert_eq!(read_back(&env, &catalog), expected(0..30));
}

/// The held entries are charged: a small pool refuses before anything is committed or left.
#[test]
fn entries_past_the_pool_are_refused() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[]);
    let files_before = avro_files(&catalog.metadata());
    let snapshots = catalog.metadata().snapshots().count();
    let small: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(64),
        ..MemoryConfig::default()
    });
    let e = run(
        &env,
        &*catalog,
        &RewriteManifestsArgs::default(),
        Some(&small),
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    assert_eq!(catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(avro_files(&catalog.metadata()), files_before);
    assert_eq!(small.reserved(), 0);
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    run(
        &env,
        &*catalog,
        &RewriteManifestsArgs::default(),
        Some(&pool),
    )
    .unwrap();
    assert_eq!(pool.reserved(), 0);
}

/// Delete manifests are rewritten apart from data manifests.
#[test]
fn delete_manifests_are_rewritten_apart() {
    use super::cow_tests::{Dml, live};
    use krishiv_exec::planner::RowLevelOperation;
    let env = env();
    let catalog = appended(&env, 2, false, 3, &[("write.delete.mode", "merge-on-read")]);
    for cut in ["id < 2", "id >= 28"] {
        Dml::open(&env, &catalog, RowLevelOperation::Delete)
            .delete(cut)
            .unwrap();
    }
    let before = manifests(&env, &catalog.metadata());
    let deletes = before
        .iter()
        .filter(|m| m.content == ManifestContentType::Deletes)
        .count();
    let data = before.len() - deletes;
    let live_before = live(&env, &catalog.metadata());
    let done = run(&env, &*catalog, &RewriteManifestsArgs::default(), None).unwrap();
    let rewritten = usize::from(data > 1) * data + usize::from(deletes > 1) * deletes;
    assert_eq!(
        done.rewritten, rewritten,
        "{data} data, {deletes} delete manifests"
    );
    let after = manifests(&env, &catalog.metadata());
    assert!(
        after
            .iter()
            .filter(|m| m.content == ManifestContentType::Deletes)
            .count()
            <= deletes.min(1).max(usize::from(deletes == 1))
    );
    let live_after = live(&env, &catalog.metadata());
    let sorted = |(mut a, mut b): (Vec<String>, Vec<String>)| {
        a.sort();
        b.sort();
        (a, b)
    };
    assert_eq!(sorted(live_after), sorted(live_before));
    let mut want = expected(2..28);
    want.sort();
    let mut got = read_back(&env, &catalog);
    got.sort();
    assert_eq!(got, want);
}

/// Every entry of `manifest`, as the rewrite reads it.
fn copies(env: &Env, m: &TableMetadata, manifest: &ManifestFile) -> Vec<CopiedEntry> {
    env.rt
        .block_on(read_copies(
            &env.reg.file_io(),
            m,
            manifest,
            m.format_version(),
            MAX,
        ))
        .unwrap()
}

/// The `int` partition values of `e` at `positions`.
fn int_key(e: &CopiedEntry, positions: &[usize]) -> Vec<Option<i32>> {
    let values: Vec<Option<i32>> = e
        .file
        .partition()
        .iter()
        .map(|l| match l {
            Some(Literal::Primitive(PrimitiveLiteral::Int(v))) => Some(*v),
            None => None,
            other => panic!("an int partition value, got {other:?}"),
        })
        .collect();
    positions.iter().map(|&i| values[i]).collect()
}

/// `sort_by` orders the entries across the new manifests by the named fields, in the order they
/// are named; a key lives in one manifest and no row changes.
#[test]
fn sort_by_orders_the_entries_by_the_named_fields() {
    for (sort_by, positions) in [
        (None, vec![0, 1]),
        (Some(vec!["p1"]), vec![1]),
        (Some(vec!["p1", "p0"]), vec![1, 0]),
    ] {
        let env = env();
        let t = create_with(
            &env,
            ixn_schema(),
            2,
            &[("x", Transform::Identity), ("id", Transform::Bucket(4))],
            &[("commit.manifest.target-size-bytes", "4000")],
        );
        let catalog = Catalog::new(&t);
        for i in 0..8 {
            append(&env, &catalog, range(i * 10, i * 10 + 10));
        }
        let args = RewriteManifestsArgs {
            spec_id: None,
            sort_by: sort_by
                .clone()
                .map(|v| v.into_iter().map(str::to_owned).collect()),
        };
        let done = run(&env, &*catalog, &args, None).unwrap();
        assert_eq!(done.rewritten, 8, "{sort_by:?}");
        assert!(done.added > 1, "{sort_by:?} {done:?}");
        let meta = catalog.metadata();
        let mut keys = Vec::new();
        let mut owner = std::collections::HashMap::new();
        for mf in manifests(&env, &meta) {
            for e in copies(&env, &meta, &mf) {
                let k = int_key(&e, &positions);
                let path = owner
                    .entry(k.clone())
                    .or_insert_with(|| mf.manifest_path.clone());
                assert_eq!(*path, mf.manifest_path, "{sort_by:?}: {k:?} split");
                keys.push(k);
            }
        }
        assert!(keys.is_sorted(), "{sort_by:?}: {keys:?}");
        assert!(owner.len() > 1);
        assert_eq!(read_back(&env, &catalog), expected(0..80), "{sort_by:?}");
    }
}

/// The estimated roll: never for free entries, a multiple of 250, at least one interval.
#[test]
fn roll_entries_is_a_multiple_of_the_interval() {
    assert_eq!(roll_entries(1000, 0.0), usize::MAX);
    assert_eq!(roll_entries(1000, 10.0), 250);
    assert_eq!(roll_entries(1000, 1.0), 1250);
    assert_eq!(roll_entries(1, 1.0), 250);
    assert_eq!(roll_entries(8 << 20, 0.001) % 250, 0);
}

/// A group past the roll point is written as several manifests, each but the last of a group
/// holding exactly the roll's entries, and no entry is lost.
#[test]
fn a_large_group_rolls_to_a_second_manifest() {
    let env = env();
    let t = create_with(
        &env,
        ixn_schema(),
        2,
        &[("x", Transform::Identity), ("id", Transform::Identity)],
        &[],
    );
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 780));
    append(&env, &catalog, range(780, 783));
    let meta = catalog.metadata();
    let total: i64 = manifests(&env, &meta)
        .iter()
        .map(|m| m.manifest_length)
        .sum();
    // Three `x` values of 261 entries each: groups of one key, over the 250-entry roll.
    let location = catalog.location();
    let built = meta
        .into_builder(Some(location.clone()))
        .set_properties(
            [(
                "commit.manifest.target-size-bytes".to_owned(),
                (total / 9).to_string(),
            )]
            .into(),
        )
        .unwrap()
        .build()
        .unwrap();
    let catalog = Catalog::with_metadata(built.metadata, location);
    let args = RewriteManifestsArgs {
        spec_id: None,
        sort_by: Some(vec!["p0".to_owned()]),
    };
    let done = run(&env, &*catalog, &args, None).unwrap();
    assert_eq!(
        done,
        ManifestsRewritten {
            rewritten: 2,
            added: 6
        }
    );
    let counts: Vec<u32> = manifests(&env, &catalog.metadata())
        .iter()
        .map(|m| m.existing_files_count.unwrap())
        .collect();
    assert_eq!(counts, [250, 11, 250, 11, 250, 11]);
    assert_eq!(read_back(&env, &catalog), expected(0..783));
}

/// The charge of a wide entry (200 columns in every metrics map, string bounds) covers the bytes
/// it holds and is at most twice them.
#[test]
fn a_wide_entry_is_charged_what_it_holds() {
    const COLUMNS: i32 = 200;
    let counts = || (0..COLUMNS).map(|c| (c, 7_u64)).collect();
    let bounds = |v: &str| {
        (0..COLUMNS)
            .map(|c| (c, Datum::string(v.repeat(16))))
            .collect()
    };
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("file:///warehouse/db/t/data/0.parquet".to_owned())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(10)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .column_sizes(counts())
        .value_counts(counts())
        .null_value_counts(counts())
        .nan_value_counts(counts())
        .lower_bounds(bounds("a"))
        .upper_bounds(bounds("z"))
        .build()
        .unwrap();
    let e = CopiedEntry {
        status: ManifestStatus::Added,
        file,
        snapshot_id: 1,
        data_sequence_number: Some(1),
        file_sequence_number: Some(1),
        own_sequence_number: None,
    };
    let f = &e.file;
    let count_maps: usize = [
        f.column_sizes(),
        f.value_counts(),
        f.null_value_counts(),
        f.nan_value_counts(),
    ]
    .iter()
    .map(|m| m.capacity() * size_of::<(i32, u64)>())
    .sum();
    let bound_maps: usize = [f.lower_bounds(), f.upper_bounds()]
        .iter()
        .map(|m| m.capacity() * size_of::<(i32, Datum)>() + m.len() * 16)
        .sum();
    let real = size_of::<CopiedEntry>() + f.file_path().len() + count_maps + bound_maps;
    let charged = entry_bytes(&e);
    assert!(
        real <= charged && charged <= 2 * real,
        "holds {real}, charged {charged}"
    );
}

/// A call dropped after a manifest is written deletes it; nothing is committed.
///
/// The rewrite's second manifest write is held (never answered), so the call is stopped before
/// the commit loop takes the manifests, however fast the store is: the local file system's
/// writes can finish before the call polls them, so one poll may otherwise run every write and
/// reach the commit loop (the flake of #1128, #1167 and #1165, `left: 20, right: 16`).
#[test]
fn a_dropped_call_deletes_the_manifests_it_wrote() {
    let held = Arc::new(HoldSuffix {
        inner: object_store::local::LocalFileSystem::new(),
        suffix: "-m1.avro",
        armed: AtomicBool::new(false),
        entered: tokio::sync::Notify::new(),
    });
    let env = env_on(
        Arc::clone(&held) as Arc<dyn object_store::ObjectStore>,
        krishiv_io::IoConfig::default(),
    );
    let catalog = appended(
        &env,
        2,
        true,
        8,
        &[("commit.manifest.target-size-bytes", "4000")],
    );
    let before = avro_files(&catalog.metadata());
    let snapshots = catalog.metadata().snapshots().count();
    let io = env.reg.file_io();
    let clock = clock();
    let args = RewriteManifestsArgs::default();
    // Armed after the appends: their manifests are named `<uuid>-m<n>.avro` too.
    held.armed.store(true, Ordering::SeqCst);
    env.rt.block_on(async {
        let mut call = Box::pin(rewrite_manifests(
            &*catalog,
            MetadataReader::plain(&io, MAX),
            &clock,
            &args,
            None,
        ));
        let reached = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::select! {
                r = &mut call => panic!("the rewrite finished before it was dropped: {r:?}"),
                () = held.entered.notified() => {}
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the rewrite never reached its second manifest"
        );
        assert_eq!(
            avro_files(&catalog.metadata()),
            before + 1,
            "manifest 0 is written"
        );
        drop(call);
        for _ in 0..500 {
            if avro_files(&catalog.metadata()) == before {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    });
    assert_eq!(avro_files(&catalog.metadata()), before);
    assert_eq!(catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(read_back(&env, &catalog), expected(0..80));
}

/// The local file system holding every write of a path ending with `suffix` once `armed`:
/// the write never finishes, and `entered` is notified when one starts.
#[derive(Debug)]
struct HoldSuffix {
    inner: object_store::local::LocalFileSystem,
    suffix: &'static str,
    armed: AtomicBool,
    entered: tokio::sync::Notify,
}

impl HoldSuffix {
    /// Never returns for a held path; returns at once for any other. One armed run is expected
    /// to reach a single held write: the rewrite writes its manifests one after another.
    async fn hold(&self, location: &object_store::path::Path) {
        if self.armed.load(Ordering::SeqCst) && location.as_ref().ends_with(self.suffix) {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

impl std::fmt::Display for HoldSuffix {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HoldSuffix({})", self.suffix)
    }
}

#[async_trait]
impl object_store::ObjectStore for HoldSuffix {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.hold(location).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.hold(location).await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
