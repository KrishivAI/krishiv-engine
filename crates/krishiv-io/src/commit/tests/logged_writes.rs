// SPDX-License-Identifier: Apache-2.0
//! Logged writes that fail, race or replay: a killed writer, overwrites that sweep unlogged and
//! hidden files, concurrent appends, idempotency keys and failures after the commit point.

use super::*;

/// A writer killed between its data files and its commit (append or
/// overwrite) leaves the committed state exactly as it was: the log has no
/// entry, so readers never see its files, and the old files of an overwrite
/// are still there.
#[test]
fn a_logged_write_killed_before_its_commit_leaves_the_old_state_visible() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    let committed = env.visible("t");
    assert_eq!(committed.len(), 1);
    env.write_logged("t", SaveMode::Append, "job-2", 3, false);
    env.write_logged("t", SaveMode::Overwrite, "job-3", 2, false);
    assert_eq!(env.visible("t"), committed);
    // The killed writers' files are on the store, but outside the log.
    let on_store = env.names("t");
    assert!(on_store.iter().any(|n| n.contains("job-2")), "{on_store:?}");
    assert!(on_store.iter().any(|n| n.contains("job-1")), "{on_store:?}");
    // The next write commits normally on top of the committed version.
    env.write_logged("t", SaveMode::Append, "job-4", 1, true);
    assert_eq!(env.visible("t").len(), 2);
}

/// PY-054: a killed overwrite's complete files and the old `_SUCCESS` do not survive the next
/// overwrite; a file younger than the grace period (a concurrent write's) does.
#[test]
fn a_logged_overwrite_sweeps_unlogged_files_of_a_killed_write_and_the_old_marker() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    env.write_logged("t", SaveMode::Overwrite, "job-2", 3, false);
    let w = env
        .begin("t", SaveMode::Overwrite, "job-3")
        .unwrap()
        .unwrap();
    let w = env.rt.block_on(w.logged(&env.io)).unwrap();
    // The marker of job-1 is gone before job-3 writes anything.
    assert!(!env.names("t").iter().any(|n| n.ends_with("_SUCCESS")));
    drop(w);
    // With a one-hour grace the killed write's file stays; with none, the commit sweeps it.
    let young = env
        .begin("t", SaveMode::Overwrite, "job-4")
        .unwrap()
        .unwrap();
    let young = env.rt.block_on(young.logged(&env.io)).unwrap();
    assert!(young.log.as_ref().unwrap().stale.is_empty());
    let old = env
        .begin("t", SaveMode::Overwrite, "job-5")
        .unwrap()
        .unwrap();
    let old = env
        .rt
        .block_on(old.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    let stale = &old.log.as_ref().unwrap().stale;
    assert!(
        stale.iter().any(|s| s.path.as_ref().contains("job-2")),
        "{stale:?}"
    );
}

/// Writes `batch`, partitioned by its last columns `partitions`, through `w` and commits it.
fn commit_partitioned(env: &Env, w: DirectoryWrite, batch: &RecordBatch, partitions: &[&str]) {
    let o = FormatOptions::defaults(ParquetFormat.options());
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let columns = batch.num_columns();
    env.rt.block_on(async {
        let pool: Arc<dyn krishiv_memory::MemoryPool> =
            krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
        let id = pool.register("write", None);
        let mut options = w.write_options(0);
        options.partition_by = (columns - partitions.len()..columns).collect();
        options.partition_names = partitions.iter().map(|&p| p.to_owned()).collect();
        let mut writer = FileWriter::new(
            &env.io,
            Arc::clone(&format),
            &batch.schema(),
            o.clone(),
            options,
            krishiv_memory::Reservation::new(pool, id),
        )
        .unwrap();
        writer.write(batch).await.unwrap();
        let files = writer.finish().await.unwrap();
        w.commit(&env.io, format.as_ref(), batch.schema(), &o, files)
            .await
            .unwrap();
    });
}

/// A logged dynamic overwrite sweeps an old unlogged file only in a partition it writes: Spark 4.2.0
/// keeps the files of every other partition (and of the root), logged or not.
#[test]
fn a_logged_dynamic_overwrite_keeps_unlogged_files_of_partitions_it_does_not_write() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 2, true);
    for f in ["t/p=p1/x.parquet", "t/p=p2/y.parquet", "t/z.parquet"] {
        env.put(f);
    }
    let w = env
        .begin_dynamic("t", SaveMode::Overwrite, "job-2", true)
        .unwrap()
        .unwrap()
        .partitioned(true);
    let w = env
        .rt
        .block_on(w.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    commit_partitioned(&env, w, &part_batch(&[7], &["p2"]), &["p"]);
    let names = env.names("t");
    assert!(names.contains(&"t/p=p1/x.parquet".to_owned()), "{names:?}");
    assert!(names.contains(&"t/z.parquet".to_owned()), "{names:?}");
    assert!(!names.contains(&"t/p=p2/y.parquet".to_owned()), "{names:?}");
    assert!(
        names
            .iter()
            .any(|n| n.starts_with("t/p=p2/part-") && n.contains("job-2")),
        "{names:?}"
    );
    // The appended root file stays in the log next to the new partition file.
    assert_eq!(env.visible("t").len(), 2);
}

/// With two partition columns only the leaf directory written is swept: its siblings and the
/// directory above it keep their old unlogged files.
#[test]
fn a_logged_dynamic_overwrite_sweeps_only_the_leaf_partitions_it_writes() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 2, true);
    let kept = [
        "t/a=1/b=3/sibling.parquet",
        "t/a=1/above.parquet",
        "t/a=2/b=2/other.parquet",
    ];
    for f in kept {
        env.put(f);
    }
    env.put("t/a=1/b=2/old.parquet");
    let w = env
        .begin_dynamic("t", SaveMode::Overwrite, "job-2", true)
        .unwrap()
        .unwrap()
        .partitioned(true);
    let w = env
        .rt
        .block_on(w.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    let ints = |v: i32| Arc::new(Int32Array::from(vec![v])) as arrow_array::ArrayRef;
    let batch =
        RecordBatch::try_from_iter([("id", ints(7)), ("a", ints(1)), ("b", ints(2))]).unwrap();
    commit_partitioned(&env, w, &batch, &["a", "b"]);
    let names = env.names("t");
    for f in kept {
        assert!(names.contains(&f.to_owned()), "{f}: {names:?}");
    }
    assert!(
        !names.contains(&"t/a=1/b=2/old.parquet".to_owned()),
        "{names:?}"
    );
    assert!(
        names
            .iter()
            .any(|n| n.starts_with("t/a=1/b=2/part-") && n.contains("job-2")),
        "{names:?}"
    );
}

/// QA2-24: a static overwrite empties the directory as Spark's does: checksum files, `_` markers, Parquet summaries and hidden
/// directories of the old output go with it, the commit log stays, and a dynamic overwrite keeps them.
#[test]
fn a_static_logged_overwrite_removes_the_hidden_files_of_the_old_output() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    for f in [
        "t/.part-old.parquet.crc",
        "t/_old_marker",
        "t/.old_dir/x.txt",
        "t/_metadata",
        "t/_common_metadata",
    ] {
        env.put(f);
    }
    env.write_logged("t", SaveMode::Overwrite, "job-2", 2, true);
    let names = env.names("t");
    assert!(
        !names.iter().any(|n| n.contains("crc")
            || n.contains("_old_marker")
            || n.contains(".old_dir")
            || n.contains("_metadata")),
        "{names:?}"
    );
    assert!(
        names.iter().any(|n| n.contains("_krishiv_log")),
        "{names:?}"
    );
    assert_eq!(env.visible("t").len(), 1);
}

/// A concurrent overwrite replaces only the files its base snapshot shows: the task files of an append that
/// has not committed yet are never in it, so they survive (and the append can still commit).
#[test]
fn a_logged_overwrite_leaves_the_uncommitted_files_of_a_concurrent_append() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    // The append has written its files and not committed.
    let w = env.begin("t", SaveMode::Append, "job-2").unwrap().unwrap();
    let w = env.rt.block_on(w.logged(&env.io)).unwrap();
    let pending = env.names("t");
    drop(w);
    env.write_logged("t", SaveMode::Append, "job-2", 3, false);
    // The overwrite lists everything, the pending files included, and commits first.
    env.write_logged("t", SaveMode::Overwrite, "job-3", 2, true);
    let on_store = env.names("t");
    assert!(
        on_store.iter().any(|n| n.contains("job-2")),
        "{on_store:?} (before: {pending:?})"
    );
    assert!(
        !on_store.iter().any(|n| n.contains("job-1")),
        "{on_store:?}"
    );
    assert_eq!(env.visible("t").len(), 1);
}

/// An append that wrote its files long ago and has not committed, then an overwrite that sweeps
/// unlogged files (grace zero here for one hour there): the append must not publish files that are
/// gone. Its commit is refused (`KRISHIV_CONCURRENT_COMMIT`) or the files are still on the store.
#[test]
fn an_append_whose_files_an_overwrite_swept_never_publishes_missing_files() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    let o = FormatOptions::defaults(ParquetFormat.options());
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let write_files = |w: &DirectoryWrite, rows: i32| {
        env.rt.block_on(async {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
            let id = pool.register("write", None);
            let mut writer = FileWriter::new(
                &env.io,
                Arc::clone(&format),
                &schema(),
                o.clone(),
                w.write_options(0),
                krishiv_memory::Reservation::new(pool, id),
            )
            .unwrap();
            writer.write(&batch(rows)).await.unwrap();
            writer.finish().await.unwrap()
        })
    };
    // The append writes its files and waits.
    let append = env.begin("t", SaveMode::Append, "job-2").unwrap().unwrap();
    let append = env.rt.block_on(append.logged(&env.io)).unwrap();
    let append_files = write_files(&append, 3);
    // The overwrite starts later, sweeps every unlogged file (its grace is zero) and commits.
    let over = env
        .begin("t", SaveMode::Overwrite, "job-3")
        .unwrap()
        .unwrap();
    let over = env
        .rt
        .block_on(over.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    let over_files = write_files(&over, 2);
    env.rt
        .block_on(over.commit(&env.io, format.as_ref(), schema(), &o, over_files))
        .unwrap();
    assert!(
        !env.names("t")
            .iter()
            .any(|n| n.contains("job-2") && !n.ends_with(".writer")),
        "the overwrite swept the append's files"
    );
    // Now the append commits.
    let committed =
        env.rt
            .block_on(append.commit(&env.io, format.as_ref(), schema(), &o, append_files));
    let err = committed.expect_err("the append's files were swept, so its commit is refused");
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivConcurrentCommit,
        "{err}"
    );
}

/// An overwrite listed an old uncommitted append's files as stale; the append then commits first.
/// The overwrite re-reads the log before deleting and keeps every file the log lists.
#[test]
fn an_overwrite_keeps_a_stale_file_an_append_committed_meanwhile() {
    let env = Env::memory();
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    let o = FormatOptions::defaults(ParquetFormat.options());
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let write_files = |w: &DirectoryWrite, rows: i32| {
        env.rt.block_on(async {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
            let id = pool.register("write", None);
            let mut writer = FileWriter::new(
                &env.io,
                Arc::clone(&format),
                &schema(),
                o.clone(),
                w.write_options(0),
                krishiv_memory::Reservation::new(pool, id),
            )
            .unwrap();
            writer.write(&batch(rows)).await.unwrap();
            writer.finish().await.unwrap()
        })
    };
    let append = env.begin("t", SaveMode::Append, "job-2").unwrap().unwrap();
    let append = env.rt.block_on(append.logged(&env.io)).unwrap();
    let append_files = write_files(&append, 3);
    let over = env
        .begin("t", SaveMode::Overwrite, "job-3")
        .unwrap()
        .unwrap();
    let over = env
        .rt
        .block_on(over.with_grace(chrono::Duration::zero()).logged(&env.io))
        .unwrap();
    let over_files = write_files(&over, 2);
    // The append commits between the overwrite's sweep listing and its commit.
    env.rt
        .block_on(append.commit(&env.io, format.as_ref(), schema(), &o, append_files))
        .unwrap();
    // The overwrite started before the append's entry, so its own commit is refused and sweeps
    // nothing; the append's file stays committed and on the store. (The window after publication,
    // where the re-read before the deletes matters, needs a fault hook between entry and deletes.)
    let refused = env
        .rt
        .block_on(over.commit(&env.io, format.as_ref(), schema(), &o, over_files))
        .expect_err("the overwrite conflicts with the append's entry");
    assert_eq!(refused.error_class(), ErrorClass::KrishivConcurrentCommit);
    let visible = env.visible("t");
    let on_store = env.names("t");
    let appended: Vec<_> = visible.iter().filter(|f| f.contains("job-2")).collect();
    assert!(
        !appended.is_empty(),
        "the append's file is in the log: {visible:?}"
    );
    for f in appended {
        assert!(
            on_store.iter().any(|n| n.ends_with(f.as_str())),
            "{f} is in the log but gone: {on_store:?}"
        );
    }
}

/// A statement that committed before is not applied twice: the second attempt's files are
/// orphans and are deleted, the winner's data stays, and the success marker is back.
#[test]
fn a_replayed_idempotency_key_deletes_the_attempts_files_and_keeps_the_marker() {
    let env = Env::memory();
    let o = FormatOptions::defaults(ParquetFormat.options());
    let format: Arc<dyn FileFormat> = Arc::new(ParquetFormat);
    let attempt = |uuid: &str, rows: i32| {
        let w = env
            .begin("t", SaveMode::Overwrite, uuid)
            .unwrap()
            .unwrap()
            .with_idempotency_key(Some("stmt-1".to_owned()));
        let w = env.rt.block_on(w.logged(&env.io)).unwrap();
        env.rt.block_on(async {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
            let id = pool.register("write", None);
            let mut writer = FileWriter::new(
                &env.io,
                Arc::clone(&format),
                &schema(),
                o.clone(),
                w.write_options(0),
                krishiv_memory::Reservation::new(pool, id),
            )
            .unwrap();
            writer.write(&batch(rows)).await.unwrap();
            let files = writer.finish().await.unwrap();
            w.commit(&env.io, format.as_ref(), schema(), &o, files)
                .await
                .unwrap()
        })
    };
    let first = attempt("job-1", 4);
    assert!(!first.is_empty(), "the first attempt commits its files");
    let visible = env.visible("t");
    let second = attempt("job-2", 2);
    assert!(
        second.is_empty(),
        "a replayed key commits nothing: {second:?}"
    );
    assert_eq!(env.visible("t"), visible, "the winner's data is unchanged");
    let on_store = env.names("t");
    assert!(
        !on_store.iter().any(|n| n.contains("job-2")),
        "the replayed attempt's files are deleted: {on_store:?}"
    );
    assert!(
        on_store.iter().any(|n| n.ends_with("_SUCCESS")),
        "the success marker is restored: {on_store:?}"
    );
}

/// Adoption uses the reads' hidden-name rule: a copy in progress is not data.
#[test]
fn adoption_skips_copy_in_progress_files() {
    let env = Env::memory();
    env.put("t/part-00000.parquet._COPYING_");
    env.put("t/_hidden");
    env.put("t/part-00001.parquet");
    env.write_logged("t", SaveMode::Append, "job-1", 1, true);
    let visible = env.visible("t");
    assert!(
        visible.contains(&"part-00001.parquet".to_owned()),
        "{visible:?}"
    );
    assert!(
        !visible
            .iter()
            .any(|n| n.contains("_COPYING_") || n.contains("_hidden")),
        "{visible:?}"
    );
}

/// Once a logged write's entry is published its rows are visible: a failed deletion of the files
/// it replaced is maintenance, so the write still succeeds and the next write sees the new state.
#[test]
fn a_logged_overwrite_succeeds_when_the_deletion_of_replaced_files_fails() {
    let inner = Arc::new(InMemory::new());
    let fault = crate::io::FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let env = Env::new(Arc::clone(&fault) as Arc<dyn ObjectStore>, STORE);
    env.write_logged("t", SaveMode::Append, "job-1", 4, true);
    let old = env.visible("t");
    fault.fail_next_deletes(1000);
    env.write_logged("t", SaveMode::Overwrite, "job-2", 2, true);
    fault.fail_next_deletes(0);
    let now = env.visible("t");
    assert_eq!(now.len(), 1);
    assert_ne!(now, old);
    // The replaced file is still on the store, outside the log.
    assert!(env.names("t").iter().any(|n| n.contains("job-1")));
}

#[test]
fn a_step_after_the_commit_point_fails_the_write_only_without_a_log() {
    let failure = || -> crate::error::Result<()> {
        Err(krishiv_common::error::PathNotFound {
            path: "x".to_owned(),
        }
        .into())
    };
    crate::commit::after_publish(true, "step", failure()).unwrap();
    crate::commit::after_publish(false, "step", failure()).unwrap_err();
    crate::commit::after_publish(false, "step", Ok(())).unwrap();
}
