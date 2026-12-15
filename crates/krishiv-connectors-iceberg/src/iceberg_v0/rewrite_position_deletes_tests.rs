// SPDX-License-Identifier: Apache-2.0
//! `rewrite_position_delete_files` (`maintenance/rewrite_position_deletes.rs`) over tables with
//! foreign position delete files: the counts and the commit follow the G8 goldens
//! (`tests/fixtures/iceberg-1.12.0/w2a_goldens.json`, `rewrite_position_delete_files`), the v3
//! conversion the G14 and G15 ones (`v3_rewrite_position_delete_files_race`,
//! `v3_position_delete_conversion`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::DataType;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Operation, Struct,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::RowLevelOperation;

use super::commit::CommitTable;
use super::cow_tests::{
    Dml, add_deletes, append, create, dvs_in_one_puffin, get, live, position_delete, summary,
};
use super::maintenance::rewrite_position_deletes::{DeletesRewritten, rewrite_position_deletes};
use super::maintenance_tests::{edit, make_current};
use super::provider_tests::{Env, batch, env, id_field, int64s, strings, write_parquet};
use super::sink::io_clock;
use super::sink_tests::{Catalog, expected, range, read_back};
use super::table::IcebergTable;
use crate::plan::{DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID, DeleteKind, VersionSpec};

fn open(env: &Env, catalog: &Arc<Catalog>) -> IcebergTable {
    env.rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap()
        .with_committer(Arc::clone(catalog) as Arc<dyn CommitTable>)
}

fn run_on(
    env: &Env,
    t: &IcebergTable,
    options: &[(&str, &str)],
) -> Result<DeletesRewritten, KrishivError> {
    let (committer, _, clock) = t.maintenance_parts(io_clock)?;
    let options: BTreeMap<String, String> = options
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let memory: Arc<dyn krishiv_memory::MemoryPool> =
        krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
    env.rt.block_on(rewrite_position_deletes(
        t,
        committer.as_ref(),
        clock.as_ref(),
        &options,
        &memory,
    ))
}

fn run(
    env: &Env,
    catalog: &Arc<Catalog>,
    options: &[(&str, &str)],
) -> Result<DeletesRewritten, KrishivError> {
    run_on(env, &open(env, catalog), options)
}

/// Two data files (rows 0..10 and 10..20), the first with two delete files (its rows 0 and 1),
/// the second with one (row 10); with `gone`, a delete of a data file the table does not have.
fn deleted(env: &Env, gone: bool) -> Arc<Catalog> {
    let t = create(env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(env, &catalog, range(0, 10));
    append(env, &catalog, range(10, 20));
    add_deletes(env, &catalog, |files| {
        assert_eq!(files.len(), 2);
        let mut all = vec![
            position_delete(env, "a0.parquet", &files[0], 0),
            position_delete(env, "a1.parquet", &files[0], 1),
            position_delete(env, "b0.parquet", &files[1], 0),
        ];
        if gone {
            all.push(position_delete(env, "g.parquet", "file:///gone.parquet", 3));
        }
        all
    });
    catalog
}

/// The rows [`deleted`] leaves, whichever of the two files comes first in the listing.
fn rows(env: &Env, catalog: &Arc<Catalog>) -> Vec<String> {
    let rows = read_back(env, catalog);
    assert_eq!(rows.len(), 17);
    rows
}

#[test]
fn the_default_minimum_leaves_few_delete_files_alone() {
    let env = env();
    let catalog = deleted(&env, false);
    let before = catalog.metadata();
    assert_eq!(
        run(&env, &catalog, &[]).unwrap(),
        DeletesRewritten::default()
    );
    assert_eq!(
        catalog.metadata().current_snapshot_id(),
        before.current_snapshot_id()
    );
}

#[test]
fn rewrite_all_writes_one_delete_file_per_data_file_in_a_replace_snapshot() {
    let env = env();
    let catalog = deleted(&env, false);
    let before = rows(&env, &catalog);
    let done = run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
    assert_eq!((done.rewritten, done.added), (3, 2));
    assert!(done.rewritten_bytes > 0 && done.added_bytes > 0, "{done:?}");
    assert_eq!(rows(&env, &catalog), before);
    let m = catalog.metadata();
    let (op, s) = summary(&m);
    assert_eq!(op, Operation::Replace);
    for (key, want) in [
        ("added-delete-files", "2"),
        ("added-position-delete-files", "2"),
        ("added-position-deletes", "3"),
        ("removed-delete-files", "3"),
        ("removed-position-delete-files", "3"),
        ("removed-position-deletes", "3"),
    ] {
        assert_eq!(get(&s, key), Some(want), "{key}");
    }
    // No `total-*`: the fixture's delete snapshot has none, and a total its parent lacks is left
    // out (Java's `updateTotal`), so the live files are counted instead.
    assert_eq!(get(&s, "total-delete-files"), None);
    let (data, names) = live(&env, &m);
    assert_eq!((data.len(), names.len()), (2, 2));
    assert!(names.iter().all(|n| n.ends_with("-deletes.parquet")));
}

/// The golden `dangling_rewrite_all`: the positions of a data file that left the table go.
#[test]
fn positions_of_a_data_file_that_is_gone_are_dropped() {
    let env = env();
    let catalog = deleted(&env, true);
    let before = rows(&env, &catalog);
    let done = run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
    assert_eq!((done.rewritten, done.added), (4, 2));
    let s = summary(&catalog.metadata()).1;
    assert_eq!(get(&s, "removed-position-deletes"), Some("4"));
    assert_eq!(get(&s, "added-position-deletes"), Some("3"));
    assert_eq!(rows(&env, &catalog), before);
}

/// The new files carry the replaced files' data sequence number, not the commit's: rows appended
/// between the deletes and the rewrite are read, and a second rewrite keeps the number.
#[test]
fn the_new_files_keep_the_replaced_files_sequence_number() {
    let env = env();
    let catalog = deleted(&env, false);
    let of = |env: &Env| -> Vec<Option<i64>> {
        let t = open(env, &catalog);
        let s = t.snapshot(&crate::plan::VersionSpec::Current).unwrap();
        let (plan, _) = env.rt.block_on(t.plan_files(&s)).unwrap();
        let mut all: Vec<_> = plan
            .delete_files
            .iter()
            .map(|d| d.entry.data_sequence_number)
            .collect();
        all.dedup();
        all
    };
    let before = of(&env);
    assert_eq!(before.len(), 1);
    append(&env, &catalog, range(20, 25));
    for _ in 0..2 {
        run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
        assert_eq!(of(&env), before);
        assert_eq!(read_back(&env, &catalog).len(), 22);
    }
}

/// A delete file that left the table before the commit fails it, and no written file stays.
#[test]
fn a_replaced_file_that_is_gone_conflicts_and_the_new_files_are_deleted() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let without = catalog.state();
    add_deletes(&env, &catalog, |files| {
        vec![position_delete(&env, "a.parquet", &files[0], 0)]
    });
    let opened = open(&env, &catalog);
    catalog.restore(without);
    let e = run_on(&env, &opened, &[("rewrite-all", "true")]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    let left: Vec<String> = walk(env.dir.path())
        .into_iter()
        .filter(|n| n.ends_with("-deletes.parquet"))
        .collect();
    assert_eq!(left, Vec::<String>::new());
    assert_eq!(read_back(&env, &catalog), expected(0..10));
}

fn walk(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p.display().to_string());
        }
    }
    out
}

/// `ceil(3 groups / 2 commits)` is two groups a commit: two `replace` snapshots.
#[test]
fn partial_progress_commits_the_groups_in_batches() {
    let env = env();
    let catalog = deleted(&env, false);
    let before = rows(&env, &catalog);
    let snapshots = catalog.metadata().snapshots().count();
    let done = run(
        &env,
        &catalog,
        &[
            ("rewrite-all", "true"),
            ("max-file-group-input-files", "1"),
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "2"),
        ],
    )
    .unwrap();
    assert_eq!((done.rewritten, done.added), (3, 3));
    assert_eq!(catalog.metadata().snapshots().count(), snapshots + 2);
    assert_eq!(rows(&env, &catalog), before);
}

#[test]
fn options_are_checked_as_java_checks_them() {
    let env = env();
    let catalog = deleted(&env, false);
    for (options, want) in [
        (
            &[("remove-dangling-deletes", "true")][..],
            "Cannot use options [remove-dangling-deletes], they are not supported by the action \
             or the rewriter BIN-PACK",
        ),
        (
            &[("max-concurrent-file-group-rewrites", "0")],
            "Cannot set max-concurrent-file-group-rewrites to 0, the value must be positive.",
        ),
        (
            &[
                ("partial-progress.enabled", "true"),
                ("partial-progress.max-commits", "0"),
            ],
            "Cannot set partial-progress.max-commits to 0, the value must be positive when \
             partial-progress.enabled is true",
        ),
    ] {
        let e = run(&env, &catalog, options).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergProcedureArgument,
            "{e}"
        );
        assert!(e.to_string().contains(want), "{e}");
    }
}

/// The golden `v3_only_dvs_rewrite_all`.
#[test]
fn a_v3_table_with_only_deletion_vectors_is_left_alone() {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    add_deletes(&env, &catalog, |files| {
        dvs_in_one_puffin(&env, "d.puffin", files, &[0, 1])
    });
    let before = catalog.metadata().current_snapshot_id();
    assert_eq!(
        run(&env, &catalog, &[("rewrite-all", "true")]).unwrap(),
        DeletesRewritten::default()
    );
    assert_eq!(catalog.metadata().current_snapshot_id(), before);
}

/// The position delete file `name` of `rows` (data file, position), file-scoped when `scoped`.
fn covering(env: &Env, name: &str, rows: &[(&str, i64)], scoped: bool) -> DataFile {
    let path = env.at(name);
    let b = batch(
        vec![
            id_field("file_path", DataType::Utf8, DELETE_FILE_PATH_ID),
            id_field("pos", DataType::Int64, DELETE_FILE_POS_ID),
        ],
        vec![
            strings(&rows.iter().map(|r| r.0).collect::<Vec<_>>()),
            int64s(&rows.iter().map(|r| r.1).collect::<Vec<_>>()),
        ],
    );
    let size = write_parquet(&path, &b);
    let mut d = DataFileBuilder::default();
    d.content(DataContentType::PositionDeletes)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(size)
        .record_count(rows.len() as u64)
        .partition(Struct::empty())
        .partition_spec_id(0);
    if scoped {
        d.referenced_data_file(Some(rows[0].0.to_owned()));
    }
    d.build().unwrap()
}

/// Upgrades the table to format v3.
fn upgrade(catalog: &Arc<Catalog>) {
    let m = edit(catalog.metadata(), |b| {
        b.upgrade_format_version(FormatVersion::V3).unwrap()
    });
    make_current(catalog, m, "upgraded");
}

/// [`upgraded_of`] 10 rows a data file.
fn upgraded(env: &Env, make: impl FnOnce(&[String]) -> Vec<DataFile>) -> Arc<Catalog> {
    upgraded_of(env, 10, make)
}

/// A v2 table of two data files of `n` rows each with the delete files `make` gives for them,
/// upgraded to v3.
fn upgraded_of(env: &Env, n: i64, make: impl FnOnce(&[String]) -> Vec<DataFile>) -> Arc<Catalog> {
    let catalog = Catalog::new(&create(env, 2, false, &[]));
    append(env, &catalog, range(0, n));
    append(env, &catalog, range(n, 2 * n));
    add_deletes(env, &catalog, make);
    upgrade(&catalog);
    catalog
}

/// The goldens' table (`v3_position_delete_conversion`): one v2 file deleting row 0 of both data
/// files, and after the upgrade a DV of the first, holding that position and another.
fn v2_file_and_dv(env: &Env) -> Arc<Catalog> {
    let catalog = upgraded(env, |files| {
        vec![covering(
            env,
            "v2.parquet",
            &[(&files[0], 0), (&files[1], 0)],
            false,
        )]
    });
    let a = referenced(env, &catalog, "v2.parquet");
    add_deletes(env, &catalog, |_| {
        dvs_in_one_puffin(env, "dv.puffin", &a[..1], &[0, 1])
    });
    assert_eq!(read_back(env, &catalog).len(), 17);
    catalog
}

/// The data files the v2 delete file `name` applies to, in path order.
fn referenced(env: &Env, catalog: &Arc<Catalog>, name: &str) -> Vec<String> {
    let t = open(env, catalog);
    let s = t.snapshot(&VersionSpec::Current).unwrap();
    let (plan, _) = env.rt.block_on(t.plan_files(&s)).unwrap();
    let mut all: Vec<String> = plan
        .tasks
        .iter()
        .filter(|f| {
            f.deletes
                .position_deletes
                .iter()
                .any(|d| d.entry.file.path.ends_with(name))
        })
        .map(|f| f.file.file.path.clone())
        .collect();
    all.sort();
    all
}

/// The live delete files: a DV as its data file's rows deleted, a v2 file as its name. Planning
/// fails when a data file has two DVs, so calling this is the check that none has.
fn live_deletes(env: &Env, catalog: &Arc<Catalog>) -> (Vec<u64>, Vec<String>) {
    let t = open(env, catalog);
    let s = t.snapshot(&VersionSpec::Current).unwrap();
    let (plan, _) = env.rt.block_on(t.plan_files(&s)).unwrap();
    let (mut dvs, mut files) = (Vec::new(), Vec::new());
    for d in &plan.delete_files {
        let f = &d.entry.file;
        if d.kind == DeleteKind::DeletionVector {
            dvs.push(f.record_count);
        } else {
            files.push(f.path.rsplit('/').next().unwrap().to_owned());
        }
    }
    dvs.sort_unstable();
    files.sort();
    (dvs, files)
}

/// The bytes of the live delete file `name`.
fn size_of(env: &Env, name: &str) -> i64 {
    let path = super::sink_tests::local_path(&env.at(name));
    i64::try_from(std::fs::metadata(path).unwrap().len()).unwrap()
}

/// [`run`] with the sizes given as `(min, target, max)` and groups of one file allowed.
fn run_sized(
    env: &Env,
    catalog: &Arc<Catalog>,
    (min, target, max): (i64, i64, i64),
) -> Result<DeletesRewritten, KrishivError> {
    let (min, target, max) = (min.to_string(), target.to_string(), max.to_string());
    run(
        env,
        catalog,
        &[
            ("min-file-size-bytes", min.as_str()),
            ("target-file-size-bytes", target.as_str()),
            ("max-file-size-bytes", max.as_str()),
            ("min-input-files", "1"),
        ],
    )
}

/// The golden `v3_position_delete_conversion.all`: both files become one DV per data file. The
/// bytes of a DV are its blob's.
#[test]
fn v2_deletes_and_a_dv_become_one_dv_per_data_file() {
    let env = env();
    let catalog = v2_file_and_dv(&env);
    let before = read_back(&env, &catalog);
    let dv = size_of(&env, "dv.puffin") - 4; // the test's Puffin file: the magic and one blob
    let done = run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
    assert_eq!((done.rewritten, done.added), (2, 2));
    assert_eq!(done.rewritten_bytes, size_of(&env, "v2.parquet") + dv);
    // The golden's 86 bytes: blobs of 42 (one position) and 44 (two).
    assert_eq!((done.added_bytes, dv), (86, 44));
    assert_eq!(read_back(&env, &catalog), before);
    assert_eq!(live_deletes(&env, &catalog), (vec![1, 2], vec![]));
    let (op, s) = summary(&catalog.metadata());
    assert_eq!(op, Operation::Replace);
    for (key, want) in [
        ("added-delete-files", "2"),
        ("added-dvs", "2"),
        ("added-position-deletes", "3"),
        ("removed-delete-files", "2"),
        ("removed-dvs", "1"),
        ("removed-position-delete-files", "1"),
        ("removed-position-deletes", "4"),
    ] {
        assert_eq!(get(&s, key), Some(want), "{key}");
    }
    // Only DVs are left: nothing more to do.
    let again = run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
    assert_eq!(again, DeletesRewritten::default());
}

/// The goldens `defaults` and `only_the_dv`: no group, no commit.
#[test]
fn too_few_files_or_only_the_dv_selected_is_the_empty_result() {
    let env = env();
    let catalog = v2_file_and_dv(&env);
    let before = catalog.metadata().current_snapshot_id();
    let v2 = size_of(&env, "v2.parquet");
    assert_eq!(
        run(&env, &catalog, &[]).unwrap(),
        DeletesRewritten::default()
    );
    let only_the_dv = run_sized(&env, &catalog, (100, v2, v2 + 1000)).unwrap();
    assert_eq!(only_the_dv, DeletesRewritten::default());
    assert_eq!(catalog.metadata().current_snapshot_id(), before);
}

/// The golden `only_the_v2_file`, where Spark commits a second DV for the first data file and the
/// table cannot be read any more (1 -> 2). Here its DV is left alone: 1 -> 1.
#[test]
fn a_dv_the_sizes_leave_out_stays_the_only_one_of_its_data_file() {
    let env = env();
    let catalog = v2_file_and_dv(&env);
    let before = read_back(&env, &catalog);
    let v2 = size_of(&env, "v2.parquet");
    let done = run_sized(&env, &catalog, (10, v2 / 2, v2 - 1)).unwrap();
    assert_eq!((done.rewritten, done.added), (1, 1));
    assert_eq!((done.rewritten_bytes, done.added_bytes), (v2, 42));
    assert_eq!(live_deletes(&env, &catalog), (vec![1, 2], vec![]));
    assert_eq!(read_back(&env, &catalog), before);
}

/// The goldens `two_v2_files`: with `rewrite-all` 2 -> 2, and with a group per file, where Spark
/// fails on two DVs of one data file, the same: the groups are joined.
#[test]
fn groups_that_share_a_data_file_are_joined() {
    for options in [
        &[("rewrite-all", "true")][..],
        &[("rewrite-all", "true"), ("max-file-group-size-bytes", "1")],
    ] {
        let env = env();
        let catalog = upgraded(&env, |files| {
            let (a, b) = (files[0].as_str(), files[1].as_str());
            vec![
                covering(&env, "v2-0.parquet", &[(a, 0), (b, 0)], false),
                covering(&env, "v2-1.parquet", &[(a, 1), (b, 1)], false),
            ]
        });
        let before = read_back(&env, &catalog);
        assert_eq!(before.len(), 16);
        let done = run(&env, &catalog, options).unwrap();
        assert_eq!((done.rewritten, done.added), (2, 2), "{options:?}");
        assert_eq!(done.added_bytes, 88);
        assert_eq!(live_deletes(&env, &catalog), (vec![2, 2], vec![]));
        assert_eq!(read_back(&env, &catalog), before);
    }
}

/// A data file that gets a DV takes the positions of the delete files the sizes left out too, or
/// its rows would come back: a file-scoped one is replaced with the group, one that names another
/// data file as well stays live for it.
#[test]
fn positions_outside_the_group_are_absorbed() {
    let env = env();
    let catalog = upgraded_of(&env, 200, |files| {
        let (a, b) = (files[0].as_str(), files[1].as_str());
        let many: Vec<(&str, i64)> = (0..100).map(|p| (a, p)).collect();
        vec![
            covering(&env, "group.parquet", &many, true),
            covering(&env, "scoped.parquet", &[(a, 100)], true),
            covering(&env, "both.parquet", &[(a, 101), (b, 0)], false),
        ]
    });
    let before = read_back(&env, &catalog);
    assert_eq!(before.len(), 297);
    let (group, scoped, both) = (
        size_of(&env, "group.parquet"),
        size_of(&env, "scoped.parquet"),
        size_of(&env, "both.parquet"),
    );
    let max = scoped.max(both);
    assert!(group > max, "only the first is over the maximum");
    let done = run_sized(&env, &catalog, (10, max - 1, max)).unwrap();
    assert_eq!((done.rewritten, done.added), (2, 1));
    assert_eq!(done.rewritten_bytes, group + scoped);
    assert_eq!(
        live_deletes(&env, &catalog),
        (vec![102], vec!["both.parquet".to_owned()])
    );
    assert_eq!(read_back(&env, &catalog), before);
}

/// Deletes of a data file that left the table are dropped, DVs too; with no position left the
/// commit only removes.
#[test]
fn deletes_of_a_data_file_that_is_gone_become_no_dv() {
    let env = env();
    let gone = "file:///gone.parquet";
    let catalog = upgraded(&env, |_| {
        vec![covering(&env, "v2.parquet", &[(gone, 0)], false)]
    });
    add_deletes(&env, &catalog, |_| {
        dvs_in_one_puffin(&env, "dv.puffin", &[gone.to_owned()], &[0])
    });
    let done = run(&env, &catalog, &[("rewrite-all", "true")]).unwrap();
    assert_eq!((done.rewritten, done.added, done.added_bytes), (2, 0, 0));
    assert_eq!(live_deletes(&env, &catalog), (vec![], vec![]));
    assert_eq!(read_back(&env, &catalog), expected(0..20));
}

fn assert_conflict(e: &KrishivError, text: &str) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert!(e.to_string().contains(text), "{e}");
}

/// The golden `v3_rewrite_position_delete_files_race.partition_delete_first`: a `DELETE` gives a
/// data file of the group a DV before the rewrite commits. Spark commits a second one and the
/// table cannot be read; here the rewrite is refused and its Puffin file deleted.
#[test]
fn a_dv_added_meanwhile_refuses_the_rewrite() {
    let env = env();
    let catalog = upgraded(&env, |files| {
        vec![covering(
            &env,
            "v2.parquet",
            &[(&files[0], 0), (&files[1], 0)],
            false,
        )]
    });
    let opened = open(&env, &catalog);
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .mor_delete("id = 5")
        .unwrap();
    let puffins = || {
        walk(env.dir.path())
            .iter()
            .filter(|n| n.ends_with(".puffin"))
            .count()
    };
    assert_eq!(puffins(), 1);
    let e = run_on(&env, &opened, &[("rewrite-all", "true")]).unwrap_err();
    assert_conflict(&e, "Found concurrently added DV for ");
    assert_eq!(puffins(), 1);
    assert_eq!(
        live_deletes(&env, &catalog),
        (vec![2], vec!["v2.parquet".to_owned()])
    );
    assert_eq!(read_back(&env, &catalog).len(), 17);
}

/// The `DELETE` is committed before the first of two batches, so it is in the base of the second:
/// that one is still checked from the planned snapshot, refused and left out of the result.
#[test]
fn every_batch_is_checked_from_the_planned_snapshot() {
    let env = env();
    let catalog = Catalog::new(&create(&env, 2, false, &[]));
    append(&env, &catalog, range(0, 10));
    append(&env, &catalog, range(10, 20));
    let mut old = Vec::new();
    add_deletes(&env, &catalog, |files| {
        old = files.to_vec();
        vec![covering(
            &env,
            "both.parquet",
            &[(&files[0], 0), (&files[1], 0)],
            false,
        )]
    });
    // Newer than that delete file, which so does not apply to it: a group of its own.
    append(&env, &catalog, range(20, 30));
    add_deletes(&env, &catalog, |files| {
        let new = files.iter().find(|f| !old.contains(f)).unwrap();
        vec![covering(&env, "own.parquet", &[(new, 0)], true)]
    });
    upgrade(&catalog);
    let opened = open(&env, &catalog);
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .mor_delete("id = 5")
        .unwrap();
    let before = read_back(&env, &catalog);
    assert_eq!(before.len(), 26);
    assert!(size_of(&env, "own.parquet") < size_of(&env, "both.parquet"));
    let done = run_on(
        &env,
        &opened,
        &[
            ("rewrite-all", "true"),
            ("max-file-group-input-files", "1"),
            ("rewrite-job-order", "bytes-asc"),
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "2"),
        ],
    )
    .unwrap();
    assert_eq!((done.rewritten, done.added), (1, 1));
    assert_eq!(
        live_deletes(&env, &catalog),
        (vec![1, 2], vec!["both.parquet".to_owned()])
    );
    assert_eq!(read_back(&env, &catalog), before);
}

/// A v2 file whose data files all have a DV outside the group is removed and no DV written. That
/// commit is checked as well: after a rollback to before the DV, the v2 file is what deletes the
/// rows, and removing it would bring them back.
#[test]
fn a_removal_without_a_new_dv_is_refused_after_a_rollback() {
    for rollback in [false, true] {
        let env = env();
        let catalog = upgraded(&env, |files| {
            vec![covering(&env, "v2.parquet", &[(&files[0], 0)], true)]
        });
        let without = catalog.state();
        let a = referenced(&env, &catalog, "v2.parquet");
        add_deletes(&env, &catalog, |_| {
            dvs_in_one_puffin(&env, "dv.puffin", &a, &[0, 1])
        });
        let opened = open(&env, &catalog);
        let v2 = size_of(&env, "v2.parquet");
        let (max, target) = ((v2 - 1).to_string(), (v2 / 2).to_string());
        let options = [
            ("min-file-size-bytes", "10"),
            ("target-file-size-bytes", target.as_str()),
            ("max-file-size-bytes", max.as_str()),
            ("min-input-files", "1"),
        ];
        if !rollback {
            let done = run_on(&env, &opened, &options).unwrap();
            assert_eq!((done.rewritten, done.added), (1, 0));
            assert_eq!(live_deletes(&env, &catalog), (vec![2], vec![]));
            assert_eq!(read_back(&env, &catalog).len(), 18);
            continue;
        }
        catalog.restore(without);
        let e = run_on(&env, &opened, &options).unwrap_err();
        assert_conflict(&e, "Cannot determine history between starting snapshot");
        assert_eq!(
            live_deletes(&env, &catalog),
            (vec![], vec!["v2.parquet".to_owned()])
        );
        assert_eq!(read_back(&env, &catalog).len(), 19);
    }
}
