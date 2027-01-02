// SPDX-License-Identifier: Apache-2.0
//! The maintenance procedures that work on an encrypted table: what they read
//! is decrypted, what they write is encrypted, and what they delete is right.

use krishiv_exec::planner::RewriteOrder;

use super::super::super::cow_tests::Dml;
use super::super::super::maintenance::expire::{ExpireArgs, Expired, expire};
use super::super::super::maintenance::orphans::remove;
use super::super::super::maintenance::rewrite_deletes::plan_current;
use super::super::super::maintenance::rewrite_manifests::{
    ManifestsRewritten, RewriteManifestsArgs, rewrite_manifests,
};
use super::super::super::maintenance_tests::{args, clock, orphan_args, walk_local};
use super::super::super::manifest_read::MetadataReader;
use super::super::super::rewrite_group_tests::{options, run_group, run_group_into};
use super::super::super::rewrite_manifests_tests;
use super::*;

const MAX: u64 = 1 << 20;

/// `expire_snapshots` as a session with `keys` runs it.
fn expire_with(
    t: &Secret,
    keys: &Arc<TableKeys>,
    args: &ExpireArgs,
) -> Result<Expired, KrishivError> {
    let io = t.env.reg.file_io();
    let files = MetadataReader {
        io: &io,
        keys: Some(keys),
        max_bytes: MAX,
    };
    t.env
        .rt
        .block_on(expire(&*t.catalog, files, &clock(), args, None))
}

/// `rewrite_manifests` with its default arguments, at wall time: a commit after a
/// snapshot of the far future is refused as stale.
pub(super) fn merge_manifests(t: &Secret) -> ManifestsRewritten {
    let io = t.env.reg.file_io();
    let keys = table_keys();
    let files = MetadataReader {
        io: &io,
        keys: Some(&keys),
        max_bytes: MAX,
    };
    let args = RewriteManifestsArgs::default();
    let now = rewrite_manifests_tests::clock();
    t.env
        .rt
        .block_on(rewrite_manifests(&*t.catalog, files, &now, &args, None))
        .unwrap()
}

/// The files `remove_orphan_files` finds, and deletes unless `dry`.
fn orphans(t: &Secret, dry: bool) -> Vec<String> {
    let io = t.env.reg.file_io();
    let keys = table_keys();
    let files = MetadataReader {
        io: &io,
        keys: Some(&keys),
        max_bytes: MAX,
    };
    let list = |location: String| async move { Ok(walk_local(&location)) };
    let args = orphan_args(dry);
    t.env
        .rt
        .block_on(remove(&*t.catalog, files, &clock(), &list, None, &args))
        .unwrap()
        .orphans
}

/// The stored objects, without the metadata files.
fn objects(t: &Secret) -> BTreeSet<String> {
    walk(&local_path(&t.env.at("secret")))
        .into_iter()
        .filter(|path| !path.ends_with(".json"))
        .collect()
}

/// Four appends of five rows, and a delete of two rows by deletion vectors.
fn five_commits() -> Secret {
    let t = Secret::new(&AVRO);
    for i in 0..4 {
        t.append(i * 5, i * 5 + 5);
    }
    Mor::over(&t.env, t.open(), RowLevelOperation::Delete)
        .delete("id IN (1, 7)")
        .unwrap();
    t
}

fn left() -> Vec<String> {
    expected((0..20).filter(|id| ![1, 7].contains(id)))
}

#[test]
fn rewritten_manifests_are_encrypted() {
    let t = five_commits();
    let files = objects(&t).len();
    let done = merge_manifests(&t);
    assert!(done.rewritten >= 4, "{done:?}");
    assert!((1..done.rewritten).contains(&done.added), "{done:?}");
    assert_eq!(t.rows(), left());
    // Nothing is deleted: the new manifests and their list come on top.
    assert_eq!(objects(&t).len(), files + done.added + 1);
    t.assert_nothing_shows("16");
    // Its snapshot has a list key of its own, under the table's one KEK.
    let m = t.catalog.metadata();
    let (kek, list) = key_ids(&m);
    assert_eq!((kek.len(), list.len()), (1, m.snapshots().len()));
    // The table takes writes after it, over the manifests written again.
    Mor::over(&t.env, t.open(), RowLevelOperation::Delete)
        .delete("id = 3")
        .unwrap();
    t.append(20, 22);
    let rows = (0..22).filter(|id| ![1, 3, 7].contains(id));
    assert_eq!(t.rows(), expected(rows));
    t.assert_nothing_shows("16");
}

#[test]
fn compacted_files_are_encrypted() {
    let t = five_commits();
    let dml = Dml::over(&t.env, &t.open(), RowLevelOperation::Delete);
    let groups = dml
        .table
        .plan_rewrite(
            &options(&[("min-input-files", "2")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].files.len(), 4);
    run_group(&dml, &groups[0]);

    assert_eq!(t.rows(), left());
    let plan = t.plan();
    assert_eq!(plan.tasks.len(), 1);
    assert!(plan.tasks[0].file.file.key_metadata.is_some());
    t.assert_nothing_shows("16");
}

/// After a compaction and an expiry only the current snapshot's files are left,
/// and the table still reads: the walk saw through every encrypted list and
/// manifest, on both sides of the difference.
#[test]
fn expired_snapshots_take_their_files_with_them() {
    for clean_expired_metadata in [false, true] {
        let t = five_commits();
        let old: BTreeSet<String> = t
            .plan()
            .tasks
            .iter()
            .map(|task| local_path(&task.file.file.path).display().to_string())
            .collect();
        assert_eq!(old.len(), 4);
        assert!(old.is_subset(&objects(&t)));
        let dml = Dml::over(&t.env, &t.open(), RowLevelOperation::Delete);
        let groups = dml
            .table
            .plan_rewrite(
                &options(&[("min-input-files", "2")]),
                &RewriteOrder::default(),
                None,
            )
            .unwrap();
        run_group(&dml, &groups[0]);
        let entries_before = entries(&t.catalog.metadata());

        let args = ExpireArgs {
            clean_expired_metadata,
            ..args(Some(1))
        };
        let done = expire_with(&t, &table_keys(), &args).unwrap().deleted;
        // Four appends, the delete and the compaction: five of the six go.
        assert_eq!((done.data_files, done.manifest_lists), (4, 5), "{done:?}");
        assert!(done.manifests >= 4, "{done:?}");
        let m = t.catalog.metadata();
        assert_eq!(m.snapshots().len(), 1);
        assert_eq!(t.rows(), left());
        assert!(objects(&t).is_disjoint(&old));
        assert!(orphans(&t, true).is_empty(), "every file left is used");
        // The entries stay, as Java leaves them.
        assert_eq!(entries(&m), entries_before);
        // And the next write and expiry work on what is left.
        t.append(20, 22);
        expire_with(&t, &table_keys(), &args).unwrap();
        assert_eq!(t.rows().len(), 20);
        t.assert_nothing_shows("16");
    }
}

/// Without the right master key the files could not be cleaned after the commit:
/// the call fails before it, with every snapshot and file still there.
#[test]
fn an_expiry_that_cannot_open_the_lists_commits_nothing() {
    let t = five_commits();
    let kms = MemoryKeyManagementClient::new();
    kms.add_master_key_bytes("k1", SensitiveBytes::new(*b"another master.."))
        .unwrap();
    let other = Arc::new(TableKeys::new(Arc::new(kms)));
    let (metadata, files) = (t.catalog.metadata(), objects(&t));
    let e = expire_with(&t, &other, &args(Some(1))).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergDecryptionFailed,
        "{e}"
    );
    assert_eq!(t.catalog.metadata(), metadata);
    assert_eq!(objects(&t), files);
    assert_eq!(t.rows(), left());
}

#[test]
fn only_a_stray_file_is_an_orphan() {
    let t = five_commits();
    let files = objects(&t);
    assert!(orphans(&t, false).is_empty());
    let stray = local_path(&t.env.at("secret/data/stray.avro"));
    std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
    std::fs::write(&stray, b"x").unwrap();
    let found = orphans(&t, false);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].ends_with("data/stray.avro"), "{found:?}");
    assert_eq!(objects(&t), files);
    assert_eq!(t.rows(), left());
}

/// The removal of dangling deletes reads the table it commits to, with its keys.
#[test]
fn dangling_deletes_are_looked_for_with_the_keys() {
    let t = five_commits();
    let dml = Dml::over(&t.env, &t.open(), RowLevelOperation::Delete);
    let options = options(&[
        ("min-file-size-bytes", "1"),
        ("delete-file-threshold", "1"),
        ("remove-dangling-deletes", "true"),
    ]);
    let groups = dml
        .table
        .plan_rewrite(&options, &RewriteOrder::default(), None)
        .unwrap();
    assert_eq!(groups.len(), 1);
    let batch = dml.table.rewrite_batch(&options).unwrap();
    run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
    t.env.rt.block_on(batch.commit(&[0])).unwrap();
    // The rewrite took the vectors of its files with it.
    let removed = t.env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
    assert_eq!(removed, 0);
    assert!(t.plan().delete_files.is_empty());
    assert_eq!(t.rows(), left());
}

/// The plan of the delete file rewrites, which are refused for an encrypted
/// table until they write encrypted files.
#[test]
fn the_current_plan_of_a_write_opens_with_its_keys() {
    let t = five_commits();
    let table = t.open();
    let target = table.write_target().unwrap();
    let (snapshot, scan) = t.env.rt.block_on(plan_current(target)).unwrap();
    assert!(snapshot.manifest_list_key.is_some());
    assert_eq!((scan.tasks.len(), scan.delete_files.len()), (4, 2));
}
