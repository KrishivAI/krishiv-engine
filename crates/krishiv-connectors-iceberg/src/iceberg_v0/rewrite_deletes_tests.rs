// SPDX-License-Identifier: Apache-2.0
//! `rewrite_position_delete_files` while another writer commits. What a call rewrites is compared with Spark in
//! krishiv-catalogs' `declared/rewrite_position_deletes_tests.rs`, the plan in
//! `maintenance/rewrite_deletes_plan_tests.rs`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use iceberg::spec::{SnapshotReference, SnapshotRetention};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::append_tests::MAX;
use super::commit::CommitTable;
use super::commit_tests::TestClock;
use super::cow_tests::{
    add_deletes, append, create, dvs_in_one_puffin, live, position_delete, position_delete_scoped,
};
use super::maintenance::rewrite_deletes::{DeletesRewritten, rewrite_position_delete_files};
use super::maintenance_tests::{edit, make_current};
use super::mor_tests::upgrade;
use super::provider_tests::{Env, env};
use super::rewrite_group_tests::overtaken_by;
use super::sink::WriteTarget;
use super::sink_tests::{Catalog, expected, read_back, rows};
use super::validate::DEFAULT_MAX_INTERVENING;
use super::write::DEFAULT_MAX_OPEN_FILES;

/// The call on the table as `catalog` has it now, with `options`.
fn rewrite(
    env: &Env,
    catalog: &Arc<Catalog>,
    options: &[(&str, &str)],
) -> Result<DeletesRewritten, KrishivError> {
    let base = catalog.metadata();
    let clock = TestClock {
        now: AtomicI64::new(base.last_updated_ms() + 1_000),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let target = WriteTarget {
        committer: Arc::clone(catalog) as Arc<dyn CommitTable>,
        base,
        registered: env.reg.registered()?,
        file_io: env.reg.file_io(),
        max_metadata_bytes: MAX,
        max_open_files: DEFAULT_MAX_OPEN_FILES,
        statistics: false,
        max_intervening: DEFAULT_MAX_INTERVENING,
        branch: "main".to_owned(),
        staged: None,
    };
    let options: BTreeMap<String, String> = options
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    env.rt.block_on(rewrite_position_delete_files(
        &target, &clock, &options, None, None,
    ))
}

/// `files` in one order, whatever the manifests list first.
fn sorted(files: &[String]) -> Vec<String> {
    let mut files = files.to_vec();
    files.sort();
    files
}

/// A rollback to a snapshot older than the planned one, landing during the commit: the call ends as a conflict and
/// the delete file it read stays, so its row stays deleted.
#[test]
fn a_rollback_during_the_commit_keeps_the_delete_files() {
    for v3 in [false, true] {
        let env = env();
        let t = create(&env, 2, false, &[]);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, rows(&[Some(1), Some(2)]));
        add_deletes(&env, &catalog, |files| {
            vec![position_delete(&env, "pos.parquet", &files[0], 0)]
        });
        let deleted = catalog.metadata().current_snapshot_id().unwrap();
        append(&env, &catalog, rows(&[Some(3)]));
        if v3 {
            upgrade(&env, &catalog);
        }
        let planned = catalog.state();
        let rolled_back = edit(planned.0.clone(), |b| {
            b.set_ref(
                "main",
                SnapshotReference::new(
                    deleted,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .unwrap()
        });
        make_current(&catalog, rolled_back, "rolled-back");
        let rolled_back = catalog.state();
        catalog.restore(planned);
        overtaken_by(&catalog, rolled_back);

        let error = rewrite(&env, &catalog, &[("rewrite-all", "true")]).unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivIcebergCommitConflict,
            "v3: {v3}, {error}"
        );
        assert_eq!(catalog.metadata().current_snapshot_id(), Some(deleted));
        assert_eq!(live(&env, &catalog.metadata()).1, ["pos.parquet"]);
        assert_eq!(read_back(&env, &catalog), expected([2]));
    }
}

/// Two data files with a position delete each, one commit per file. Another writer's deletion vector for one of them
/// lands before the first commit: that file's commit is refused, so no data file has two vectors, and the other one's
/// goes on.
#[test]
fn a_concurrent_deletion_vector_refuses_only_its_own_commit() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, rows(&[Some(1), Some(2)]));
    let first = live(&env, &catalog.metadata()).0;
    append(&env, &catalog, rows(&[Some(3), Some(4)]));
    add_deletes(&env, &catalog, |files| {
        let files = sorted(files);
        vec![
            position_delete_scoped(&env, "pos-0.parquet", &files[0], 0, true),
            position_delete_scoped(&env, "pos-1.parquet", &files[1], 0, true),
        ]
    });
    upgrade(&env, &catalog);
    let planned = catalog.state();
    // The other writer deletes both rows of one file; its vector holds the position deleted before as well.
    let mut kept = 0;
    add_deletes(&env, &catalog, |files| {
        let files = sorted(files);
        kept = if files[0].ends_with(first[0].as_str()) {
            4
        } else {
            2
        };
        dvs_in_one_puffin(&env, "other.puffin", &files[..1], &[0, 1])
    });
    let raced = catalog.state();
    let snapshots = raced.0.snapshots().count();
    catalog.restore(planned);
    overtaken_by(&catalog, raced);

    let done = rewrite(
        &env,
        &catalog,
        &[
            ("rewrite-all", "true"),
            ("max-file-group-size-bytes", "1"),
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "2"),
        ],
    )
    .unwrap();
    assert_eq!((done.rewritten_files, done.added_files), (1, 1));
    let now = catalog.metadata();
    assert_eq!(now.snapshots().count(), snapshots + 1);
    // The refused file's position delete and the other writer's vector, and one new vector. `live` fails on two
    // delete entries of one Puffin file for one data file.
    let deletes = live(&env, &now).1;
    assert_eq!(deletes.len(), 3, "{deletes:?}");
    assert!(deletes.contains(&"other.puffin".to_owned()), "{deletes:?}");
    assert!(deletes.contains(&"pos-0.parquet".to_owned()), "{deletes:?}");
    assert!(
        !deletes.contains(&"pos-1.parquet".to_owned()),
        "{deletes:?}"
    );
    assert_eq!(read_back(&env, &catalog), expected([kept]));
}

/// Without partial progress the same race fails the call, and the table is the other writer's.
#[test]
fn a_concurrent_deletion_vector_fails_a_single_commit() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, rows(&[Some(1), Some(2), Some(3)]));
    add_deletes(&env, &catalog, |files| {
        vec![position_delete(&env, "pos.parquet", &files[0], 0)]
    });
    upgrade(&env, &catalog);
    let planned = catalog.state();
    add_deletes(&env, &catalog, |files| {
        dvs_in_one_puffin(&env, "other.puffin", files, &[0, 1])
    });
    let raced = catalog.state();
    let head = raced.0.current_snapshot_id();
    catalog.restore(planned);
    overtaken_by(&catalog, raced);

    let error = rewrite(&env, &catalog, &[("rewrite-all", "true")]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitConflict
    );
    assert!(
        error
            .to_string()
            .contains("Found concurrently added DV for"),
        "{error}"
    );
    assert_eq!(catalog.metadata().current_snapshot_id(), head);
    assert_eq!(read_back(&env, &catalog), expected([3]));
}
