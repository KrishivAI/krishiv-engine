// SPDX-License-Identifier: Apache-2.0
//! `plan_auto_rewrite` over a real table: which partitions a run takes, its one commit and the
//! tables it leaves alone. The choice of files by size is `maintenance/auto_plan_tests.rs`.

use iceberg::spec::{NullOrder, Operation, SortDirection, SortField, SortOrder, Transform};
use krishiv_exec::planner::{
    AutoRewrite, AutoRewritePlan, RewriteBatch, RewriteGroup, RowLevelOperation,
};

use super::cow_tests::{
    Dml, add_deletes, append, create, dvs_in_one_puffin, lineage_rows, position_delete, summary,
};
use super::maintenance_tests::{edit, make_current};
use super::provider_tests::{Env, env};
use super::rewrite_group_tests::{equality_delete, run_group_into};
use super::sink_tests::{Catalog, expected, range, read_back, rows};

const MIB: i64 = 1024 * 1024;

fn plan(dml: &Dml<'_>, snapshots: &[i64], max: i64) -> AutoRewritePlan {
    plan_after(dml, snapshots, &[], max)
}

/// [`plan`] for the run after one that left `first`.
fn plan_after(
    dml: &Dml<'_>,
    snapshots: &[i64],
    first: &[Vec<String>],
    max: i64,
) -> AutoRewritePlan {
    dml.table
        .plan_auto_rewrite(&AutoRewrite {
            target_file_size: 128 * MIB,
            max_input_bytes: max,
            snapshots,
            first,
            stopped: || None,
        })
        .unwrap()
}

type Planned = (
    Vec<RewriteGroup>,
    Vec<Vec<String>>,
    std::sync::Arc<dyn RewriteBatch>,
);

fn planned(p: AutoRewritePlan) -> Planned {
    match p {
        AutoRewritePlan::Planned {
            groups,
            rest,
            batch,
        } => (groups, rest, batch),
        AutoRewritePlan::Skipped { reason: why, .. } => panic!("skipped: {why}"),
    }
}

/// Six appends of three rows each; the snapshot ids in order.
fn six_appends(env: &Env, catalog: &std::sync::Arc<Catalog>) -> Vec<i64> {
    (0..6)
        .map(|i| {
            append(env, catalog, range(i * 3, i * 3 + 3));
            catalog.metadata().current_snapshot_id().unwrap()
        })
        .collect()
}

#[test]
fn a_run_is_one_marked_replace_commit_and_no_row_changes() {
    for version in [2, 3] {
        let env = env();
        let catalog = Catalog::new(&create(&env, version, false, &[]));
        let snapshots = six_appends(&env, &catalog);
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let (groups, rest, batch) = planned(plan(&dml, &snapshots[5..], 100 * MIB));
        assert_eq!(groups.len(), 1);
        // The whole partition, the files of earlier commits with it.
        assert_eq!(groups[0].files.len(), 6);
        assert!(rest.is_empty());
        assert_eq!(batch.cadence().max_concurrent, 1);
        assert!(batch.cadence().partial.is_none());
        run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
        env.rt.block_on(batch.commit(&[0])).unwrap();
        assert_eq!(read_back(&env, &catalog), expected(0..18));
        let (operation, props) = summary(&catalog.metadata());
        assert_eq!(operation, Operation::Replace);
        assert_eq!(props["krishiv.auto-compact"], "true");
        let after = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        assert_eq!(after.table.live_data_files().unwrap(), 1);
    }
}

#[test]
fn only_partitions_of_the_given_commits_are_planned() {
    let env = env();
    let catalog = Catalog::new(&create(&env, 2, true, &[]));
    // One partition per append of one key, five files each, the second partition written first.
    let mut snapshots = Vec::new();
    for id in [1, 0] {
        for _ in 0..5 {
            append(&env, &catalog, rows(&[Some(id)]));
            snapshots.push(catalog.metadata().current_snapshot_id().unwrap());
        }
    }
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let count = |snapshots: &[i64]| planned(plan(&dml, snapshots, 100 * MIB)).0.len();
    assert_eq!(count(&[]), 0);
    assert_eq!(count(&[snapshots[9]]), 1);
    assert_eq!(count(&snapshots), 2);
    // Room for one partition: the one written first goes first, the other is left.
    let (all, ..) = planned(plan(&dml, &snapshots, 100 * MIB));
    let (first, rest, _) = planned(plan(&dml, &snapshots, all[0].input_bytes));
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].files, all[0].files);
    assert_eq!(rest.len(), 1);
    // The next run starts with it, whatever the commits since then.
    let (next, left, _) = planned(plan_after(&dml, &snapshots[..1], &rest, all[1].input_bytes));
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].files, all[1].files);
    assert_eq!(left.len(), 1);
}

/// The files of the remembered commits are in the group the first run took, so only the partition
/// it left leads the second run to the others.
#[test]
fn what_a_run_left_of_a_partition_is_planned_without_a_new_commit() {
    let env = env();
    let catalog = Catalog::new(&create(&env, 2, false, &[]));
    let snapshots: Vec<i64> = (0..12)
        .map(|i| {
            append(&env, &catalog, range(i * 3, i * 3 + 3));
            catalog.metadata().current_snapshot_id().unwrap()
        })
        .collect();
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let (all, ..) = planned(plan(&dml, &snapshots, 100 * MIB));
    assert_eq!(all[0].files.len(), 12);
    // Room for a little more than half of the files.
    let max = all[0].input_bytes * 13 / 24;
    let (groups, rest, batch) = planned(plan(&dml, &snapshots, max));
    assert_eq!((groups.len(), rest.len()), (1, 1));
    let left = 13 - groups[0].files.len();
    run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
    env.rt.block_on(batch.commit(&[0])).unwrap();

    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let (groups, rest, batch) = planned(plan_after(&dml, &[], &rest, 100 * MIB));
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].files.len(), left);
    assert!(rest.is_empty());
    run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
    env.rt.block_on(batch.commit(&[0])).unwrap();
    assert_eq!(read_back(&env, &catalog), expected(0..36));
}

#[test]
fn a_table_with_a_sort_order_is_skipped() {
    let env = env();
    let catalog = Catalog::new(&create(&env, 2, false, &[]));
    let snapshots = six_appends(&env, &catalog);
    let (meta, _) = catalog.state();
    let order = SortOrder::builder()
        .with_sort_field(
            SortField::builder()
                .source_id(1)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .build(),
        )
        .build_unbound()
        .unwrap();
    let meta = edit(meta, |b| {
        b.add_sort_order(order)
            .unwrap()
            .set_default_sort_order(-1)
            .unwrap()
    });
    make_current(&catalog, meta, "sorted");
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    assert!(matches!(
        plan(&dml, &snapshots, 100 * MIB),
        AutoRewritePlan::Skipped { reason: why, unexpected: false } if why.contains("sort order")
    ));
}

/// Rows deleted by any kind of delete stay deleted, and on v3 the others keep their row id and the
/// sequence number of their last change.
#[test]
fn deleted_rows_stay_deleted_and_the_others_keep_their_lineage() {
    for (version, kind) in [
        (2, "position"),
        (2, "equality"),
        (3, "equality"),
        (3, "vector"),
    ] {
        let case = format!("v{version} {kind}");
        let env = env();
        let catalog = Catalog::new(&create(&env, version, false, &[]));
        let snapshots = six_appends(&env, &catalog);
        add_deletes(&env, &catalog, |files| match kind {
            "position" => vec![position_delete(&env, "deletes.parquet", &files[2], 1)],
            "equality" => vec![equality_delete(&env, "deletes.parquet", 7)],
            _ => dvs_in_one_puffin(&env, "deletes.puffin", &files[1..3], &[0, 2]),
        });
        let before = read_back(&env, &catalog);
        assert_eq!(
            before.len(),
            if kind == "vector" { 14 } else { 17 },
            "{case}"
        );
        let lineage = (version == 3).then(|| lineage_rows(&env, &catalog));
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let (groups, _, batch) = planned(plan(&dml, &snapshots, 100 * MIB));
        assert_eq!(groups.len(), 1, "{case}");
        assert_eq!(groups[0].files.len(), 6, "{case}");
        run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
        env.rt.block_on(batch.commit(&[0])).unwrap();
        assert_eq!(read_back(&env, &catalog), before, "{case}");
        assert_eq!(
            (version == 3).then(|| lineage_rows(&env, &catalog)),
            lineage,
            "{case}"
        );
        let after = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        assert_eq!(after.table.live_data_files().unwrap(), 1, "{case}");
    }
}
