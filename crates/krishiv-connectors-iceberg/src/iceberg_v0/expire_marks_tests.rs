// SPDX-License-Identifier: Apache-2.0
//! Tests of the automatic expiry's extra keeps (`maintenance/expire.rs`, `ExpireArgs::automatic`):
//! the history back to every streaming sink's newest commit mark, and every branch and tag.

use iceberg::spec::{SnapshotReference, SnapshotRetention, TableMetadata};
use krishiv_exec::mv_table::{ICEBERG_EPOCH, ICEBERG_QUERY_ID, ICEBERG_SINK_ID, SinkMark};

use super::maintenance::expire::{Defaults, ExpireArgs, Plan, expire, plan};
use super::maintenance_tests::{args, chain, clock, edit, five_snapshots, make_current};
use super::manifest_read::MetadataReader;
use super::mv::newest_own;
use super::provider_tests::env;

const FAR: i64 = i64::MAX / 4;
const QUERY_A: &str = "11111111-1111-4111-8111-111111111111";
const QUERY_B: &str = "22222222-2222-4222-8222-222222222222";

/// `meta` with the commit mark of (`query`, sink `s`, `epoch`) on each named snapshot.
fn marked(meta: &TableMetadata, marks: &[(i64, &str, u64)]) -> TableMetadata {
    let mut json = serde_json::to_value(meta).unwrap();
    for (id, query, epoch) in marks {
        let snapshot = json["snapshots"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|s| s["snapshot-id"].as_i64() == Some(*id))
            .unwrap();
        let summary = snapshot["summary"].as_object_mut().unwrap();
        summary.insert(ICEBERG_QUERY_ID.to_owned(), (*query).into());
        summary.insert(ICEBERG_SINK_ID.to_owned(), "s".into());
        summary.insert(ICEBERG_EPOCH.to_owned(), epoch.to_string().into());
    }
    serde_json::from_value(json).unwrap()
}

/// Everything is past the age limit and one snapshot is asked for, so only the extra keeps
/// hold anything back.
fn automatic() -> ExpireArgs {
    ExpireArgs {
        automatic: true,
        ..args(Some(1))
    }
}

fn planned(meta: &TableMetadata, args: &ExpireArgs) -> Plan {
    plan(meta, &Defaults::of(meta, FAR), args).unwrap()
}

fn sorted(ids: &[i64]) -> Vec<i64> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids
}

fn branch(id: i64, max_ref_age_ms: Option<i64>) -> SnapshotReference {
    SnapshotReference::new(
        id,
        SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms,
        },
    )
}

#[test]
fn the_history_back_to_a_mark_is_kept() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    let meta = marked(&meta, &[(ids[2], QUERY_A, 7)]);
    // The unmarked snapshot between the head and the mark stays too.
    assert_eq!(
        planned(&meta, &automatic()).snapshots,
        sorted(&ids[3..]),
        "{ids:?}"
    );
    // The procedure removes the mark, as Java's does.
    assert_eq!(planned(&meta, &args(Some(1))).snapshots, sorted(&ids[1..]));
}

#[test]
fn a_sinks_older_marks_hold_nothing() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    let meta = marked(
        &meta,
        &[
            (ids[0], QUERY_A, 9),
            (ids[1], QUERY_A, 8),
            (ids[4], QUERY_A, 5),
        ],
    );
    assert_eq!(planned(&meta, &automatic()).snapshots, sorted(&ids[1..]));
}

#[test]
fn the_sink_that_committed_longest_ago_decides() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    let meta = marked(&meta, &[(ids[0], QUERY_A, 9), (ids[3], QUERY_B, 2)]);
    assert_eq!(planned(&meta, &automatic()).snapshots, vec![ids[4]]);
}

#[test]
fn without_a_mark_the_age_rule_decides() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    assert_eq!(planned(&meta, &automatic()).snapshots, sorted(&ids[1..]));
}

/// `main` is at the oldest snapshot and `b` at the head, so the mark is reachable from `b` only.
#[test]
fn a_mark_on_another_branch_is_kept() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    let meta = edit(marked(&meta, &[(ids[2], QUERY_A, 7)]), |b| {
        b.set_ref("main", branch(ids[4], None))
            .unwrap()
            .set_ref("b", branch(ids[0], None))
            .unwrap()
    });
    assert_eq!(planned(&meta, &automatic()).snapshots, vec![ids[3]]);
}

#[test]
fn a_ref_past_its_age_is_kept() {
    let env = env();
    let meta = five_snapshots(&env).metadata();
    let ids = chain(&meta);
    let tag = SnapshotReference::new(
        ids[3],
        SnapshotRetention::Tag {
            max_ref_age_ms: Some(1),
        },
    );
    let meta = edit(meta, |b| {
        b.set_ref("t", tag)
            .unwrap()
            .set_ref("b", branch(ids[2], Some(1)))
            .unwrap()
    });
    let p = planned(&meta, &automatic());
    assert!(p.refs.is_empty(), "{p:?}");
    assert_eq!(p.snapshots, sorted(&[ids[1], ids[4]]));
    // The procedure drops both.
    let p = planned(&meta, &args(Some(1)));
    assert_eq!(p.refs, ["b", "t"]);
    assert_eq!(p.snapshots, sorted(&ids[1..]));
}

/// After the commit and the file deletes, a restarted sink still finds its mark.
#[test]
fn a_restarted_sink_finds_its_mark_after_an_expiry() {
    let env = env();
    let catalog = five_snapshots(&env);
    let ids = chain(&catalog.metadata());
    let meta = marked(&catalog.metadata(), &[(ids[2], QUERY_A, 7)]);
    make_current(&catalog, meta, "marked");
    env.rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &automatic(),
            None,
        ))
        .unwrap();
    let after = catalog.metadata();
    assert_eq!(after.snapshots().count(), 3);
    let own = SinkMark::new(QUERY_A, "s").unwrap();
    let found = newest_own(&after, "main", &own).unwrap().unwrap();
    assert_eq!(found.epoch, 7);
}
