// SPDX-License-Identifier: Apache-2.0
//! Tests of `expire_snapshots` (`maintenance/expire.rs`, PR-36e): the retention rule over real
//! tables, the metadata commit and the cleanup of the files only the removed snapshots reached.

use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64};

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::RowLevelOperation;

use super::commit::{CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::cow_tests::{Dml, append, create};
use super::maintenance::expire::{Defaults, ExpireArgs, expire, plan};
use super::manifest_read::MetadataReader;
use super::provider_tests::{Env, env};
use super::sink_tests::{Catalog, expected, range, read_back};
use iceberg::spec::{
    SnapshotReference, SnapshotRetention, TableMetadataBuilder, Transform, UnboundPartitionSpec,
};

const FAR: i64 = i64::MAX / 4;

pub(super) fn clock() -> TestClock {
    TestClock {
        now: AtomicI64::new(FAR),
        waits: Mutex::new(Vec::new()),
        max_jitter: AtomicBool::new(false),
    }
}

/// A v2 table with four appends and a copy-on-write delete: five snapshots, the first data file
/// replaced by the delete.
pub(super) fn five_snapshots(env: &Env) -> std::sync::Arc<Catalog> {
    let t = create(env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    for i in 0..4 {
        append(env, &catalog, range(i * 10, i * 10 + 10));
    }
    Dml::open(env, &catalog, RowLevelOperation::Delete)
        .delete("id < 5")
        .unwrap();
    assert_eq!(catalog.metadata().snapshots().count(), 5);
    catalog
}

pub(super) fn args(retain_last: Option<i64>) -> ExpireArgs {
    ExpireArgs {
        older_than_ms: Some(FAR),
        retain_last,
        ..ExpireArgs::default()
    }
}

#[test]
fn the_plan_keeps_the_newest_snapshots_it_is_told_to() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let defaults = Defaults::of(&meta, FAR);
    let p = plan(&meta, &defaults, &args(Some(1))).unwrap();
    assert_eq!(p.snapshots.len(), 4);
    assert!(!p.snapshots.contains(&meta.current_snapshot_id().unwrap()));
    let p = plan(&meta, &defaults, &args(Some(3))).unwrap();
    assert_eq!(p.snapshots.len(), 2);
    // Nothing is older than the cutoff: nothing is removed.
    let young = ExpireArgs {
        older_than_ms: Some(0),
        ..ExpireArgs::default()
    };
    assert!(plan(&meta, &defaults, &young).unwrap().is_empty());
}

#[test]
fn an_explicit_snapshot_a_ref_names_is_refused() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let head = meta.current_snapshot_id().unwrap();
    let explicit = ExpireArgs {
        snapshot_ids: vec![head, 42],
        ..ExpireArgs::default()
    };
    let e = plan(&meta, &Defaults::of(&meta, FAR), &explicit).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergProcedureArgument);
    assert!(e.to_string().contains("Still referenced by refs"), "{e}");
}

#[test]
fn retain_last_below_one_and_a_disabled_gc_are_refused() {
    let env = env();
    let catalog = five_snapshots(&env);
    let e = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(0)),
            None,
        ))
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergProcedureArgument);
    assert!(e.to_string().contains("must be at least 1"), "{e}");

    // Java's `Boolean.parseBoolean`: anything but `true` (any case) turns GC off.
    for value in ["false", "FALSE", "no"] {
        let env = super::provider_tests::env();
        let t = create(&env, 2, false, &[("gc.enabled", value)]);
        let gc_off = Catalog::new(&t);
        let e = env
            .rt
            .block_on(expire(
                &*gc_off,
                MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                &clock(),
                &args(Some(1)),
                None,
            ))
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergProcedureGcDisabled,
            "{value}"
        );
    }
}

/// A request that removes snapshots asserts every ref as planned, `main` included, so a
/// concurrent rollback onto a removed snapshot conflicts.
#[test]
fn a_snapshot_removal_asserts_every_ref() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let newest = chain(&meta)[0];
    let meta = edit(meta, |b| {
        b.set_ref(
            "t1",
            SnapshotReference::new(
                newest,
                SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
    });
    let p = plan(&meta, &Defaults::of(&meta, FAR), &args(Some(1))).unwrap();
    assert!(!p.snapshots.is_empty());
    let (requirements, _) = super::maintenance::expire::request(&meta, &p).unwrap();
    let mut asserted: Vec<(String, Option<i64>)> = requirements
        .iter()
        .filter_map(|r| match r {
            TableRequirement::RefSnapshotIdMatch { r#ref, snapshot_id } => {
                Some((r#ref.clone(), *snapshot_id))
            }
            _ => None,
        })
        .collect();
    asserted.sort();
    assert_eq!(
        asserted,
        [
            ("main".to_owned(), meta.current_snapshot_id()),
            ("t1".to_owned(), Some(newest)),
        ]
    );
}

/// A table renamed away and replaced at its name during the retries is another table: the expire
/// stops, sends nothing more and deletes nothing.
#[test]
fn a_replaced_table_stops_the_expire() {
    struct Replaced {
        first: std::sync::Arc<Catalog>,
        other: std::sync::Arc<Catalog>,
        loads: std::sync::atomic::AtomicUsize,
        commits: std::sync::atomic::AtomicUsize,
        unknown: bool,
        /// The commit lands in `first`; the reload after it finds `other`.
        land: bool,
    }
    #[async_trait]
    impl CommitTable for Replaced {
        fn name(&self) -> String {
            self.first.name()
        }
        async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.land {
                self.first.commit(r, u).await
            } else if self.unknown {
                CommitOutcome::Unknown("503 service unavailable".to_owned())
            } else {
                CommitOutcome::Conflict {
                    stale: false,
                    class: None,
                }
            }
        }
        async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
            self.load_located(all).await.map(|(m, _)| m)
        }
        async fn load_located(
            &self,
            all: bool,
        ) -> Result<(TableMetadata, Option<String>), KrishivError> {
            if self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                self.first.load_located(all).await
            } else {
                self.other.load_located(all).await
            }
        }
    }
    // A conflict's reload, and an unknown outcome's probe: the replacement is never planned on
    // nor taken for the outcome.
    // And the reload after a commit that landed: no file is deleted from what it finds.
    for (unknown, land) in [(false, false), (true, false), (false, true)] {
        let env = env();
        let first = five_snapshots(&env);
        let other_env = super::provider_tests::env();
        let other = five_snapshots(&other_env);
        assert_ne!(first.metadata().uuid(), other.metadata().uuid());
        let table = Replaced {
            first,
            other,
            loads: std::sync::atomic::AtomicUsize::new(0),
            commits: std::sync::atomic::AtomicUsize::new(0),
            unknown,
            land,
        };
        let e = env
            .rt
            .block_on(expire(
                &table,
                MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                &clock(),
                &args(Some(1)),
                None,
            ))
            .unwrap_err();
        let want = if unknown {
            ErrorClass::KrishivIcebergExpireStateUnknown
        } else {
            ErrorClass::KrishivCatalogTableUnsupported
        };
        assert_eq!(e.error_class(), want, "{e}");
        assert!(e.to_string().contains("replaced"), "{e}");
        assert_eq!(table.commits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}

#[test]
fn expire_commits_and_deletes_only_what_no_kept_snapshot_reaches() {
    let env = env();
    let catalog = five_snapshots(&env);
    let before = catalog.metadata();
    let done = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    let after = catalog.metadata();
    assert_eq!(after.snapshots().count(), 1);
    assert_eq!(after.current_snapshot_id(), before.current_snapshot_id());
    let d = done.deleted;
    // Each removed snapshot's manifest list; the first data file the delete replaced.
    assert_eq!(d.manifest_lists, 4);
    assert_eq!(d.data_files, 1);
    // Appends merge their manifests, so fewer manifests than snapshots were reached.
    assert!(d.manifests >= 1, "{d:?}");
    // The table still reads the same rows.
    assert_eq!(read_back(&env, &catalog), expected(5..40));
    // A second run finds nothing to remove and sends no request.
    let again = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    assert_eq!(
        again.deleted,
        super::maintenance::expire::Deleted::default()
    );
}

#[test]
fn retain_last_two_keeps_two_snapshots() {
    let env = env();
    let catalog = five_snapshots(&env);
    let done = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(2)),
            None,
        ))
        .unwrap();
    // Five snapshots, two kept: exactly the three removed snapshots' manifest lists go.
    assert_eq!(done.deleted.manifest_lists, 3, "{:?}", done.deleted);
    assert_eq!(catalog.metadata().snapshots().count(), 2);
}

/// The snapshot ids from the current one back to the first, newest first.
pub(super) fn chain(meta: &TableMetadata) -> Vec<i64> {
    let mut out = Vec::new();
    let mut at = meta.current_snapshot_id();
    while let Some(id) = at {
        out.push(id);
        at = meta.snapshot_by_id(id).and_then(|s| s.parent_snapshot_id());
    }
    out
}

pub(super) fn edit(
    meta: TableMetadata,
    f: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) -> TableMetadata {
    f(TableMetadataBuilder::new_from_metadata(meta, None))
        .build()
        .unwrap()
        .metadata
}

/// `main` at the oldest snapshot, a tag at the third: the tag's ancestors are not referenced by
/// it (Java's `unreferencedSnapshotsToRetain`), so the young second snapshot stays.
#[test]
fn a_tag_references_only_its_head() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let ids = chain(&meta);
    let (first, second, third) = (ids[4], ids[3], ids[2]);
    let meta = edit(meta, |b| {
        b.set_ref(
            "main",
            SnapshotReference::new(
                first,
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
        .set_ref(
            "t1",
            SnapshotReference::new(
                third,
                SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
    });
    let young = ExpireArgs {
        older_than_ms: meta.snapshot_by_id(second).map(|s| s.timestamp_ms()),
        ..ExpireArgs::default()
    };
    let p = plan(&meta, &Defaults::of(&meta, FAR), &young).unwrap();
    assert!(!p.snapshots.contains(&second), "{p:?}");
    assert!(p.snapshots.is_empty(), "{p:?}");
}

fn tagged(meta: TableMetadata, tags: &[(&str, i64)], max_ref_age_ms: Option<i64>) -> TableMetadata {
    edit(meta, |mut b| {
        for (name, id) in tags {
            let tag = SnapshotReference::new(*id, SnapshotRetention::Tag { max_ref_age_ms });
            b = b.set_ref(name, tag).unwrap();
        }
        b
    })
}

#[test]
fn the_history_down_to_the_oldest_stream_tag_is_kept() {
    let env = env();
    let catalog = five_snapshots(&env);
    let ids = chain(&catalog.metadata());
    let (oldest, second, third, fourth) = (ids[4], ids[3], ids[2], ids[1]);
    let removed = |tags: &[(&str, i64)]| {
        let meta = tagged(catalog.metadata(), tags, None);
        plan(&meta, &Defaults::of(&meta, FAR), &args(Some(1)))
            .unwrap()
            .snapshots
            .into_iter()
            .collect::<HashSet<_>>()
    };
    // Any other tag keeps its own snapshot only.
    assert_eq!(
        removed(&[("release", second)]),
        HashSet::from([oldest, third, fourth])
    );
    assert_eq!(
        removed(&[("krishiv_cdc_a", second)]),
        HashSet::from([oldest])
    );
    assert_eq!(
        removed(&[("krishiv_cdc_a", fourth), ("krishiv_cdc_b", second)]),
        HashSet::from([oldest])
    );
}

#[test]
fn a_stream_tag_off_main_keeps_only_its_own_snapshot() {
    let env = env();
    let catalog = five_snapshots(&env);
    let ids = chain(&catalog.metadata());
    // `main` rolled back to the second snapshot; the stream's commit is no longer in its history.
    let meta = tagged(catalog.metadata(), &[("krishiv_cdc_a", ids[1])], None);
    let meta = edit(meta, |b| {
        let main = SnapshotRetention::Branch {
            min_snapshots_to_keep: None,
            max_snapshot_age_ms: None,
            max_ref_age_ms: None,
        };
        b.set_ref("main", SnapshotReference::new(ids[3], main))
            .unwrap()
    });
    let p = plan(&meta, &Defaults::of(&meta, FAR), &args(Some(1))).unwrap();
    assert_eq!(
        p.snapshots.into_iter().collect::<HashSet<_>>(),
        HashSet::from([ids[0], ids[2], ids[4]])
    );
}

#[test]
fn a_stream_tag_does_not_age_out() {
    let env = env();
    let catalog = five_snapshots(&env);
    let ids = chain(&catalog.metadata());
    let tags = [("krishiv_cdc_a", ids[3]), ("release", ids[3])];
    let meta = tagged(catalog.metadata(), &tags, Some(1));
    let p = plan(&meta, &Defaults::of(&meta, FAR), &args(Some(1))).unwrap();
    assert_eq!(p.refs, ["release"]);
    assert_eq!(p.snapshots, [ids[4]]);
}

#[test]
fn a_snapshot_between_main_and_a_stream_tag_cannot_be_expired_by_id() {
    let env = env();
    let catalog = five_snapshots(&env);
    let ids = chain(&catalog.metadata());
    let meta = tagged(catalog.metadata(), &[("krishiv_cdc_a", ids[3])], None);
    let expire = |id: i64| {
        let by_id = ExpireArgs {
            snapshot_ids: vec![id],
            ..args(Some(5))
        };
        plan(&meta, &Defaults::of(&meta, FAR), &by_id)
    };
    let error = expire(ids[2]).unwrap_err().to_string();
    assert!(
        error.contains(&format!("Cannot expire {}.", ids[2])) && error.contains("krishiv_cdc_*"),
        "{error}"
    );
    assert_eq!(expire(ids[4]).unwrap().snapshots, [ids[4]]);
}

/// Explicit ids add to the age rule's removals (Java's `RemoveSnapshots` applies both).
#[test]
fn explicit_ids_add_to_the_age_rule() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let ids = chain(&meta);
    // `retain_last = 2` keeps the two newest by age; the explicit id removes the second newest
    // too, so the result differs from the age rule alone.
    let explicit = ExpireArgs {
        snapshot_ids: vec![ids[1]],
        ..args(Some(2))
    };
    let alone = plan(&meta, &Defaults::of(&meta, FAR), &args(Some(2))).unwrap();
    assert!(!alone.snapshots.contains(&ids[1]), "{alone:?}");
    let p = plan(&meta, &Defaults::of(&meta, FAR), &explicit).unwrap();
    let mut want = ids[1..].to_vec();
    want.sort_unstable();
    assert_eq!(p.snapshots, want);
}

/// A retention property of `i64::MIN` saturates instead of overflowing.
#[test]
fn an_extreme_retention_property_does_not_overflow() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = edit(catalog.metadata(), |b| {
        b.set_properties(std::collections::HashMap::from([(
            "history.expire.max-snapshot-age-ms".to_owned(),
            i64::MIN.to_string(),
        )]))
        .unwrap()
    });
    let p = plan(
        &meta,
        &Defaults::of(&meta, FAR),
        &ExpireArgs {
            retain_last: Some(1),
            ..ExpireArgs::default()
        },
    )
    .unwrap();
    // The cutoff saturates at `i64::MAX`: every unretained snapshot is old enough.
    assert_eq!(p.snapshots.len(), 4);
}

/// The five snapshots' table with a spec 1 (identity on `x`) added, made the default when
/// `default` holds.
fn with_spec_one(env: &Env, default: bool) -> std::sync::Arc<Catalog> {
    let catalog = five_snapshots(env);
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "x_identity", Transform::Identity)
        .unwrap()
        .build();
    let (meta, _) = catalog.state();
    let meta = edit(meta, |b| {
        let b = b.add_partition_spec(spec).unwrap();
        if default {
            b.set_default_partition_spec(-1).unwrap()
        } else {
            b
        }
    });
    // A metadata file of its own: an expire plans over the file its answer names.
    make_current(&catalog, meta, "spec-one");
    catalog
}

fn cleaning(retain_last: Option<i64>, older_than_ms: i64) -> ExpireArgs {
    ExpireArgs {
        older_than_ms: Some(older_than_ms),
        retain_last,
        clean_expired_metadata: true,
        ..ExpireArgs::default()
    }
}

/// The kept snapshot's manifests were written with spec 0, no longer the default: spec 0 stays.
#[test]
fn a_spec_a_kept_manifest_names_is_kept() {
    let env = env();
    let catalog = with_spec_one(&env, true);
    env.rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &cleaning(Some(1), FAR),
            None,
        ))
        .unwrap();
    let after = catalog.metadata();
    assert_eq!(after.snapshots().count(), 1);
    assert!(after.partition_spec_by_id(0).is_some());
    assert!(after.partition_spec_by_id(1).is_some());
}

/// Spec 1 is neither the default nor named by a manifest: it is removed, alone.
#[test]
fn an_unreached_spec_is_removed() {
    let env = env();
    let catalog = with_spec_one(&env, false);
    env.rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &cleaning(None, 0),
            None,
        ))
        .unwrap();
    let after = catalog.metadata();
    assert_eq!(after.snapshots().count(), 5);
    assert!(after.partition_spec_by_id(1).is_none());
}

/// [`Catalog`] answering every commit with one outcome and applying none; with `fail_reload`,
/// every load after the first fails.
struct Refusing {
    inner: std::sync::Arc<Catalog>,
    unknown: bool,
    /// Answer with a refusal that carries a class.
    classed: bool,
    fail_reload: bool,
    loads: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl CommitTable for Refusing {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, _: Vec<TableRequirement>, _: Vec<TableUpdate>) -> CommitOutcome {
        if self.classed {
            CommitOutcome::Refused {
                class: "KRISHIV_LEASE_LOST".to_owned(),
                status: 403,
            }
        } else if self.unknown {
            CommitOutcome::Unknown("503 service unavailable".to_owned())
        } else {
            CommitOutcome::Conflict {
                stale: false,
                class: None,
            }
        }
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        self.load_located(all).await.map(|(m, _)| m)
    }

    async fn load_located(
        &self,
        all: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        let n = self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fail_reload && n > 0 {
            return Err(krishiv_common::error::InternalError {
                message: "the catalog is unreachable".to_owned(),
            }
            .into());
        }
        self.inner.load_located(all).await
    }
}

fn refusing(catalog: std::sync::Arc<Catalog>, unknown: bool, fail_reload: bool) -> Refusing {
    Refusing {
        inner: catalog,
        unknown,
        classed: false,
        fail_reload,
        loads: std::sync::atomic::AtomicUsize::new(0),
    }
}

fn run_expire(env: &Env, table: &Refusing, a: &ExpireArgs) -> KrishivError {
    env.rt
        .block_on(expire(
            table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            a,
            None,
        ))
        .unwrap_err()
}

fn expire_against(unknown: bool) -> KrishivError {
    let env = env();
    let table = refusing(five_snapshots(&env), unknown, false);
    run_expire(&env, &table, &args(Some(1)))
}

/// An unknown answer whose check cannot reload the table stays unknown, naming both causes.
#[test]
fn an_unknown_answer_whose_reload_fails_is_expire_state_unknown() {
    let env = env();
    let table = refusing(five_snapshots(&env), true, true);
    let e = run_expire(&env, &table, &args(Some(1)));
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergExpireStateUnknown
    );
    assert!(e.to_string().contains("could not be reloaded"), "{e}");
}

/// A request removing only a spec, answered unknown and not applied, is not taken as landed.
#[test]
fn an_unknown_spec_only_removal_is_expire_state_unknown() {
    let env = env();
    let table = refusing(with_spec_one(&env, false), true, false);
    let e = run_expire(&env, &table, &cleaning(None, 0));
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergExpireStateUnknown
    );
}

/// A refusal with a class ends the expire at once, naming the class.
#[test]
fn a_classed_refusal_ends_the_expire() {
    let env = env();
    let mut table = refusing(five_snapshots(&env), false, false);
    table.classed = true;
    let e = run_expire(&env, &table, &args(Some(1)));
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitRefused);
    assert!(e.to_string().contains("KRISHIV_LEASE_LOST"), "{e}");
    assert_eq!(table.loads.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn commits_that_always_conflict_end_in_krishiv_iceberg_expire_failed() {
    let e = expire_against(false);
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergExpireFailed);
}

#[test]
fn an_unknown_answer_with_the_snapshots_still_there_is_expire_state_unknown() {
    let e = expire_against(true);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergExpireStateUnknown
    );
}

/// Writes `meta` as a new metadata file of `catalog` and makes it the current one.
pub(super) fn make_current(catalog: &Catalog, meta: TableMetadata, name: &str) {
    let path = format!("{}/metadata/{name}.metadata.json", meta.location());
    std::fs::write(
        super::sink_tests::local_path(&path),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    catalog.restore((meta, path));
}

/// A catalog that answers with the refs' snapshots only (a server ignoring `snapshots=all`),
/// while the metadata file it names holds more.
struct RefsOnly {
    inner: std::sync::Arc<Catalog>,
}

#[async_trait]
impl CommitTable for RefsOnly {
    fn name(&self) -> String {
        "lake.db.t".to_owned()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        self.inner.commit(r, u).await
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        self.load_located(all).await.map(|(m, _)| m)
    }

    async fn load_located(
        &self,
        all: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        let (m, location) = self.inner.load_located(all).await?;
        let reached = chain(&m);
        let unreferenced: Vec<i64> = m
            .snapshots()
            .map(|s| s.snapshot_id())
            .filter(|id| !reached.contains(id))
            .collect();
        let m = edit(m, |b| b.remove_snapshots(&unreferenced));
        Ok((m, location))
    }
}

/// Design §4: `main` rolled back to the third snapshot leaves the two newer ones unreferenced,
/// as a staged WAP snapshot is; a catalog that leaves them out of its answer is refused before
/// any request or delete, since their files would look unreachable.
#[test]
fn a_snapshot_list_that_differs_from_its_metadata_file_is_refused() {
    let env = env();
    let catalog = five_snapshots(&env);
    let meta = catalog.metadata();
    let ids = chain(&meta);
    let rolled = edit(meta, |b| {
        b.set_ref(
            "main",
            SnapshotReference::new(
                ids[2],
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
    });
    make_current(&catalog, rolled, "v900-rolled");
    let files_before = super::cow_tests::live(&env, &catalog.metadata());
    let table = RefsOnly {
        inner: std::sync::Arc::clone(&catalog),
    };
    let e = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(
        e.to_string().contains("differs from its metadata file"),
        "{e}"
    );
    assert_eq!(catalog.metadata().snapshots().count(), 5);
    assert_eq!(
        super::cow_tests::live(&env, &catalog.metadata()),
        files_before
    );
    // The same table through a catalog that answers in full expires as usual.
    let done = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    assert!(done.deleted.manifest_lists >= 1, "{:?}", done.deleted);
}

/// A catalog that applies each request and then answers that the outcome is unknown.
struct LandsUnknown {
    inner: std::sync::Arc<Catalog>,
}

#[async_trait]
impl CommitTable for LandsUnknown {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        match self.inner.commit(r, u).await {
            CommitOutcome::Committed(_) => CommitOutcome::Unknown("502 bad gateway".to_owned()),
            other => other,
        }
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

/// An unknown answer to a request that landed: the probe finds it, and the cleanup runs
/// against the probe's reload as after a plain commit.
#[test]
fn an_unknown_answer_that_landed_cleans_up_against_the_reload() {
    let env = env();
    let catalog = five_snapshots(&env);
    let table = LandsUnknown {
        inner: std::sync::Arc::clone(&catalog),
    };
    let done = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    assert_eq!(catalog.metadata().snapshots().count(), 1);
    assert_eq!(done.deleted.manifest_lists, 4);
    assert_eq!(done.deleted.data_files, 1);
    assert_eq!(read_back(&env, &catalog), expected(5..40));
}

/// A catalog whose first request meets a foreign commit (a tag on `tagged`) and conflicts;
/// later requests go through.
struct ForeignTagFirst {
    inner: std::sync::Arc<Catalog>,
    tagged: i64,
    done: AtomicBool,
}

#[async_trait]
impl CommitTable for ForeignTagFirst {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        if !self.done.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let tag = TableUpdate::SetSnapshotRef {
                ref_name: "keep".to_owned(),
                reference: SnapshotReference::new(
                    self.tagged,
                    SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                ),
            };
            assert!(matches!(
                self.inner.commit(Vec::new(), vec![tag]).await,
                CommitOutcome::Committed(_)
            ));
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

/// A conflict after a foreign commit that changes the plan: the next attempt plans on the
/// reload, so the snapshot the foreign tag now keeps stays.
#[test]
fn a_conflict_replans_on_the_reload() {
    let env = env();
    let catalog = five_snapshots(&env);
    let tagged = chain(&catalog.metadata())[3];
    let table = ForeignTagFirst {
        inner: std::sync::Arc::clone(&catalog),
        tagged,
        done: AtomicBool::new(false),
    };
    let done = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    let after = catalog.metadata();
    assert_eq!(after.snapshots().count(), 2);
    assert!(after.snapshot_by_id(tagged).is_some());
    assert_eq!(done.deleted.manifest_lists, 3);
}

/// Design §4.1: a Puffin file holding the DVs of two data files is deleted only when no live
/// entry of a kept snapshot names its path. After a delete rewrote one of the two files, the
/// kept snapshot still names the Puffin file for the other: expiring every older snapshot
/// keeps it, and the table reads the same rows.
#[test]
fn a_shared_puffin_file_stays_while_a_kept_snapshot_names_it() {
    use super::cow_tests::{add_deletes, dvs_in_one_puffin, live};
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    append(&env, &catalog, range(10, 20));
    add_deletes(&env, &catalog, |files| {
        dvs_in_one_puffin(&env, "shared.puffin", files, &[0, 1])
    });
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .delete("id = 5")
        .unwrap();
    let rows = read_back(&env, &catalog);
    assert_eq!(live(&env, &catalog.metadata()).1, ["shared.puffin"]);
    let done = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap();
    assert_eq!(catalog.metadata().snapshots().count(), 1);
    assert_eq!(done.deleted.position_delete_files, 0, "{:?}", done.deleted);
    // The rewritten data file went with the old snapshots.
    assert_eq!(done.deleted.data_files, 1, "{:?}", done.deleted);
    let shared = env.at("shared.puffin");
    assert!(super::sink_tests::local_path(&shared).exists());
    assert_eq!(read_back(&env, &catalog), rows);
}

/// [`Catalog`] whose first commit turns GC off (a foreign property change) and conflicts.
struct GcTurnedOff {
    inner: std::sync::Arc<Catalog>,
    done: AtomicBool,
}

#[async_trait]
impl CommitTable for GcTurnedOff {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        if !self.done.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let off = TableUpdate::SetProperties {
                updates: [("gc.enabled".to_owned(), "false".to_owned())].into(),
            };
            assert!(matches!(
                self.inner.commit(Vec::new(), vec![off]).await,
                CommitOutcome::Committed(_)
            ));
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

/// A conflict whose reload has GC off ends the expire: no second request, nothing deleted.
#[test]
fn gc_turned_off_during_the_retries_stops_the_expire() {
    let env = env();
    let catalog = five_snapshots(&env);
    let before = catalog.metadata().snapshots().count();
    let table = GcTurnedOff {
        inner: std::sync::Arc::clone(&catalog),
        done: AtomicBool::new(false),
    };
    let e = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergProcedureGcDisabled,
        "{e}"
    );
    assert_eq!(catalog.metadata().snapshots().count(), before);
}

/// [`Catalog`] whose answers leave out the table's properties while the metadata file it names
/// has them: the file decides.
struct PropertiesDropped {
    inner: std::sync::Arc<Catalog>,
}

#[async_trait]
impl CommitTable for PropertiesDropped {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        self.inner.commit(r, u).await
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        self.load_located(all).await.map(|(m, _)| m)
    }

    async fn load_located(
        &self,
        all: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        let (meta, location) = self.inner.load_located(all).await?;
        let keys: Vec<String> = meta.properties().keys().cloned().collect();
        let meta = edit(meta, |b| b.remove_properties(&keys).unwrap());
        Ok((meta, location))
    }
}

/// The answer says nothing of `gc.enabled`, the checked metadata file turns it off: refused.
#[test]
fn the_checked_metadata_file_decides_over_the_answer() {
    let env = super::provider_tests::env();
    let t = create(&env, 2, false, &[("gc.enabled", "false")]);
    let table = PropertiesDropped {
        inner: Catalog::new(&t),
    };
    let e = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergProcedureGcDisabled,
        "{e}"
    );
}

/// [`Catalog`] whose first load answers an older state of the table (the start), so the expire's
/// first request conflicts and its committed base differs from the start.
struct StaleStart {
    inner: std::sync::Arc<Catalog>,
    start: (TableMetadata, String),
    loads: std::sync::atomic::AtomicUsize,
    /// The first commit is applied but answered as a conflict (it landed unnoticed).
    land_first: bool,
    commits: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl CommitTable for StaleStart {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
        let n = self
            .commits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let out = self.inner.commit(r, u).await;
        if self.land_first && n == 0 {
            assert!(matches!(out, CommitOutcome::Committed(_)));
            return CommitOutcome::Conflict {
                stale: false,
                class: None,
            };
        }
        out
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        self.load_located(all).await.map(|(m, _)| m)
    }

    async fn load_located(
        &self,
        all: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        if self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            let (meta, location) = self.start.clone();
            return Ok((meta, Some(location)));
        }
        self.inner.load_located(all).await
    }
}

/// Five snapshots and the state after the first two (its metadata file still on disk).
fn five_with_an_older_state(env: &Env) -> (std::sync::Arc<Catalog>, (TableMetadata, String)) {
    let t = create(env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(env, &catalog, range(0, 10));
    append(env, &catalog, range(10, 20));
    let older = catalog.state();
    append(env, &catalog, range(20, 30));
    append(env, &catalog, range(30, 40));
    Dml::open(env, &catalog, RowLevelOperation::Delete)
        .delete("id < 5")
        .unwrap();
    assert_eq!(catalog.metadata().snapshots().count(), 5);
    (catalog, older)
}

/// The cleanup reads both bases. Stale start: the start had two snapshots, the committed base
/// five, and the four removed snapshots' manifest lists all go (the start alone would give two).
/// Landed unnoticed: the first request lands but is answered as a conflict, the replan is empty,
/// and the cleanup still runs against the start. Either way the kept snapshot's manifest list stays.
#[test]
fn the_cleanup_reads_the_start_and_the_committed_base() {
    for land_first in [false, true] {
        let env = env();
        let (catalog, older) = five_with_an_older_state(&env);
        let start = if land_first { catalog.state() } else { older };
        let table = StaleStart {
            inner: std::sync::Arc::clone(&catalog),
            start,
            loads: std::sync::atomic::AtomicUsize::new(0),
            land_first,
            commits: std::sync::atomic::AtomicUsize::new(0),
        };
        let done = env
            .rt
            .block_on(expire(
                &table,
                MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                &clock(),
                &args(Some(1)),
                None,
            ))
            .unwrap();
        let after = catalog.metadata();
        assert_eq!(after.snapshots().count(), 1, "{land_first}");
        assert_eq!(
            done.deleted.manifest_lists, 4,
            "{land_first}: {:?}",
            done.deleted
        );
        let kept = after.current_snapshot().unwrap().manifest_list().to_owned();
        assert!(
            super::sink_tests::local_path(&kept).exists(),
            "{land_first}: {kept}"
        );
    }
}

/// The answer's uuid is not its metadata file's: refused before anything is planned.
#[test]
fn an_answer_whose_uuid_is_not_its_files_is_refused() {
    struct OtherUuid {
        inner: std::sync::Arc<Catalog>,
        other: TableMetadata,
    }
    #[async_trait]
    impl CommitTable for OtherUuid {
        fn name(&self) -> String {
            self.inner.name()
        }
        async fn commit(&self, r: Vec<TableRequirement>, u: Vec<TableUpdate>) -> CommitOutcome {
            self.inner.commit(r, u).await
        }
        async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
            self.load_located(all).await.map(|(m, _)| m)
        }
        async fn load_located(
            &self,
            all: bool,
        ) -> Result<(TableMetadata, Option<String>), KrishivError> {
            let (meta, location) = self.inner.load_located(all).await?;
            let meta = edit(meta, |b| b.assign_uuid(self.other.uuid()));
            Ok((meta, location))
        }
    }
    let env = env();
    let catalog = five_snapshots(&env);
    let other_env = super::provider_tests::env();
    let table = OtherUuid {
        inner: std::sync::Arc::clone(&catalog),
        other: five_snapshots(&other_env).metadata(),
    };
    let e = env
        .rt
        .block_on(expire(
            &table,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            None,
        ))
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(
        e.to_string().contains("differs from its metadata file"),
        "{e}"
    );
    assert_eq!(catalog.metadata().snapshots().count(), 5);
}

/// The files under a `file:` location, as `Table::list_under` returns them.
pub(super) fn walk_local(location: &str) -> Vec<(String, i64, String)> {
    fn rec(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                rec(&p, out);
            } else {
                out.push(p);
            }
        }
    }
    let root = std::path::PathBuf::from(location.strip_prefix("file://").unwrap_or(location));
    let mut files = Vec::new();
    rec(&root, &mut files);
    files
        .into_iter()
        .map(|p| {
            let rel = p
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            let ms = p
                .metadata()
                .unwrap()
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            (
                format!(
                    "file:{}/{rel}",
                    root.to_string_lossy().trim_end_matches('/')
                ),
                i64::try_from(ms).unwrap(),
                rel,
            )
        })
        .collect()
}

pub(super) fn orphan_args(dry_run: bool) -> super::maintenance::orphans::OrphanArgs {
    super::maintenance::orphans::OrphanArgs {
        older_than_ms: Some(FAR - 2 * 86_400_000),
        location: None,
        dry_run,
        max_concurrent_deletes: None,
        equivalences: super::maintenance::paths::Equivalences::defaults(),
        mode: super::maintenance::orphans::Mode::Error,
        stream_results: false,
        siblings: None,
    }
}

#[test]
fn remove_orphan_files_deletes_only_what_no_snapshot_names() {
    use super::maintenance::orphans::remove;
    let env = env();
    let catalog = five_snapshots(&env);
    let location = catalog.metadata().location().to_owned();
    let root = location.strip_prefix("file://").unwrap_or(&location);
    let stray = std::path::Path::new(root).join("data/stray.parquet");
    std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
    std::fs::write(&stray, b"x").unwrap();
    let hidden = std::path::Path::new(root).join("data/_hidden/y.parquet");
    std::fs::create_dir_all(hidden.parent().unwrap()).unwrap();
    std::fs::write(&hidden, b"y").unwrap();
    let list = |l: String| async move { Ok(walk_local(&l)) };
    let run = |dry| {
        env.rt
            .block_on(remove(
                &*catalog,
                MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                &clock(),
                &list,
                None,
                &orphan_args(dry),
            ))
            .unwrap()
    };
    let dry = run(true);
    assert_eq!(dry.orphans.len(), 1, "{:?}", dry.orphans);
    assert!(dry.orphans[0].ends_with("data/stray.parquet"));
    assert!(stray.exists(), "a dry run deletes nothing");
    let done = run(false);
    assert_eq!(done.orphans, dry.orphans);
    assert!(!stray.exists());
    assert!(hidden.exists(), "hidden paths are never listed");
    // Everything the table names is still there.
    assert_eq!(read_back(&env, &catalog), expected(5..40));
    assert!(run(false).orphans.is_empty());
}

#[test]
fn remove_orphan_files_refuses_a_short_interval_and_a_foreign_location() {
    use super::maintenance::orphans::remove;
    let env = env();
    let catalog = five_snapshots(&env);
    let list = |_: String| async { panic!("refused before listing") };
    let go = |a: &super::maintenance::orphans::OrphanArgs| {
        env.rt
            .block_on(remove(
                &*catalog,
                MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                &clock(),
                &list,
                None,
                a,
            ))
            .unwrap_err()
            .to_string()
    };
    let mut a = orphan_args(true);
    a.location = Some("file:///elsewhere/t".to_owned());
    assert!(go(&a).contains("nor under one of them"));
    a.location = None;
    a.older_than_ms = None;
    let near = TestClock {
        now: AtomicI64::new(1_000),
        waits: Mutex::new(Vec::new()),
        max_jitter: AtomicBool::new(false),
    };
    let e = env
        .rt
        .block_on(remove(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &near,
            &list,
            None,
            &super::maintenance::orphans::OrphanArgs {
                older_than_ms: Some(900),
                ..orphan_args(true)
            },
        ))
        .map(|_| ());
    // The default is three days before `near`, which is fine; a given one is not:
    assert!(e.unwrap_err().to_string().contains("less than 24 hours"));
}

#[test]
fn the_cleanup_path_sets_are_charged_and_a_refusing_pool_deletes_nothing() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    // Roomy pool: the same result as without one, and the charge is released at the end.
    let env = env();
    let catalog = five_snapshots(&env);
    let pool: std::sync::Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let done = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            Some(&pool),
        ))
        .unwrap();
    assert_eq!(done.deleted.manifest_lists, 4);
    assert!(pool.peak_reserved() > 0, "the path sets were charged");
    assert_eq!(pool.reserved(), 0, "the charge is released at the end");

    // A pool too small for them: the snapshots are removed, no file is deleted, the memory error.
    let env = super::provider_tests::env();
    let catalog = five_snapshots(&env);
    let lists: Vec<String> = catalog
        .metadata()
        .snapshots()
        .map(|s| s.manifest_list().to_owned())
        .collect();
    let small: std::sync::Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(64),
        ..MemoryConfig::default()
    });
    let e = env
        .rt
        .block_on(expire(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &args(Some(1)),
            Some(&small),
        ))
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    assert_eq!(
        catalog.metadata().snapshots().count(),
        1,
        "the snapshots are removed"
    );
    assert_eq!(lists.len(), 5);
    for l in &lists {
        let p = l.strip_prefix("file://").unwrap_or(l);
        assert!(std::path::Path::new(p).exists(), "{l} is kept");
    }
}

/// Review of #1059, finding 2: `remove_orphan_files` holds one charge over its valid set, listing
/// and identity map for the whole call; a roomy pool sees it and gets it back, a small one
/// refuses the call before any delete.
#[test]
fn the_orphan_path_sets_are_charged_for_the_whole_call() {
    use super::maintenance::orphans::remove;
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let env = env();
    let catalog = five_snapshots(&env);
    let location = catalog.metadata().location().to_owned();
    let root = location.strip_prefix("file://").unwrap_or(&location);
    let stray = std::path::Path::new(root).join("data/stray.parquet");
    std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
    std::fs::write(&stray, b"x").unwrap();
    let list = |l: String| async move { Ok(walk_local(&l)) };
    let run = |pool: &std::sync::Arc<dyn MemoryPool>| {
        env.rt.block_on(remove(
            &*catalog,
            MetadataReader::plain(&env.reg.file_io(), 1 << 30),
            &clock(),
            &list,
            Some(pool),
            &orphan_args(false),
        ))
    };
    // Every listed file is charged as well as the valid set: more than the valid set alone.
    let files = walk_local(&location).len();
    let small: std::sync::Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit: Some(64 * files),
        ..MemoryConfig::default()
    });
    let e = run(&small).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    assert!(stray.exists(), "a refused call deletes nothing");
    assert_eq!(small.reserved(), 0);

    let pool: std::sync::Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let done = run(&pool).unwrap();
    assert_eq!(done.orphans.len(), 1);
    assert!(!stray.exists());
    // The listing, the identity map and the orphans on top of the valid set.
    assert!(
        pool.peak_reserved() > 4 * 64 * files,
        "{}",
        pool.peak_reserved()
    );
    assert_eq!(pool.reserved(), 0, "the charge is released at the end");
    assert_eq!(read_back(&env, &catalog), expected(5..40));
}

/// Review of #1059, finding 1: the real listing (not `walk_local`) names a file by its own name, on
/// object_store's `LocalFileSystem` and on krishiv-io's `SettledLocalFileSystem`, for names with
/// `%20`, `#`, `+`, `~`, `[`, a space and non-ASCII text; `remove` finds exactly those strays and
/// deletes the very files.
#[test]
fn a_real_listing_keeps_escaped_names() {
    use super::maintenance::orphans::remove;
    let names = [
        "data/p=a%20b/x.parquet",
        "data/p=a#b/x.parquet",
        "data/p=a+b/x.parquet",
        "data/p=a~1[0]/x.parquet",
        "data/p=a b/x.parquet",
        "data/p=é/x.parquet",
    ];
    let stores: [std::sync::Arc<dyn object_store::ObjectStore>; 2] = [
        std::sync::Arc::new(object_store::local::LocalFileSystem::new()),
        std::sync::Arc::new(krishiv_io::SettledLocalFileSystem::new()),
    ];
    for store in stores {
        let env = super::provider_tests::env_on(store, krishiv_io::IoConfig::default());
        let catalog = five_snapshots(&env);
        let location = catalog.metadata().location().to_owned();
        let root = std::path::PathBuf::from(location.strip_prefix("file://").unwrap_or(&location));
        for n in names {
            let p = root.join(n);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(&p, b"x").unwrap();
        }
        let registered = env.reg.registered().unwrap();
        let mut listed: Vec<String> = env
            .rt
            .block_on(super::table::list_under(&registered, &location))
            .unwrap()
            .into_iter()
            .map(|(uri, _, rel)| {
                // Qualified as Hadoop's `listStatus` qualifies it: `file:///a` lists `file:/a/...`.
                let bare = location.strip_prefix("file://").unwrap_or(&location);
                assert_eq!(uri, format!("file:{}/{rel}", bare.trim_end_matches('/')));
                rel
            })
            .collect();
        let mut walked: Vec<String> = walk_local(&location)
            .into_iter()
            .map(|(_, _, r)| r)
            .collect();
        listed.sort();
        walked.sort();
        assert_eq!(
            listed, walked,
            "the listing names every file by its own name"
        );

        let list = |l: String| {
            let r = &registered;
            async move { super::table::list_under(r, &l).await }
        };
        let run = |dry| {
            env.rt
                .block_on(remove(
                    &*catalog,
                    MetadataReader::plain(&env.reg.file_io(), 1 << 30),
                    &clock(),
                    &list,
                    None,
                    &orphan_args(dry),
                ))
                .unwrap()
        };
        let mut want: Vec<String> = names
            .iter()
            .map(|n| format!("file:{}/{n}", root.to_string_lossy().trim_end_matches('/')))
            .collect();
        want.sort();
        let mut dry = run(true).orphans;
        dry.sort();
        assert_eq!(dry, want, "only the strays, under their own names");
        assert!(
            names.iter().all(|n| root.join(n).exists()),
            "a dry run deletes nothing"
        );
        run(false);
        assert!(
            names.iter().all(|n| !root.join(n).exists()),
            "the very files are deleted"
        );
        assert_eq!(read_back(&env, &catalog), expected(5..40));
        assert!(run(true).orphans.is_empty());
    }
}

/// The catalog side of a `CALL`: hands out the table loaded for it, committing through its catalog.
#[derive(Debug)]
struct OneTable {
    table: Mutex<Option<super::table::IcebergTable>>,
    siblings: Option<super::maintenance::SiblingLocations>,
}

impl super::maintenance::ProcedureTables for OneTable {
    fn open<'a>(
        &'a self,
        _name: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<super::table::IcebergTable, KrishivError>>
    {
        let t = self
            .table
            .lock()
            .unwrap()
            .take()
            .expect("one open per call");
        Box::pin(async move { Ok(t) })
    }

    fn sibling_locations<'a>(
        &'a self,
        _name: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<Option<super::maintenance::SiblingLocations>, KrishivError>,
    > {
        Box::pin(async move { Ok(self.siblings.clone()) })
    }
}

/// A `CALL` without a sibling listing: the trait's default answers `None`.
#[derive(Debug)]
struct NoListing(OneTable);

impl super::maintenance::ProcedureTables for NoListing {
    fn open<'a>(
        &'a self,
        name: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<super::table::IcebergTable, KrishivError>>
    {
        self.0.open(name)
    }
}

#[test]
fn the_procedure_entry_parses_its_arguments_and_lists_the_orphans() {
    use krishiv_plan::procedure::{ProcedureContext, ProcedureValue as V};
    let env = env();
    let catalog = five_snapshots(&env);
    let location = catalog.metadata().location().to_owned();
    let root = std::path::PathBuf::from(location.strip_prefix("file://").unwrap_or(&location));
    let stray = root.join("data/stray.parquet");
    std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
    std::fs::write(&stray, b"x").unwrap();
    let ten_days = std::time::Duration::from_secs(10 * 86_400);
    std::fs::File::options()
        .write(true)
        .open(&stray)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - ten_days)
        .unwrap();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    let tables = |siblings| OneTable {
        table: Mutex::new(Some(
            env.rt
                .block_on(super::table::IcebergTable::load(
                    &env.reg,
                    &catalog.location(),
                    "db",
                    "t",
                ))
                .unwrap()
                .with_committer(std::sync::Arc::clone(&catalog) as std::sync::Arc<dyn CommitTable>),
        )),
        siblings,
    };
    let p = super::maintenance::procedure("remove_orphan_files", std::sync::Arc::new(tables(None)))
        .unwrap();
    assert!(!p.modifies_table());
    // table, older_than, location, dry_run, max_concurrent_deletes, file_list_view,
    // equal_schemes, equal_authorities, prefix_mismatch_mode, prefix_listing, stream_results.
    let two_days_ago_us = (std::time::SystemTime::now()
        - std::time::Duration::from_secs(2 * 86_400))
    .duration_since(std::time::UNIX_EPOCH)
    .unwrap()
    .as_micros();
    let call = |p: &std::sync::Arc<dyn krishiv_plan::procedure::Procedure>, args: Vec<V>| {
        env.rt.block_on(p.call(&ctx, args))
    };
    let dry = vec![
        V::String("db.t".to_owned()),
        V::TimestampMicros(i64::try_from(two_days_ago_us).unwrap()),
        V::String(location),
        V::Boolean(true),
        V::Long(2),
        V::Boolean(false),
        V::StringMap(vec![("s3a".to_owned(), "s3".to_owned())]),
        V::StringMap(Vec::new()),
        V::String("error".to_owned()),
        V::Null,
        V::Boolean(true),
    ];
    let batch = call(&p, dry).unwrap();
    assert_eq!(batch.schema().field(0).name(), "orphan_file_location");
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert!(
        col.value(0).ends_with("data/stray.parquet"),
        "{:?}",
        col.value(0)
    );
    assert!(stray.exists(), "a dry run deletes nothing");

    // The default sibling listing (none) and the default older_than (three days) also run.
    let defaults = super::maintenance::procedure(
        "remove_orphan_files",
        std::sync::Arc::new(NoListing(tables(None))),
    )
    .unwrap();
    let batch = call(&defaults, vec![V::String("db.t".to_owned())]).unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert!(!stray.exists(), "the stray is deleted");
    assert_eq!(read_back(&env, &catalog), expected(5..40));

    // A sibling listing that names no nested table changes nothing.
    let listed = super::maintenance::procedure(
        "remove_orphan_files",
        std::sync::Arc::new(tables(Some(vec![(
            "db.u".to_owned(),
            "file:///elsewhere/u".to_owned(),
        )]))),
    )
    .unwrap();
    assert_eq!(
        call(&listed, vec![V::String("db.t".to_owned())])
            .unwrap()
            .num_rows(),
        0
    );

    // Refusals: an empty table name, a bad mode, a bad concurrency, the unsupported options.
    let class = |args: Vec<V>| call(&p, args).unwrap_err().error_class();
    assert_eq!(
        class(vec![V::String(String::new())]),
        ErrorClass::KrishivIcebergProcedureArgument
    );
    assert_eq!(
        class(Vec::new()),
        ErrorClass::KrishivIcebergProcedureArgument
    );
    let with = |i: usize, v: V| {
        let mut a = vec![V::Null; 11];
        a[0] = V::String("db.t".to_owned());
        a[i] = v;
        a
    };
    assert_eq!(
        class(with(4, V::Long(0))),
        ErrorClass::KrishivIcebergProcedureArgument
    );
    assert_eq!(
        class(with(8, V::String("sometimes".to_owned()))),
        ErrorClass::KrishivIcebergProcedureArgument
    );
    assert_eq!(
        class(with(5, V::String("v".to_owned()))),
        ErrorClass::KrishivUnsupportedFeature
    );
    assert_eq!(
        class(with(9, V::Boolean(true))),
        ErrorClass::KrishivUnsupportedFeature
    );
}
