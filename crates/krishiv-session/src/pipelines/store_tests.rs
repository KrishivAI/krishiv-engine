// SPDX-License-Identifier: Apache-2.0
//! Tests of the pipeline catalog's one deploy write.

use super::member_states::MemberState;
use super::*;
use crate::mv::store::MvState;
use crate::pipelines::record::tests::{ann, name, sample, view};

/// A write of `version` of pipeline `id` with the given materialized views.
fn write(id: &str, version: u64, members: &[(&str, Option<StoredDecision>)]) -> DeployWrite {
    let mut deployment = sample();
    deployment.pipeline_id = id.to_owned();
    deployment.version = version;
    deployment.parent_version = version.checked_sub(1).filter(|v| *v > 0);
    deployment.members = members
        .iter()
        .map(|(ident, decision)| {
            let mut member = view();
            member.ident = name(ident);
            member.decision = *decision;
            member
        })
        .collect();
    DeployWrite {
        expected: deployment.parent_version,
        deployment: Arc::new(deployment),
        name: None,
        alias: None,
        storage: None,
        retention: Retention {
            keep: 100,
            ..Retention::default()
        },
    }
}

fn claim(catalog: &PipelineCatalog, uri: &str) -> Option<StorageClaim> {
    Some(StorageClaim {
        uri: uri.to_owned(),
        adopted_marker: None,
        read_at: catalog.storage_version(),
    })
}

/// The whole catalog as text, to show that a refused write changed nothing.
fn state(catalog: &PipelineCatalog) -> String {
    format!("{catalog:?}")
}

const FULL: Option<StoredDecision> = Some(StoredDecision::FullRefresh);
const KEEP: Option<StoredDecision> = Some(StoredDecision::Keep);

#[test]
fn a_deploy_moves_the_pointer_and_keeps_the_old_version() {
    let mut catalog = PipelineCatalog::default();
    let mut first = write("p", 1, &[("c.s.a", None)]);
    first.name = Some("nightly".to_owned());
    catalog.deploy(first).unwrap();
    catalog.deploy(write("p", 2, &[("c.s.a", FULL)])).unwrap();
    assert_eq!(catalog.row("p").unwrap().current_version, 2);
    assert_eq!(catalog.versions("p").collect::<Vec<_>>(), [1, 2]);
    assert_eq!(catalog.deployment("p", 1).unwrap().version, 1);
    assert_eq!(catalog.id_of_name("nightly"), Some("p"));
    assert_eq!(catalog.owner_of(&name("c.s.a")), Some("p"));
}

#[test]
fn the_second_of_two_deploys_from_one_version_changes_nothing() {
    let mut catalog = PipelineCatalog::default();
    catalog.deploy(write("p", 1, &[("c.s.a", None)])).unwrap();
    catalog.deploy(write("p", 2, &[("c.s.a", None)])).unwrap();
    let before = state(&catalog);
    let refused = catalog.deploy(write("p", 2, &[("c.s.b", None)]));
    assert_eq!(refused, Err(DeployRefused::Moved { version: Some(2) }));
    // So does a first deploy of a pipeline that exists, and one of a pipeline that does not.
    let refused = catalog.deploy(write("p", 1, &[("c.s.b", None)]));
    assert_eq!(refused, Err(DeployRefused::Moved { version: Some(2) }));
    let refused = catalog.deploy(write("q", 2, &[("c.s.b", None)]));
    assert_eq!(refused, Err(DeployRefused::Moved { version: None }));
    assert_eq!(state(&catalog), before);
}

#[test]
fn two_first_deploys_of_one_name_make_one_pipeline() {
    let mut catalog = PipelineCatalog::default();
    let named = |id| DeployWrite {
        name: Some("nightly".to_owned()),
        alias: None,
        ..write(id, 1, &[])
    };
    catalog.deploy(named("p")).unwrap();
    assert_eq!(
        catalog.deploy(named("q")),
        Err(DeployRefused::Moved { version: Some(1) })
    );
    assert!(catalog.row("q").is_none());
}

#[test]
fn a_deploy_prepared_for_the_previous_owner_is_refused() {
    let mut catalog = PipelineCatalog::default();
    catalog.deploy(write("p", 1, &[])).unwrap();
    catalog.rows.get_mut("p").unwrap().owner = OwnerIdentity {
        name: "bob".to_owned(),
        ..ann()
    };
    assert_eq!(
        catalog.deploy(write("p", 2, &[])),
        Err(DeployRefused::Moved { version: Some(1) })
    );
}

#[test]
fn racing_nested_first_deploys_one_wins() {
    for (winner, loser) in [
        ("s3://b/p", "s3://b/p/x"),
        ("s3://b/p/x", "s3://b/p"),
        ("s3://b", "s3://b/p"),
        ("s3://b/p", "s3://b/p"),
    ] {
        let mut catalog = PipelineCatalog::default();
        let mut one = write("p", 1, &[]);
        one.storage = claim(&catalog, winner);
        let mut two = write("q", 1, &[]);
        two.storage = claim(&catalog, loser);
        catalog.deploy(one).unwrap();
        let before = state(&catalog);
        assert_eq!(
            catalog.deploy(two.clone()),
            Err(DeployRefused::StorageVersionMoved)
        );
        // The retry reads the winner's claim.
        two.storage = claim(&catalog, loser);
        assert_eq!(
            catalog.deploy(two),
            Err(DeployRefused::StorageConflict {
                pipeline_id: "p".to_owned()
            }),
            "{winner} {loser}"
        );
        assert_eq!(state(&catalog), before);
        assert_eq!(catalog.storage_mapping(winner).unwrap().pipeline_id, "p");
    }
}

#[test]
fn sibling_prefix_storage_allowed() {
    let mut catalog = PipelineCatalog::default();
    for (id, uri) in [("p", "s3://b/p"), ("q", "s3://b/p2"), ("r", "gs://b/p")] {
        let mut first = write(id, 1, &[]);
        first.storage = claim(&catalog, uri);
        catalog.deploy(first).unwrap();
    }
    assert_eq!(catalog.storage_version(), 3);
    // A redeploy sets no location, so it never contends on the count.
    catalog.deploy(write("p", 2, &[])).unwrap();
    assert_eq!(catalog.storage_version(), 3);
    assert_eq!(
        catalog.row("p").unwrap().storage.as_deref(),
        Some("s3://b/p")
    );
}

#[test]
fn a_dataset_belongs_to_one_pipeline_until_it_is_removed() {
    let mut catalog = PipelineCatalog::default();
    catalog
        .deploy(write("p", 1, &[("c.s.a", None), ("c.s.b", None)]))
        .unwrap();
    let before = state(&catalog);
    let refused = catalog.deploy(write("q", 1, &[("c.s.c", None), ("c.s.a", None)]));
    assert_eq!(
        refused,
        Err(DeployRefused::DatasetOwned {
            member: name("c.s.a"),
            pipeline_id: "p".to_owned()
        })
    );
    assert_eq!(state(&catalog), before);

    // removed_member_can_join_other_pipeline
    catalog.deploy(write("p", 2, &[("c.s.b", None)])).unwrap();
    assert_eq!(catalog.owner_of(&name("c.s.a")), None);
    let row = catalog.row("p").unwrap();
    assert_eq!(row.untag_pending, BTreeSet::from([name("c.s.a")]));
    catalog.deploy(write("q", 1, &[("c.s.a", None)])).unwrap();
    assert_eq!(catalog.owner_of(&name("c.s.a")), Some("q"));
    assert_eq!(catalog.owner_of(&name("c.s.b")), Some("p"));
}

#[test]
fn a_member_added_again_is_not_untagged() {
    let mut catalog = PipelineCatalog::default();
    catalog.deploy(write("p", 1, &[("c.s.a", None)])).unwrap();
    catalog.deploy(write("p", 2, &[])).unwrap();
    // Another deploy between the removal and the run keeps the entry.
    catalog.deploy(write("p", 3, &[("c.s.b", None)])).unwrap();
    assert_eq!(catalog.row("p").unwrap().untag_pending.len(), 1);
    catalog.deploy(write("p", 4, &[("c.s.a", None)])).unwrap();
    assert_eq!(
        catalog.row("p").unwrap().untag_pending,
        BTreeSet::from([name("c.s.b")])
    );
}

#[test]
fn a_temporary_view_and_a_sink_are_no_datasets_of_the_catalog() {
    let mut catalog = PipelineCatalog::default();
    for id in ["p", "q"] {
        let mut first = write(id, 1, &[("v", None), ("k", None)]);
        let deployment = Arc::make_mut(&mut first.deployment);
        deployment.members[0].kind = StoredKind::TemporaryView;
        deployment.members[1].kind = StoredKind::Sink;
        catalog.deploy(first).unwrap();
    }
    assert_eq!(catalog.owner_of(&name("v")), None);
    catalog.deploy(write("p", 2, &[])).unwrap();
    assert!(catalog.row("p").unwrap().untag_pending.is_empty());
}

/// Deploys versions `1..=decisions.len()` of one member, keeping one, all refreshed at `at`.
fn history(decisions: &[Option<StoredDecision>], at: Option<u64>) -> PipelineCatalog {
    let mut catalog = PipelineCatalog::default();
    for (version, decision) in (1..).zip(decisions) {
        let mut next = write("p", version, &[("c.s.a", *decision)]);
        next.retention = Retention {
            keep: 1,
            held: BTreeSet::new(),
            refreshed: at.map(|v| (name("c.s.a"), v)).into_iter().collect(),
        };
        catalog.deploy(next).unwrap();
    }
    catalog
}

#[test]
fn versions_past_the_retention_go_unless_something_needs_them() {
    let kept = |catalog: &PipelineCatalog| catalog.versions("p").collect::<Vec<_>>();
    // Never refreshed: the first refresh is a full one, so no old version is needed.
    assert_eq!(kept(&history(&[None; 4], None)), [4]);
    // Not refreshed since version 2, whose fingerprint the next run compares with.
    assert_eq!(kept(&history(&[None; 5], Some(2))), [2, 3, 4, 5]);

    let mut catalog = history(&[None; 5], Some(1));
    let mut next = write("p", 6, &[("c.s.a", None)]);
    next.retention = Retention {
        keep: 2,
        held: BTreeSet::from([3]),
        refreshed: BTreeMap::from([(name("c.s.a"), 5), (name("c.s.gone"), 1)]),
    };
    catalog.deploy(next).unwrap();
    assert_eq!(kept(&catalog), [3, 5, 6]);
}

#[test]
fn aged_out_full_refresh_still_applied() {
    // Version 2 asks for a full refresh, a later `keep` does not take it back, and both age out.
    let total = MAX_UNREFRESHED_VERSIONS + 3;
    let mut decisions = vec![None; total];
    decisions[1] = FULL;
    decisions[2] = KEEP;
    let mut catalog = history(&decisions, Some(1));
    assert_eq!(catalog.versions("p").count(), MAX_UNREFRESHED_VERSIONS);
    let carried = |catalog: &PipelineCatalog| {
        let row = catalog.row("p").unwrap();
        row.carried_decisions.get(&name("c.s.a")).copied()
    };
    assert_eq!(
        carried(&catalog),
        Some(CarriedDecision {
            decision: StoredDecision::FullRefresh,
            version: 3
        })
    );

    // Refreshed under version 3: the entry is stale and goes with the next deploy.
    let version = u64::try_from(total).unwrap() + 1;
    let mut next = write("p", version, &[("c.s.a", None)]);
    next.retention.refreshed = BTreeMap::from([(name("c.s.a"), 3)]);
    catalog.deploy(next).unwrap();
    assert_eq!(carried(&catalog), None);
}

#[test]
fn a_covered_full_refresh_does_not_strengthen_a_later_keep() {
    let mut catalog = history(&[None, KEEP], Some(1));
    let row = catalog.rows.get_mut("p").unwrap();
    row.carried_decisions = BTreeMap::from([
        (
            name("c.s.a"),
            CarriedDecision {
                decision: StoredDecision::FullRefresh,
                version: 1,
            },
        ),
        (
            name("c.s.gone"),
            CarriedDecision {
                decision: StoredDecision::Keep,
                version: 9,
            },
        ),
    ]);
    // Drops version 2 (its `keep` is pending: the last refresh was under 1).
    let keep = Arc::clone(catalog.deployment("p", 2).unwrap());
    let members = BTreeSet::from([&keep.members[0].ident]);
    let refreshed = BTreeMap::from([(name("c.s.a"), 1)]);
    let row = catalog.rows.get_mut("p").unwrap();
    carry(row, &[Arc::clone(&keep)], &members, &refreshed);
    assert_eq!(
        row.carried_decisions,
        BTreeMap::from([(
            name("c.s.a"),
            CarriedDecision {
                decision: StoredDecision::Keep,
                version: 2
            }
        )])
    );
}

#[test]
fn a_refused_deploy_leaves_the_catalog_epoch() {
    use crate::store::{CatalogStore, InMemoryCatalogStore};

    let store = InMemoryCatalogStore::default();
    store.deploy_pipeline(write("p", 1, &[])).unwrap();
    let epoch = store.epoch();
    assert!(store.deploy_pipeline(write("p", 1, &[])).is_err());
    assert_eq!(store.epoch(), epoch);
    assert_eq!(store.pipelines(|p| p.versions("p").count()), 1);
}

#[test]
fn a_full_refresh_is_pending_until_a_refresh_under_its_version_or_later() {
    let a = name("c.s.a");
    let catalog = history(&[None, FULL, KEEP], Some(1));
    let at = |version| {
        catalog
            .progress("p", &BTreeMap::from([(a.clone(), version)]))
            .pending_full
            .contains(&a)
    };
    assert!(at(1), "a later `keep` does not cancel it");
    assert!(!at(2));
    assert!(!at(3));
    let never = catalog.progress("p", &BTreeMap::new());
    assert!(never.refreshed.is_empty() && never.pending_full.is_empty());
}

#[test]
fn a_carried_full_refresh_is_pending_too() {
    let a = name("c.s.a");
    let mut catalog = history(&[None], Some(1));
    let row = catalog.rows.get_mut("p").unwrap();
    row.carried_decisions = BTreeMap::from([(
        a.clone(),
        CarriedDecision {
            decision: StoredDecision::FullRefresh,
            version: 5,
        },
    )]);
    let at = |version| {
        let refreshed = BTreeMap::from([(a.clone(), version)]);
        !catalog.progress("p", &refreshed).pending_full.is_empty()
    };
    assert!(at(4));
    assert!(!at(5));
}

#[test]
fn a_member_state_is_replaced_only_at_the_revision_that_was_read() {
    let mut catalog = PipelineCatalog::default();
    catalog.deploy(write("p", 1, &[("c.s.a", None)])).unwrap();
    let a = name("c.s.a");
    let at = |epoch| MemberState {
        table_id: Some("t".to_owned()),
        state: MvState {
            epoch,
            ..MvState::default()
        },
    };
    assert_eq!(
        catalog.replace_member_state("p", &a, 1, Some(1), at(1)),
        None
    );
    let first = catalog.replace_member_state("p", &a, 1, None, at(1));
    assert!(first.is_some());
    // The second of two refreshes that read no state, and of two that read the first one.
    assert_eq!(catalog.replace_member_state("p", &a, 1, None, at(9)), None);
    let second = catalog.replace_member_state("p", &a, 1, first, at(2));
    assert!(second > first);
    assert_eq!(catalog.replace_member_state("p", &a, 1, first, at(9)), None);
    assert_eq!(catalog.member_state("p", &a).unwrap().member, at(2));
    assert!(catalog.member_state("q", &a).is_none());
}

#[test]
fn a_member_state_goes_with_the_member_and_stays_over_a_changed_definition() {
    let mut catalog = PipelineCatalog::default();
    let (a, b) = (name("c.s.a"), name("c.s.b"));
    let both = [("c.s.a", None), ("c.s.b", None)];
    catalog.deploy(write("p", 1, &both)).unwrap();
    let state = MemberState::default;
    let old = catalog.replace_member_state("p", &a, 1, None, state());
    catalog
        .replace_member_state("p", &b, 1, None, state())
        .unwrap();
    catalog.deploy(write("p", 2, &[("c.s.b", FULL)])).unwrap();
    assert!(catalog.member_state("p", &a).is_none());
    assert!(catalog.member_state("p", &b).is_some());
    // The run of version 1 is still open: it brings nothing back, also once the member is there again.
    assert_eq!(catalog.replace_member_state("p", &a, 1, old, state()), None);
    catalog.deploy(write("p", 3, &both)).unwrap();
    assert_eq!(
        catalog.replace_member_state("p", &a, 1, None, state()),
        None
    );
    let new = catalog.replace_member_state("p", &a, 3, None, state());
    assert!(new > old, "a revision is never given twice");
}

#[test]
fn the_saved_state_of_a_removed_member_is_listed_until_it_is_deleted() {
    let mut catalog = PipelineCatalog::default();
    let (a, b) = (name("c.s.a"), name("c.s.b"));
    let both = [("c.s.a", None), ("c.s.b", None)];
    catalog.deploy(write("p", 1, &both)).unwrap();
    for (member, query_id) in [(&a, "qa"), (&b, "qb")] {
        let mut state = MemberState::default();
        state.state.root = Some(crate::mv::store::RootRef {
            location: "/r".to_owned(),
            query_id: query_id.to_owned(),
            epoch: 1,
            source_rows: BTreeMap::new(),
        });
        catalog
            .replace_member_state("p", member, 1, None, state)
            .unwrap();
    }
    assert!(catalog.removed_roots("p").is_empty());
    catalog.deploy(write("p", 2, &[("c.s.b", None)])).unwrap();
    let removed = [(a, "qa".to_owned())];
    assert_eq!(catalog.removed_roots("p"), removed);
    catalog.forget_removed_roots("p", &[(b, "qa".to_owned())]);
    assert_eq!(catalog.removed_roots("p"), removed);
    catalog.forget_removed_roots("p", &removed);
    assert!(catalog.removed_roots("p").is_empty());
}
