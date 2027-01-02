// SPDX-License-Identifier: Apache-2.0
//! Tests of the entry and the state folder of a pipeline's materialized view.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::catalog::declared_pins::Pins;
use crate::mv::store::RootRef;
use crate::pipelines::record::tests::{name, sample, view};
use crate::pipelines::store::{DeployWrite, Retention};

const STORAGE: Option<&str> = Some("file:///lake/a%20b");

fn deployment(members: &[&str]) -> PipelineDeployment {
    let mut deployment = sample();
    deployment.version = 1;
    deployment.parent_version = None;
    deployment.members = members
        .iter()
        .map(|ident| {
            let mut member = view();
            member.ident = name(ident);
            member.format = Some(StoredFormat::Iceberg);
            member
        })
        .collect();
    deployment
}

fn deployed(deployment: &PipelineDeployment) -> InMemoryCatalogStore {
    let catalog = InMemoryCatalogStore::default();
    let write = DeployWrite {
        expected: None,
        deployment: Arc::new(deployment.clone()),
        name: None,
        alias: None,
        storage: None,
        retention: Retention {
            keep: 100,
            ..Retention::default()
        },
    };
    catalog.change_pipelines(|pipelines| pipelines.deploy(write).unwrap());
    catalog
}

#[test]
fn what_one_refresh_saves_the_next_one_loads() {
    let deployment = deployment(&["c.s.a"]);
    let catalog = deployed(&deployment);
    let home = MemberHome::new(&catalog, &deployment, &deployment.members[0], STORAGE).unwrap();

    let StoredMv {
        mut entry,
        revision,
    } = home.load();
    assert_eq!(
        (entry.table_id.as_deref(), &entry.state),
        (None, &MvState::default())
    );
    assert_eq!(entry.name, name("c.s.a"));
    assert_eq!(entry.owner.name, "ann");
    assert_eq!(entry.definition.primary_key, ["a"]);

    entry.table_id = Some("t".to_owned());
    entry.state.epoch = 3;
    let first = home.save(entry.clone(), revision).unwrap();
    let again = home.load();
    assert_eq!((again.entry.clone(), again.revision), (entry, first));
    // Not the view of another run, which read the member before.
    assert!(home.save(again.entry.clone(), revision).is_err());
    assert!(home.save(again.entry, first).unwrap() > first);
}

#[test]
fn each_query_of_each_member_has_its_own_folder_in_the_storage() {
    let deployment = deployment(&["c.s.a", "c.s.b"]);
    let catalog = InMemoryCatalogStore::default();
    let folders: Vec<PathBuf> = deployment
        .members
        .iter()
        .map(|member| {
            MemberHome::new(&catalog, &deployment, member, STORAGE)
                .unwrap()
                .root_folder("q")
        })
        .collect();
    assert_ne!(folders[0], folders[1]);
    for folder in &folders {
        assert!(folder.starts_with("/lake/a b/_krishiv_state"), "{folder:?}");
        assert!(folder.ends_with("q"), "{folder:?}");
    }
}

#[test]
fn a_member_without_a_local_folder_or_a_query_text_keeps_no_state() {
    let deployment = deployment(&["c.s.a"]);
    let catalog = InMemoryCatalogStore::default();
    let keeps = |member: &Member, storage| {
        MemberHome::new(&catalog, &deployment, member, storage).is_some()
    };
    let member = &deployment.members[0];
    assert!(keeps(member, STORAGE));
    assert!(!keeps(member, None));
    assert!(!keeps(member, Some("s3://bucket/p")));

    let mut other = member.clone();
    other.source = Some(StoredDefinition::Connect {
        relation: Vec::new(),
        spark_version: "4.2.0".to_owned(),
    });
    assert!(!keeps(&other, STORAGE));
    let mut other = member.clone();
    other.format = None;
    assert!(!keeps(&other, STORAGE));
}

#[test]
fn a_member_that_keeps_no_state_is_known_to_be_recomputed_before_it_runs() {
    let deployment = deployment(&["c.s.a"]);
    let keeps = &deployment.members[0];
    let mut other = keeps.clone();
    other.format = None;
    let effective = |member, planned| IncrementalRefresher.effective(member, planned);
    for planned in [
        RefreshKind::Initial,
        RefreshKind::Incremental,
        RefreshKind::Full,
    ] {
        assert_eq!(effective(keeps, planned), (planned, None));
    }
    assert_eq!(
        effective(&other, RefreshKind::Incremental),
        (RefreshKind::Full, Some("full_recompute_only"))
    );
    assert_eq!(
        effective(&other, RefreshKind::Initial),
        (RefreshKind::Initial, None)
    );
}

#[test]
fn a_run_records_what_the_refresh_did_and_says_no_reason_twice() {
    let ran = |reasons: &[RefreshReason]| Ran::Full(reasons.to_vec());
    for (planned, ran, kind, reasons) in [
        (
            RefreshKind::Incremental,
            Ran::Incremental,
            RefreshKind::Incremental,
            vec![],
        ),
        (
            RefreshKind::Incremental,
            Ran::Nothing,
            RefreshKind::Incremental,
            vec!["no_source_change"],
        ),
        (
            RefreshKind::Incremental,
            ran(&[RefreshReason::ExpiredSourceSnapshot]),
            RefreshKind::Full,
            vec!["expired_source_snapshot"],
        ),
        (
            RefreshKind::Initial,
            ran(&[RefreshReason::InitialRefresh]),
            RefreshKind::Initial,
            vec![],
        ),
        (
            RefreshKind::Full,
            ran(&[
                RefreshReason::FullRequested,
                RefreshReason::DefinitionChanged,
            ]),
            RefreshKind::Full,
            vec!["definition_changed"],
        ),
    ] {
        let expected = reasons.into_iter().map(str::to_owned).collect();
        assert_eq!(
            outcome(planned, &ran),
            (kind, expected),
            "{planned:?} {ran:?}"
        );
    }
}

#[test]
fn only_snapshots_of_this_run_are_pinned() {
    let iceberg = |snapshot_id| TableVersion::Iceberg {
        table_uuid: "t".to_owned(),
        ref_name: "main".to_owned(),
        snapshot_id,
    };
    let one = |version| pins(&BTreeMap::from([(name("c.s.a"), version)]), false);
    let mut expected = Pins::new(false);
    expected.pin(&name("c.s.a"), "t", -4);
    assert_eq!(one(iceberg(Some(-4))), expected);
    assert!(one(iceberg(None)).is_empty());
    assert!(one(TableVersion::Delta { version: 4 }).is_empty());
}

#[test]
fn a_refresh_without_state_gives_up_what_was_saved() {
    let deployment = deployment(&["c.s.a"]);
    let catalog = deployed(&deployment);
    let member = &deployment.members[0];
    // Nothing recorded, nothing to give up.
    give_up_state(&catalog, &deployment, member).unwrap();
    let home = MemberHome::new(&catalog, &deployment, member, STORAGE).unwrap();
    let StoredMv {
        mut entry,
        revision,
    } = home.load();
    assert_eq!(revision, NOT_RECORDED);

    let query_id = "8f14e45f-ceea-467f-9a3c-1f5ab1f0c0de".to_owned();
    entry.state.root = Some(RootRef {
        location: "/r".to_owned(),
        query_id: query_id.clone(),
        epoch: 2,
        source_rows: BTreeMap::new(),
    });
    entry.state.table_version = Some(7);
    entry.state.source_versions = BTreeMap::from([("s".to_owned(), "t@1".to_owned())]);
    home.save(entry, revision).unwrap();

    give_up_state(&catalog, &deployment, member).unwrap();
    let state = home.load().entry.state;
    assert!(state.root.is_none() && state.source_versions.is_empty());
    assert_eq!(state.table_version, Some(7));
    // A commit it may still make is recognised.
    assert_eq!(state.abandoned_roots[0].query_id, query_id);
}
