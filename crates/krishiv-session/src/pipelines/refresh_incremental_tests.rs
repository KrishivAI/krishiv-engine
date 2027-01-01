// SPDX-License-Identifier: Apache-2.0
//! Tests of the entry and the state folder of a pipeline's materialized view.

use std::sync::Arc;

use super::*;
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
