// SPDX-License-Identifier: Apache-2.0
//! Tests of [`StagedTable`]: each answer of the catalog to a staged create and a staged replace, with
//! what happens to the metadata file, and a writer that commits between the read and the swap.

use std::sync::Arc;

use iceberg::TableRequirement;
use iceberg::spec::TableMetadata;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;

use super::append_tests::MAX;
use super::commit::{CommitOutcome, CommitTable};
use super::metastore_commit_tests::{
    Answer, Fixture, Store, committed, failed, fixture, set_property,
};
use super::new_table::TableDefinition;
use super::new_table_tests::{Answer as Created, Creator, columns, files, location};
use super::provider_tests::{Env, env};
use super::staged_commit::{StagedBase, StagedCommit, StagedTable};

fn commit_of(env: &Env, staged: StagedTable) -> StagedCommit {
    StagedCommit::new(
        Arc::new(staged),
        env.reg.file_io(),
        env.reg.registered().unwrap(),
        MAX,
    )
}

/// The fixture's table with [`columns`] as its new definition, read now and not committed.
fn replaced(f: &Fixture) -> StagedTable {
    let store: Arc<Store> = Arc::clone(&f.store);
    let cfg = Config::new();
    let read = StagedBase::read(store, &f.c.env.reg, &cfg);
    let base = f.c.env.rt.block_on(read).unwrap();
    let at = base.location().to_owned();
    base.replace(TableDefinition::new(&at, &columns())).unwrap()
}

fn define(f: &Fixture, staged: StagedTable) -> Result<(), KrishivError> {
    let staged = Arc::new(staged);
    let config = Config::new();
    let env = &f.c.env;
    env.rt.block_on(staged.commit_definition(&env.reg, &config))
}

fn field_names(metadata: &TableMetadata) -> Vec<String> {
    let fields = metadata.current_schema().as_struct().fields();
    fields.iter().map(|f| f.name.clone()).collect()
}

fn create(env: &Env, creator: Arc<Creator>) -> CommitOutcome {
    let at = location(env);
    let staged = StagedTable::create(creator, TableDefinition::new(&at, &columns())).unwrap();
    assert_eq!(files(&at), 0, "nothing is written before the commit");
    let commit = commit_of(env, staged);
    env.rt
        .block_on(commit.commit(vec![], vec![set_property("k", "v")]))
}

#[test]
fn a_staged_create_registers_the_definition_with_the_write() {
    let env = env();
    let m = committed(create(&env, Arc::new(Creator::new(Created::Take))));
    assert_eq!(m.properties().get("k").map(String::as_str), Some("v"));
    assert_eq!(field_names(&m), ["id", "Day"]);
    assert_eq!(files(&location(&env)), 1);
}

#[test]
fn a_staged_create_the_catalog_refuses_leaves_no_file_and_an_unclear_one_does() {
    for (answer, left) in [
        (Created::Exists, 0),
        (Created::Failed, 0),
        (Created::Unknown, 1),
    ] {
        let env = env();
        let outcome = create(&env, Arc::new(Creator::new(answer)));
        let expected = match answer {
            Created::Exists => matches!(outcome, CommitOutcome::Conflict { .. }),
            Created::Failed => matches!(outcome, CommitOutcome::Failed(_)),
            _ => matches!(outcome, CommitOutcome::Unknown(_)),
        };
        assert!(expected, "{outcome:?}");
        assert_eq!(files(&location(&env)), left);
    }
}

#[test]
fn a_replace_swaps_the_definition_and_keeps_the_table() {
    let f = fixture(&[("old", "1")]);
    let (before, _) = f.current();
    define(&f, replaced(&f)).unwrap();
    let (after, at) = f.current();
    assert_eq!(f.store.swaps(), [at]);
    assert_eq!(after.uuid(), before.uuid());
    assert_eq!(field_names(&after), ["id", "Day"]);
    assert!(after.current_snapshot().is_none());
    assert_eq!(
        after.snapshots().len(),
        before.snapshots().len(),
        "the history stays readable"
    );
    assert_eq!(after.properties().get("old").map(String::as_str), Some("1"));
}

#[test]
fn a_replace_with_a_write_is_one_swap() {
    let f = fixture(&[]);
    let commit = commit_of(&f.c.env, replaced(&f));
    assert!(commit.commits_once());
    let write = commit.commit(vec![], vec![set_property("k", "v")]);
    let m = committed(f.c.env.rt.block_on(write));
    assert_eq!(field_names(&m), ["id", "Day"]);
    assert_eq!(m.properties().get("k").map(String::as_str), Some("v"));
    assert_eq!(f.store.swaps().len(), 1);
}

#[test]
fn a_commit_after_the_read_is_a_conflict_and_not_a_lost_write() {
    let f = fixture(&[]);
    let staged = replaced(&f);
    committed(f.set("other", "writer"));
    let kept = (f.current(), f.metadata_files());
    let e = define(&f, staged).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_ICEBERG_COMMIT_CONFLICT");
    assert_eq!((f.current(), f.metadata_files()), kept);
}

#[test]
fn two_replaces_of_one_version_commit_once() {
    let f = fixture(&[]);
    let (first, second) = (replaced(&f), replaced(&f));
    define(&f, first).unwrap();
    let kept = (f.current(), f.metadata_files());
    let e = define(&f, second).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_ICEBERG_COMMIT_CONFLICT");
    assert_eq!((f.current(), f.metadata_files()), kept);
}

#[test]
fn a_swap_that_failed_deletes_its_file_and_an_unclear_one_keeps_it() {
    for (answer, class, new_files) in [
        (Answer::Conflict, Some("KRISHIV_ICEBERG_COMMIT_CONFLICT"), 0),
        (Answer::Failed, None, 0),
        (
            Answer::Unknown,
            Some("KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN"),
            1,
        ),
    ] {
        let f = fixture(&[]);
        let before = (f.current(), f.metadata_files().len());
        let staged = replaced(&f);
        f.store.script(&[answer]);
        let e = define(&f, staged).unwrap_err();
        match class {
            Some(class) => assert_eq!(e.error_class().name(), class),
            None => assert!(e.to_string().contains("access denied"), "{e}"),
        }
        assert_eq!(f.store.swaps().len(), 1, "never sent again");
        assert_eq!(f.current(), before.0);
        assert_eq!(f.metadata_files().len(), before.1 + new_files);
    }
}

#[test]
fn a_requirement_the_definition_does_not_meet_writes_nothing() {
    let f = fixture(&[]);
    let before = f.metadata_files();
    let commit = commit_of(&f.c.env, replaced(&f));
    let other: TableRequirement = serde_json::from_value(serde_json::json!({
        "type": "assert-table-uuid",
        "uuid": "00000000-0000-0000-0000-000000000000",
    }))
    .unwrap();
    let e = failed(f.c.env.rt.block_on(commit.commit(vec![other], vec![])));
    assert_eq!(e.error_class().name(), "KRISHIV_ICEBERG_COMMIT_FAILED");
    assert!(f.store.swaps().is_empty());
    assert_eq!(f.metadata_files(), before);
}

#[test]
fn a_refused_location_writes_nothing() {
    let f = fixture(&[]);
    let before = f.metadata_files();
    let store: Arc<Store> = Arc::clone(&f.store);
    let cfg = Config::new();
    let read = StagedBase::read(store, &f.c.env.reg, &cfg);
    let base = f.c.env.rt.block_on(read).unwrap();
    let staged = base
        .replace(TableDefinition::new("file:///elsewhere/t", &columns()))
        .unwrap();
    *f.store.refused.lock().unwrap() = Some("elsewhere".to_owned());
    let e = define(&f, staged).unwrap_err().to_string();
    assert!(e.contains("refused"), "{e}");
    assert!(f.store.swaps().is_empty());
    assert_eq!(f.metadata_files(), before);
}
