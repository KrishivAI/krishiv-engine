// SPDX-License-Identifier: Apache-2.0
//! The cases of [`resolve`], and what each change of the roots leaves in the entry.

use super::*;
use crate::mv::store::{ENTRY_FORMAT_VERSION, MvDefinition, MvFormat, MvOwner, MvStorage};

/// A view with this state and a table in `format`.
fn view(format: MvFormat, state: &MvState) -> MvEntry {
    MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: "i".to_owned(),
        name: vec!["v".to_owned()],
        owner: MvOwner {
            name: "ann".to_owned(),
            tenant: None,
            service: false,
        },
        definition: MvDefinition {
            query: "q".to_owned(),
            current_catalog: String::new(),
            current_namespace: Vec::new(),
            primary_key: Vec::new(),
            every: None,
            incremental: "AUTO".to_owned(),
        },
        storage: MvStorage::Lake {
            format,
            location: "file:///v".to_owned(),
            table_ident: None,
        },
        table_id: Some("view".to_owned()),
        state: state.clone(),
    }
}

fn pending(query_id: &str) -> PendingRoot {
    PendingRoot {
        location: format!("file:///{query_id}"),
        query_id: query_id.to_owned(),
        def_fp: "p".to_owned(),
        deployment_version: None,
        reasons: vec!["full_requested".to_owned()],
        overwrite: false,
        source_rows: BTreeMap::new(),
        source_reads: at("t", 9),
        taken_over_at: Vec::new(),
    }
}

fn at(table_id: &str, version: u64) -> BTreeMap<String, SourceMark> {
    let table_id = table_id.to_owned();
    BTreeMap::from([("file:///s".to_owned(), SourceMark { table_id, version })])
}

/// A view at table version 5 with the state `old`, and a full refresh `new` that did not end.
fn crashed() -> MvState {
    MvState {
        table_version: Some(5),
        refreshed_def: Some("before".to_owned()),
        plan_fp: Some("before".to_owned()),
        data_time_us: Some(1),
        source_commit_time_us: Some(1),
        root: Some(RootRef {
            location: "file:///old".to_owned(),
            query_id: "old".to_owned(),
            epoch: 3,
            source_rows: BTreeMap::new(),
        }),
        pending_root: Some(pending("new")),
        ..MvState::default()
    }
}

fn finished() -> Finished {
    Finished {
        query: "q".to_owned(),
        epoch: 0,
        table_version: 6,
        source_reads: at("t", 9),
        row_sum: Some("1:1:0f".to_owned()),
    }
}

fn abandoned(state: &MvState) -> Vec<(&str, i64)> {
    let roots = state.abandoned_roots.iter();
    roots
        .map(|r| (r.query_id.as_str(), r.abandoned_us))
        .collect()
}

async fn decide(state: &MvState, commit: Option<i64>) -> Pending {
    resolve(
        &view(MvFormat::Delta, state),
        "p",
        &at("t", 9),
        async |_| Ok(commit),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_view_without_a_pending_root_and_one_of_another_plan_look_nothing_up() {
    for (state, plan, expected) in [
        (MvState::default(), "p", Pending::Nothing),
        (crashed(), "another", Pending::Abandon),
    ] {
        let sources = at("t", 9);
        let entry = view(MvFormat::Delta, &state);
        let found = resolve(&entry, plan, &sources, async |_| {
            panic!("the table was read")
        });
        assert_eq!(found.await.unwrap(), expected);
    }
}

#[tokio::test]
async fn a_commit_after_the_recorded_version_is_adopted() {
    let adopt = Pending::Adopt { table_version: 6 };
    assert_eq!(decide(&crashed(), Some(6)).await, adopt);
    assert_eq!(decide(&crashed(), Some(5)).await, Pending::TakeOver);
}

/// Snapshot ids have no order, so any other one is a later commit.
#[tokio::test]
async fn a_commit_with_a_smaller_snapshot_id_is_adopted() {
    let entry = view(MvFormat::Iceberg, &crashed());
    let sources = at("t", 9);
    for (commit, expected) in [
        (3, Pending::Adopt { table_version: 3 }),
        (5, Pending::TakeOver),
    ] {
        let found = resolve(&entry, "p", &sources, async |_| Ok(Some(commit)));
        assert_eq!(found.await.unwrap(), expected);
    }
}

#[tokio::test]
async fn a_first_refresh_is_adopted_at_any_version() {
    let state = MvState {
        table_version: None,
        ..crashed()
    };
    let adopt = Pending::Adopt { table_version: 0 };
    assert_eq!(decide(&state, Some(0)).await, adopt);
}

#[tokio::test]
async fn without_a_commit_the_root_is_taken_over() {
    assert_eq!(decide(&crashed(), None).await, Pending::TakeOver);
}

#[tokio::test]
async fn a_root_of_other_tables_is_adopted_or_given_up() {
    let mut unknown = crashed();
    unknown.pending_root.as_mut().unwrap().source_reads.clear();
    let cases = [
        (crashed(), at("t", 10), Pending::TakeOver),
        // Whether the source still has version 9 is asked of the source itself.
        (crashed(), at("t", 8), Pending::TakeOver),
        (crashed(), at("again", 9), Pending::Abandon),
        (crashed(), BTreeMap::new(), Pending::Abandon),
        (unknown, at("t", 9), Pending::Abandon),
    ];
    for (state, now, expected) in cases {
        let found = resolve(&view(MvFormat::Delta, &state), "p", &now, async |_| {
            Ok(None)
        })
        .await
        .unwrap();
        assert_eq!(found, expected, "{now:?}");
        let found = resolve(&view(MvFormat::Delta, &state), "p", &now, async |_| {
            Ok(Some(6))
        })
        .await
        .unwrap();
        assert_eq!(found, Pending::Adopt { table_version: 6 }, "{now:?}");
    }
}

#[tokio::test]
async fn a_failed_lookup_decides_nothing() {
    let (state, sources) = (crashed(), at("t", 9));
    let entry = view(MvFormat::Delta, &state);
    let found = resolve(&entry, "p", &sources, async |_| {
        Err(internal("unreachable"))
    });
    assert!(found.await.is_err());
}

#[test]
fn abandoning_keeps_the_saved_state_and_remembers_the_query() {
    let mut state = crashed();
    state.abandon_pending(7);
    assert_eq!(state.pending_root, None);
    assert_eq!(state.root, crashed().root);
    assert_eq!(state.refreshed_def.as_deref(), Some("before"));
    assert_eq!(abandoned(&state), [("new", 7)]);
    state.abandon_pending(8);
    assert_eq!(abandoned(&state), [("new", 7)]);
}

#[test]
fn a_new_full_refresh_replaces_the_pending_root_only() {
    let mut state = crashed();
    state.begin_pending(pending("newer"), 7);
    assert_eq!(state.pending_root, Some(pending("newer")));
    assert_eq!(state.root, crashed().root);
    assert_eq!(abandoned(&state), [("new", 7)]);
}

#[test]
fn finishing_makes_the_pending_root_the_saved_state() {
    let mut state = crashed();
    assert_eq!(state.finish_pending(finished(), 7).unwrap(), pending("new"));
    let root = state.root.as_ref().unwrap();
    assert_eq!((root.query_id.as_str(), root.epoch), ("new", 0));
    assert_eq!(root.location, "file:///new");
    assert_eq!(state.pending_root, None);
    assert_eq!(state.plan_fp.as_deref(), Some("p"));
    assert_eq!(state.refreshed_def.as_deref(), Some("q"));
    assert_eq!(state.table_version, Some(6));
    assert_eq!(state.source_versions["file:///s"], "t@9");
    assert_eq!(state.source_reads, finished().source_reads);
    assert_eq!(state.row_sum, finished().row_sum);
    assert_eq!(state.data_time_us, Some(1));
    assert_eq!(abandoned(&state), [("old", 7)]);

    let before = state.clone();
    assert!(state.finish_pending(finished(), 8).is_err());
    assert_eq!(state, before);
}

#[test]
fn an_adopted_root_leaves_the_data_time_unknown() {
    let mut adopted = crashed();
    adopted.adopt_pending(finished(), 7).unwrap();
    let mut expected = crashed();
    expected.finish_pending(finished(), 7).unwrap();
    expected.data_time_us = None;
    expected.source_commit_time_us = None;
    assert_eq!(adopted, expected);
}

#[test]
fn an_abandoned_root_is_forgotten_after_the_tables_retention() {
    let mut state = crashed();
    state.abandon_pending(0);
    state.forget_old_roots(REMEMBER_US);
    assert_eq!(abandoned(&state), [("new", 0)]);
    state.forget_old_roots(REMEMBER_US + 1);
    assert!(state.abandoned_roots.is_empty());
}

#[test]
fn every_take_over_notes_the_versions_it_reads_once() {
    let mut state = MvState::default();
    state.take_over_pending(at("t", 9));
    assert_eq!(state, MvState::default());
    state.pending_root = Some(pending("q"));
    for version in [9, 12, 12, 15] {
        state.take_over_pending(at("t", version));
    }
    let pending = state.pending_root.unwrap();
    assert_eq!(pending.source_reads, at("t", 9));
    let later: Vec<u64> = pending.taken_over_at.iter().map(|m| m.version).collect();
    assert_eq!(later, [12, 15]);
}

/// The root was built from other tables under the same names; one recorded without them is of this plan.
#[tokio::test]
async fn a_root_of_names_that_changed_tables_is_given_up() {
    for (began, expected) in [
        ("p/1", Pending::TakeOver),
        ("p/2", Pending::Abandon),
        ("p", Pending::TakeOver),
    ] {
        let mut state = crashed();
        state.pending_root.as_mut().unwrap().def_fp = began.to_owned();
        let entry = view(MvFormat::Delta, &state);
        let sources = at("t", 9);
        let found = resolve(&entry, "p/1", &sources, async |_| Ok(None));
        assert_eq!(found.await.unwrap(), expected, "{began}");
    }
}
