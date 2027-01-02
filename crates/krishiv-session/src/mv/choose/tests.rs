// SPDX-License-Identifier: Apache-2.0
//! The decision table of [`choose`].

use krishiv_common::PrincipalKind;

use super::*;
use crate::mv::store::{ENTRY_FORMAT_VERSION, MvFormat, MvOwner, MvState, MvStorage, RootRef};

/// A view that was refreshed with the plan `p` and has saved state.
fn refreshed(incremental: &str) -> MvEntry {
    MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: "mv".to_owned(),
        name: vec!["v".to_owned()],
        owner: MvOwner::new("ann", None, PrincipalKind::User),
        definition: MvDefinition {
            query: "q".to_owned(),
            current_catalog: "c".to_owned(),
            current_namespace: Vec::new(),
            primary_key: Vec::new(),
            every: None,
            incremental: incremental.to_owned(),
        },
        storage: MvStorage::Lake {
            format: MvFormat::Delta,
            location: "file:///v".to_owned(),
            table_ident: None,
        },
        table_id: None,
        state: MvState {
            refreshed_def: Some("q".to_owned()),
            plan_fp: Some("p".to_owned()),
            root: Some(RootRef {
                location: "file:///state".to_owned(),
                query_id: "q".to_owned(),
                epoch: 1,
                source_rows: std::collections::BTreeMap::new(),
            }),
            ..MvState::default()
        },
    }
}

fn found(entry: &MvEntry) -> Found<'_> {
    Found {
        entry,
        mode: RefreshMode::Auto,
        plan_fp: "p",
        sources_unchanged: false,
        sink: SinkState::AsRecorded,
    }
}

/// The names of the reasons of the full refresh that `found` gives with `plan`.
fn full(found: &Found<'_>, plan: &[RefreshReason]) -> Vec<String> {
    match choose(found, || Ok(plan.to_vec())).unwrap() {
        Choice::Full(reasons) => reasons.as_slice().iter().map(ToString::to_string).collect(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn changed_sources_and_saved_state_run_incrementally() {
    for mode in ["AUTO", "always"] {
        let entry = refreshed(mode);
        let choice = choose(&found(&entry), || Ok(Vec::new())).unwrap();
        assert_eq!(choice, Choice::Incremental);
    }
}

#[test]
fn only_a_plain_refresh_of_an_untouched_view_is_skipped() {
    for mode in ["AUTO", "ALWAYS", "NEVER"] {
        let entry = refreshed(mode);
        let idle = || Found {
            sources_unchanged: true,
            ..found(&entry)
        };
        let choice = choose(&idle(), || panic!("a skipped refresh plans nothing")).unwrap();
        assert_eq!(choice, Choice::Skip);
        let asked = Found {
            mode: RefreshMode::Full,
            ..idle()
        };
        assert_eq!(full(&asked, &[])[0], "full_requested");
        let written = Found {
            sink: SinkState::CommitNotRecorded,
            ..idle()
        };
        let choice = choose(&written, || Ok(Vec::new())).unwrap();
        assert_ne!(choice, Choice::Skip);
    }
}

#[test]
fn missing_state_is_a_reason_only_when_the_refresh_could_use_it() {
    let mut entry = refreshed("AUTO");
    entry.state.root = None;
    let limit = RefreshReason::TimeDependentProjection;
    assert_eq!(full(&found(&entry), &[]), ["missing_operator_state"]);
    assert_eq!(
        full(&found(&entry), &[limit]),
        ["time_dependent_projection"]
    );
    let written = Found {
        sink: SinkState::ModifiedExternally,
        ..found(&entry)
    };
    assert_eq!(
        full(&written, &[]),
        ["missing_operator_state", "mv_table_modified_externally"]
    );
    entry.state = MvState::default();
    assert_eq!(full(&found(&entry), &[]), ["initial_refresh"]);
}

#[test]
fn another_query_or_plan_is_a_changed_definition() {
    let mut entry = refreshed("AUTO");
    let planned = Found {
        plan_fp: "p2",
        ..found(&entry)
    };
    assert_eq!(full(&planned, &[]), ["definition_changed"]);
    entry.definition.query = "q2".to_owned();
    assert_eq!(full(&found(&entry), &[]), ["definition_changed"]);
}

/// The guide's table: these do not arise in a view that keeps no state.
#[test]
fn a_never_view_has_only_the_reasons_of_its_mode() {
    let mut entry = refreshed("never");
    entry.state.root = None;
    entry.definition.query = "q2".to_owned();
    let written = Found {
        sink: SinkState::HistoryExpired,
        ..found(&entry)
    };
    assert_eq!(full(&written, &[]), ["incremental_never"]);
}

#[test]
fn a_plan_that_cannot_be_built_is_a_recompute_only_where_the_mode_allows_it() {
    let broken = || -> KrishivError {
        krishiv_common::error::InternalError {
            message: "no delta rule".to_owned(),
        }
        .into()
    };
    let reasons = |mode: &str, error: KrishivError| {
        let entry = refreshed(mode);
        choose(&found(&entry), || Err(error)).map(|choice| match choice {
            Choice::Full(r) => r.as_slice().iter().map(ToString::to_string).collect(),
            other => vec![format!("{other:?}")],
        })
    };
    assert_eq!(
        reasons("AUTO", broken()).unwrap(),
        ["incremental_plan_failed"]
    );
    assert_eq!(reasons("NEVER", broken()).unwrap(), ["incremental_never"]);
    let failed = reasons("ALWAYS", broken()).unwrap_err();
    assert_eq!(failed.to_string(), broken().to_string());
    // Cancelling the planning cancels the refresh.
    let cancelled = || krishiv_common::error::OperationCanceled {}.into();
    for mode in ["AUTO", "ALWAYS", "NEVER"] {
        let e = reasons(mode, cancelled()).unwrap_err();
        assert_eq!(e.error_class().name(), "OPERATION_CANCELED");
    }
}

/// Plan `p` with the tables that `places` stands for.
fn of(places: u128) -> String {
    with_places("p".to_owned(), Some(places))
}

#[test]
fn a_name_that_is_another_table_now_recomputes_the_view() {
    let (one, other) = (of(1), of(2));
    let mut entry = refreshed("AUTO");
    entry.state.plan_fp = Some(one.clone());
    let with = |plan_fp| Found {
        plan_fp,
        ..found(&entry)
    };
    assert_eq!(full(&with(&other), &[]), ["expired_source_snapshot"]);
    for same in [&*one, "p"] {
        let choice = choose(&with(same), || Ok(Vec::new())).unwrap();
        assert_eq!(choice, Choice::Incremental, "{same}");
    }
    let another_plan = with_places("q".to_owned(), Some(1));
    assert_eq!(full(&with(&another_plan), &[]), ["definition_changed"]);
}

#[test]
fn the_tables_are_added_to_an_entry_of_the_same_plan_without_them() {
    for (recorded, expected) in [
        (Some("p"), Some(of(2))),
        (Some("q"), Some("q".to_owned())),
        (Some(&*of(1)), Some(of(1))),
        (None, None),
    ] {
        let mut state = MvState {
            plan_fp: recorded.map(str::to_owned),
            ..MvState::default()
        };
        record_places(&mut state, &of(2));
        assert_eq!(state.plan_fp, expected);
    }
}
