// SPDX-License-Identifier: Apache-2.0
//! The rules of design D9, without a store.

use super::*;

fn named(list: &[(u32, &str)]) -> Vec<SourceEntry> {
    list.iter()
        .map(|&(id, name)| SourceEntry {
            id: SourceId(id),
            name: Some(name.to_owned()),
        })
        .collect()
}

fn unnamed(ids: &[u32]) -> Vec<SourceEntry> {
    ids.iter()
        .map(|&id| SourceEntry {
            id: SourceId(id),
            name: None,
        })
        .collect()
}

fn plan(names: &[&str]) -> PlanSources {
    PlanSources::Named(names.iter().map(|&n| n.to_owned()).collect())
}

#[test]
fn a_new_query_numbers_its_sources_in_plan_order() {
    let m = match_sources(&PlanSources::Unnamed(3), None, None).unwrap();
    assert_eq!(m.sources, unnamed(&[0, 1, 2]));
    assert_eq!((m.next_source_id, m.allocated), (3, true));
    let m = match_sources(&plan(&["a", "b"]), None, None).unwrap();
    assert_eq!(m.sources, named(&[(0, "a"), (1, "b")]));
    assert!(m.removed.is_empty());
}

#[test]
fn swapped_names_keep_their_ids() {
    let old = named(&[(0, "a"), (1, "b")]);
    let m = match_sources(&plan(&["b", "a"]), Some(&old), Some((&old, 2))).unwrap();
    assert_eq!(m.sources, named(&[(1, "b"), (0, "a")]));
    assert_eq!((m.next_source_id, m.allocated), (2, false));
    assert!(m.removed.is_empty());
}

#[test]
fn one_source_removed_and_one_added() {
    let old = named(&[(0, "a"), (1, "b")]);
    let m = match_sources(&plan(&["c", "b"]), Some(&old), Some((&old, 2))).unwrap();
    assert_eq!(m.sources, named(&[(2, "c"), (1, "b")]));
    assert_eq!(m.removed, named(&[(0, "a")]));
    assert_eq!((m.next_source_id, m.allocated), (3, true));
}

#[test]
fn a_returning_name_resumes_only_while_the_newest_record_lists_it() {
    let both = named(&[(0, "a"), (1, "b")]);
    let without = named(&[(1, "b")]);
    // The run without `a` wrote its `.restore` but no record: `a` resumes.
    let m = match_sources(&plan(&["a", "b"]), Some(&both), Some((&without, 2))).unwrap();
    assert_eq!(m.sources, both);
    // It wrote a record: `a` is a new source, with an id nothing had.
    let m = match_sources(&plan(&["a", "b"]), Some(&without), Some((&without, 2))).unwrap();
    assert_eq!(m.sources, named(&[(2, "a"), (1, "b")]));
}

#[test]
fn an_id_given_by_a_start_without_a_record_is_not_given_again() {
    // Generation 1 added `c` (id 1), wrote its log and died; `d` must not get that log.
    let record = named(&[(0, "a")]);
    let restore = named(&[(0, "a"), (1, "c")]);
    let m = match_sources(&plan(&["a", "d"]), Some(&record), Some((&restore, 2))).unwrap();
    assert_eq!(m.sources, named(&[(0, "a"), (2, "d")]));
}

#[test]
fn without_a_record_the_restore_file_gives_the_same_ids() {
    let old = named(&[(0, "a"), (1, "b")]);
    let m = match_sources(&plan(&["b", "a"]), None, Some((&old, 2))).unwrap();
    assert_eq!(m.sources, named(&[(1, "b"), (0, "a")]));
    assert!(!m.allocated);
    let old = unnamed(&[0, 1]);
    let m = match_sources(&PlanSources::Unnamed(2), None, Some((&old, 2))).unwrap();
    assert_eq!((m.sources, m.next_source_id), (old, 2));
}

#[test]
fn unnamed_sources_need_the_records_count() {
    let old = unnamed(&[0, 1]);
    for n in [1, 3] {
        assert_eq!(
            match_sources(&PlanSources::Unnamed(n), Some(&old), Some((&old, 2))),
            Err(SourceMatchError::Count { stored: 2, plan: n })
        );
        let m = match_sources(&PlanSources::Unnamed(n), None, Some((&old, 2))).unwrap();
        assert_eq!(m.sources.len(), n);
    }
    let m = match_sources(&PlanSources::Unnamed(1), None, Some((&old, 2))).unwrap();
    assert_eq!(m.removed, unnamed(&[1]));
    // The dropped id 1 stays used.
    let left = m.sources;
    let m = match_sources(&PlanSources::Unnamed(2), None, Some((&left, 2))).unwrap();
    assert_eq!(m.sources, unnamed(&[0, 2]));
}

#[test]
fn a_changed_naming_is_refused_with_a_record_and_numbers_anew_without() {
    let old = unnamed(&[0, 1]);
    let p = plan(&["a", "b"]);
    assert_eq!(
        match_sources(&p, Some(&old), Some((&old, 2))),
        Err(SourceMatchError::Naming)
    );
    let m = match_sources(&p, None, Some((&old, 2))).unwrap();
    assert_eq!(m.sources, named(&[(2, "a"), (3, "b")]));
    assert_eq!(m.removed, old);
}

#[test]
fn contradicting_files_and_plans_are_refused() {
    let old = unnamed(&[0, 5]);
    let two = PlanSources::Unnamed(2);
    assert!(matches!(
        match_sources(&two, Some(&old), None),
        Err(SourceMatchError::Inconsistent(_))
    ));
    assert!(matches!(
        match_sources(&two, Some(&old), Some((&[], 5))),
        Err(SourceMatchError::Inconsistent(_))
    ));
    assert_eq!(
        match_sources(&plan(&["a", "a"]), None, None),
        Err(SourceMatchError::DuplicateName("a".to_owned()))
    );
    assert_eq!(
        match_sources(&PlanSources::Unnamed(1), None, Some((&[], u32::MAX))),
        Err(SourceMatchError::Exhausted)
    );
}

#[test]
fn a_list_is_checked() {
    assert_eq!(
        check_sources(&named(&[(4, "a"), (0, "b")]), Some(5)),
        Ok(())
    );
    assert_eq!(check_sources(&unnamed(&[1, 0]), None), Ok(()));
    let mut mixed = named(&[(0, "a")]);
    mixed.extend(unnamed(&[1]));
    for (list, next) in [
        (named(&[(0, "a"), (0, "b")]), None),
        (named(&[(0, "a"), (1, "a")]), None),
        (mixed, None),
        (unnamed(&[0, 2]), Some(2)),
    ] {
        assert!(check_sources(&list, next).is_err(), "{list:?} {next:?}");
    }
}
