// SPDX-License-Identifier: Apache-2.0
//! Tests of the cleanup rules.

use super::*;
use crate::iceberg_v0::dynamic::defer;
use crate::iceberg_v0::dynamic::intent::{Floor, Landed, floor_path};

const PREFIX: &str = "s3://b/t/data/krishiv-stream/s1/";

fn folder(uuid: &str) -> Folder {
    Folder {
        uuid: uuid.into(),
        prefix: PREFIX.into(),
        namespace: vec!["ns".into()],
        table: uuid.into(),
    }
}

fn id(group: u64, generation: u64, n: u64) -> IntentId {
    IntentId {
        group,
        generation,
        n,
    }
}

fn intents(records: &[(IntentId, &[&str])]) -> BTreeMap<IntentId, Vec<TableIntent>> {
    let table = |uuid: &&str| TableIntent {
        uuid: (*uuid).into(),
        branch: "main".into(),
        base: None,
        landed_through: Landed::None,
        first: 1,
    };
    records
        .iter()
        .map(|(id, uuids)| (*id, uuids.iter().map(table).collect()))
        .collect()
}

fn uuids(of: &[&str]) -> HashSet<String> {
    of.iter().map(|uuid| (*uuid).to_owned()).collect()
}

#[test]
fn a_touched_record_has_a_stable_format_and_reads_back() {
    let record = Touched {
        folders: vec![folder("a")],
    };
    let bytes = defer::serialize(&record).unwrap();
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap(),
        concat!(
            r#"{"version":1,"folders":[{"uuid":"a","#,
            r#""prefix":"s3://b/t/data/krishiv-stream/s1/","namespace":["ns"],"table":"a"}]}"#
        )
    );
    assert_eq!(defer::parse::<Touched>(&bytes).unwrap(), record);
}

#[test]
fn touched_paths_read_back() {
    let id = TouchedId {
        generation: 3,
        task: 12,
        attempt: 0,
        n: 7,
    };
    assert_eq!(id.to_string(), "g3/12-0-7");
    assert_eq!(TouchedId::parse("g3/12-0-7"), Some(id));
    for path in ["g3", "g3/12-0", "g03/12-0-7", "g3/12-0-7.tmp", "3/12-0-7"] {
        assert_eq!(TouchedId::parse(path), None, "{path}");
    }
}

#[test]
fn a_touched_record_stays_until_all_its_folders_are_clean() {
    let record = Touched {
        folders: vec![folder("a"), folder("b")],
    };
    let mut cleaned = BTreeSet::from([folder("a")]);
    assert!(!record.is_done(&cleaned));
    // The same table at another place is another folder.
    cleaned.insert(Folder {
        prefix: "s3://b/moved/".into(),
        ..folder("b")
    });
    assert!(!record.is_done(&cleaned));
    cleaned.insert(folder("b"));
    assert!(record.is_done(&cleaned));
}

#[test]
fn only_unnamed_files_of_older_generations_above_the_commit_are_orphans() {
    let (a, b) = ("0a".repeat(16), "0b".repeat(16));
    let path = |below: &str| format!("{PREFIX}{}", below.replace('A', &a).replace('B', &b));
    let orphan = path("g1-A/e6/0-0.parquet");
    let named = path("g1-A/e6/1-0.parquet");
    // A copy of the checkpoint root counted the same generation.
    let foreign = path("g1-B/e6/0-0.parquet");
    let foreign_named = path("g1-B/e6/1-0.parquet");
    let listed = [
        orphan.clone(),
        named.clone(),
        foreign.clone(),
        foreign_named.clone(),
        path("g1-A/e5/0-0.parquet"),
        path("g2-A/e6/0-0.parquet"),
        path("g3-A/e6/0-0.parquet"),
        path("g1-B/e5/0-0.parquet"),
        path("g2-B/e6/0-0.parquet"),
        // Not the sink's own names.
        path("g1-A/e6"),
        path("g1-A/e6/"),
        path("g01-A/e6/x"),
        path("g1-A/e+6/x"),
        path("g1-A0/e6/x"),
        path("g1-/e6/x"),
        path("g1-x/A/e6/x"),
        path("g1/e6/x"),
        path("e6/x"),
        format!("s3://b/t/data/krishiv-stream/s10/g1-{a}/e6/x"),
        "s3://b/t/data/part-0.parquet".into(),
    ];
    let listed = || listed.iter().map(String::as_str);
    let bounds = Bounds {
        generation: 2,
        committed_through: Some(5),
        floor: None,
    };
    let keep = HashSet::from([named, foreign_named]);
    let writers = BTreeSet::from([WriterId([0x0a; 16])]);
    let found = orphans(bounds, PREFIX, listed(), &keep, &writers);
    assert_eq!(found.own, [orphan.as_str()]);
    assert_eq!(found.foreign, [foreign.as_str()]);
    // Without its `/` a prefix matches too much.
    for prefix in ["", "/", PREFIX.trim_end_matches('/')] {
        let found = orphans(bounds, prefix, listed(), &keep, &writers);
        assert_eq!(found, Orphans::default());
    }
}

#[test]
fn nothing_committed_means_that_epoch_zero_can_go() {
    let bounds = Bounds {
        generation: 2,
        committed_through: None,
        floor: None,
    };
    assert!(bounds.cover(1, 0));
    assert!(
        !Bounds {
            committed_through: Some(0),
            ..bounds
        }
        .cover(1, 0)
    );
}

#[test]
fn a_fall_back_protects_what_the_older_generations_may_have_committed() {
    let bounds = Bounds {
        generation: 4,
        committed_through: Some(5),
        floor: Some((2, 9)),
    };
    assert!(!bounds.cover(1, 6));
    assert!(!bounds.cover(2, 9));
    assert!(bounds.cover(2, 10));
    assert!(bounds.cover(3, 9));
    assert!(!bounds.cover(4, 10));
}

#[test]
fn an_intent_goes_when_each_of_its_tables_has_a_newer_one() {
    let all = intents(&[
        (id(7, 1, 0), &["a", "b"]),
        (id(8, 1, 0), &["a"]),
        (id(8, 2, 0), &["a"]),
    ]);
    // Group 7 is still needed for `b`; both of group 8 are newer than it for `a`.
    let plan = plan_intents(&all, 7, &uuids(&[]), Some(Floor::Group(0)), 8);
    assert_eq!(plan.superseded, [id(8, 1, 0)]);
    assert_eq!((plan.floor, plan.expired), (None, vec![]));
}

#[test]
fn an_intent_of_another_branch_is_not_a_newer_one() {
    let mut all = intents(&[(id(7, 1, 0), &["a"]), (id(8, 1, 0), &["a"])]);
    all.get_mut(&id(8, 1, 0)).unwrap()[0].branch = "audit".into();
    assert_eq!(
        plan_intents(&all, 7, &uuids(&[]), Some(Floor::Group(0)), 8),
        IntentPlan::default()
    );
}

#[test]
fn an_intent_behind_the_oldest_manifest_goes_after_the_floor_was_raised() {
    let all = intents(&[
        (id(3, 1, 0), &["a"]),
        (id(4, 1, 0), &["b", "c"]),
        (id(5, 1, 0), &["d"]),
        (id(6, 1, 0), &["e"]),
    ]);
    // `c` has deferred files, and a fall-back can still go to manifest 6.
    let plan = plan_intents(&all, 6, &uuids(&["c"]), Some(Floor::Group(1)), 9);
    assert_eq!(plan.superseded, []);
    assert_eq!(plan.floor, Some(Floor::Group(5)));
    assert_eq!(plan.expired, [id(3, 1, 0), id(5, 1, 0)]);
    // A floor that is high enough is not written again.
    let plan = plan_intents(&all, 6, &uuids(&["c"]), Some(Floor::Group(5)), 9);
    assert_eq!(plan.floor, None);
    assert_eq!(plan.expired.len(), 2);
}

#[test]
fn the_floor_goes_from_the_start_to_group_zero() {
    let all = intents(&[(id(0, 1, 0), &["a"])]);
    let plan = plan_intents(&all, 1, &uuids(&[]), Some(Floor::Start), 0);
    assert_eq!(plan.floor, Some(Floor::Group(0)));
    assert_eq!(plan.expired, [id(0, 1, 0)]);
    let plan = plan_intents(&all, 0, &uuids(&[]), Some(Floor::Start), 0);
    assert_eq!(plan, IntentPlan::default());
}

#[test]
fn a_missing_floor_comes_back_at_the_last_group_tried() {
    let all = intents(&[(id(3, 1, 0), &["a"])]);
    for oldest_manifest in [2, 6] {
        let plan = plan_intents(&all, oldest_manifest, &uuids(&[]), None, 9);
        assert_eq!(plan.floor, Some(Floor::Group(9)));
    }
}

#[test]
fn only_floors_below_the_highest_go() {
    let paths = [
        floor_path(Floor::Group(0), 1),
        floor_path(Floor::Group(7), 1),
        floor_path(Floor::Group(7), 2),
        "e1/g1-0".into(),
        "floor/x".into(),
    ];
    let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
    assert_eq!(old_floors(&paths), ["floor/0-g1"]);
    assert!(old_floors(&["e1/g1-0"]).is_empty());
}
