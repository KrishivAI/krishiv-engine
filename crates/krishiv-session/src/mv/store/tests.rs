// SPDX-License-Identifier: Apache-2.0
//! The entry's stored form and the store's compare-and-set.

use std::collections::BTreeMap;

use super::*;

/// Bytes a build that wrote format 1 committed.
const GOLDEN_1: &str = concat!(
    r#"{"entry_format_version":1,"id":"mv-1","name":["spark_catalog","default","v"],"#,
    r#""owner":{"name":"ann","tenant":null,"service":false},"#,
    r#""definition":{"query":"SELECT 1","current_catalog":"spark_catalog","#,
    r#""current_namespace":["default"],"primary_key":[],"every":null,"incremental":"AUTO"},"#,
    r#""storage":{"kind":"lake","format":"delta","location":"file:///lake/v","table_ident":null},"#,
    r#""table_id":null,"#,
    r#""state":{"source_versions":{"t":"7"},"table_version":3,"refreshed_def":null,"epoch":2,"#,
    r#""plan_fp":"0f"}}"#,
);

/// The committed bytes of format 2. A change here needs a new format version.
const GOLDEN: &str = concat!(
    r#"{"entry_format_version":2,"id":"mv-1","name":["spark_catalog","default","v"],"#,
    r#""owner":{"name":"ann","tenant":null,"service":false},"#,
    r#""definition":{"query":"SELECT 1","current_catalog":"spark_catalog","#,
    r#""current_namespace":["default"],"primary_key":[],"every":null,"incremental":"AUTO"},"#,
    r#""storage":{"kind":"lake","format":"delta","location":"file:///lake/v","table_ident":null},"#,
    r#""table_id":null,"#,
    r#""state":{"source_versions":{"t":"7"},"table_version":3,"refreshed_def":null,"epoch":2,"#,
    r#""plan_fp":"0f","#,
    r#""root":{"location":"file:///state/a","query_id":"q-a","epoch":4},"#,
    r#""pending_root":{"location":"file:///state/b","query_id":"q-b","def_fp":"1:0f","#,
    r#""deployment_version":6,"reasons":["definition_changed"],"overwrite":true},"#,
    r#""abandoned_roots":[{"query_id":"q-0","abandoned_us":5}],"#,
    r#""source_reads":{"file:///t":{"table_id":"t-1","version":7}},"#,
    r#""row_sum":"1:2:0000000000000000000000000000002a"}}"#,
);

/// [`entry`] with every field format 2 added.
fn entry_with_roots() -> MvEntry {
    let mut e = entry();
    e.state.root = Some(RootRef {
        location: "file:///state/a".to_owned(),
        query_id: "q-a".to_owned(),
        epoch: 4,
        source_rows: BTreeMap::new(),
    });
    e.state.pending_root = Some(PendingRoot {
        location: "file:///state/b".to_owned(),
        query_id: "q-b".to_owned(),
        def_fp: "1:0f".to_owned(),
        deployment_version: Some(6),
        reasons: vec!["definition_changed".to_owned()],
        overwrite: true,
        source_rows: BTreeMap::new(),
        source_reads: BTreeMap::new(),
        taken_over_at: Vec::new(),
    });
    e.state.abandoned_roots = vec![AbandonedRoot {
        query_id: "q-0".to_owned(),
        abandoned_us: 5,
    }];
    let mark = SourceMark {
        table_id: "t-1".to_owned(),
        version: 7,
    };
    e.state.source_reads = BTreeMap::from([("file:///t".to_owned(), mark)]);
    e.state.row_sum = Some(format!("1:2:{:032x}", 42));
    e
}

fn entry() -> MvEntry {
    MvEntry {
        entry_format_version: ENTRY_FORMAT_VERSION,
        id: "mv-1".to_owned(),
        name: ["spark_catalog", "default", "v"]
            .map(str::to_owned)
            .to_vec(),
        owner: MvOwner::new("ann", None, PrincipalKind::User),
        definition: MvDefinition {
            query: "SELECT 1".to_owned(),
            current_catalog: "spark_catalog".to_owned(),
            current_namespace: vec!["default".to_owned()],
            primary_key: Vec::new(),
            every: None,
            incremental: "AUTO".to_owned(),
            settings: std::collections::BTreeMap::default(),
        },
        storage: MvStorage::Lake {
            format: MvFormat::Delta,
            location: "file:///lake/v".to_owned(),
            table_ident: None,
        },
        table_id: None,
        state: MvState {
            source_versions: BTreeMap::from([("t".to_owned(), "7".to_owned())]),
            source_tables: BTreeMap::new(),
            table_version: Some(3),
            refreshed_def: None,
            epoch: 2,
            plan_fp: Some("0f".to_owned()),
            ..MvState::default()
        },
    }
}

fn record(started_us: i64) -> RefreshRecord {
    RefreshRecord {
        started_us,
        duration_us: 5,
        trigger: RefreshTrigger::Manual,
        reasons: vec!["full_requested".to_owned()],
        source_versions: BTreeMap::new(),
        outcome: RefreshOutcome::Skipped,
        data_time_before_us: None,
        data_time_after_us: None,
        plan_error: None,
        cost: None,
        rows_are_a_sum: false,
    }
}

/// The refusal of `bytes`, after checking its error class and SQLSTATE.
fn refused(bytes: &str) -> String {
    let e = MvEntry::decode(bytes.as_bytes()).expect_err("refused");
    assert_eq!(e.error_class().name(), "KRISHIV_MV_CATALOG_UNREADABLE");
    assert_eq!(e.sql_state(), Some("XX000"));
    e.to_string()
}

#[test]
fn an_entry_is_stored_as_the_golden_bytes() {
    let bytes = entry_with_roots().encode().expect("encode");
    assert_eq!(String::from_utf8_lossy(&bytes), GOLDEN);
    assert_eq!(
        MvEntry::decode(GOLDEN.as_bytes()).expect("decode"),
        entry_with_roots()
    );
}

#[test]
fn a_format_1_entry_reads_as_one_without_state_and_is_written_as_format_2() {
    let read = MvEntry::decode(GOLDEN_1.as_bytes()).expect("decode");
    assert_eq!(read, entry());
    assert_eq!(read.state.root, None);
    let bytes = read.encode().expect("encode");
    let written = GOLDEN_1.replace(r#""entry_format_version":1"#, r#""entry_format_version":2"#);
    assert_eq!(String::from_utf8_lossy(&bytes), written);
}

#[cfg(feature = "delta")]
#[test]
fn abandoned_roots_keep_their_query_ids() {
    let mut state = entry_with_roots().state;
    state.abandon_roots(9);
    assert_eq!((&state.root, &state.pending_root), (&None, &None));
    let ids: Vec<_> = state
        .abandoned_roots
        .iter()
        .map(|r| (r.query_id.as_str(), r.abandoned_us))
        .collect();
    assert_eq!(ids, [("q-0", 5), ("q-a", 9), ("q-b", 9)]);
}

/// The golden entry above has a pending root without them, as builds before the field wrote it.
#[test]
fn the_sources_of_a_pending_root_are_kept() {
    let mut e = entry_with_roots();
    let sources = e.state.source_reads.clone();
    let pending = e.state.pending_root.as_mut().unwrap();
    pending.taken_over_at = sources.values().cloned().collect();
    pending.source_reads = sources;
    assert_eq!(MvEntry::decode(&e.encode().unwrap()).unwrap(), e);
}

#[test]
fn a_newer_format_and_an_unknown_kind_are_refused_by_name() {
    let newer = GOLDEN.replace(r#""entry_format_version":2"#, r#""entry_format_version":9"#);
    let e = refused(&newer);
    assert!(e.contains("entry format 9"), "{e}");
    let kind = GOLDEN.replace(r#""kind":"lake""#, r#""kind":"from_the_future""#);
    let e = refused(&kind);
    assert!(e.contains("from_the_future"), "{e}");
    let e = refused("{");
    assert!(e.contains("EOF"), "{e}");
}

#[test]
fn a_history_record_round_trips() {
    let r = record(1);
    let bytes = r.encode().expect("encode");
    assert_eq!(RefreshRecord::decode(&bytes).expect("decode"), r);
}

#[test]
fn data_times_round_trip_and_are_absent_in_older_bytes() {
    let mut e = entry();
    let old = e.encode().expect("encode");
    assert!(!String::from_utf8_lossy(&old).contains("time_us"));
    assert_eq!(MvEntry::decode(&old).expect("decode"), e);
    e.state.data_time_us = Some(8);
    e.state.source_commit_time_us = Some(6);
    let bytes = e.encode().expect("encode");
    assert_eq!(MvEntry::decode(&bytes).expect("decode"), e);

    let mut r = record(1);
    let old = r.encode().expect("encode");
    assert!(!String::from_utf8_lossy(&old).contains("data_time"));
    assert!(!String::from_utf8_lossy(&old).contains("plan_error"));
    assert_eq!(RefreshRecord::decode(&old).expect("decode"), r);
    r.data_time_before_us = Some(8);
    r.data_time_after_us = Some(9);
    r.plan_error = Some(PlanError {
        class: "INTERNAL_ERROR".to_owned(),
        message: "no plan".to_owned(),
    });
    let bytes = r.encode().expect("encode");
    assert_eq!(RefreshRecord::decode(&bytes).expect("decode"), r);
}

#[test]
fn replace_needs_the_revision_it_read() {
    let store = MemoryMvStore::new();
    let name = entry().name;
    let first = store.create(entry()).expect("create").expect("free");
    assert_eq!(store.create(entry()).expect("create"), None);
    let second = store
        .replace(entry(), first)
        .expect("replace")
        .expect("same");
    assert_eq!(store.replace(entry(), first).expect("replace"), None);
    assert!(store.remove(&name).expect("remove"));
    assert_eq!(store.replace(entry(), second).expect("replace"), None);
    let again = store.create(entry()).expect("create").expect("free");
    assert!(again > second, "a revision is never given out twice");
}

#[test]
fn an_entry_replaced_under_another_id_starts_without_a_history() {
    let store = MemoryMvStore::new();
    let mut e = entry();
    let first = store.create(e.clone()).expect("create").expect("free");
    store.record(&e.name, &e.id, record(1), 2).expect("record");
    let next = store.replace(e.clone(), first).expect("replace");
    assert_eq!(store.history(&e.name).expect("history").len(), 1);
    e.id = "another".to_owned();
    assert!(
        store
            .replace(e.clone(), next.expect("same"))
            .expect("replace")
            .is_some()
    );
    assert!(store.history(&e.name).expect("history").is_empty());
}

#[test]
fn history_keeps_the_newest_records_of_the_view_it_was_taken_from() {
    let store = MemoryMvStore::new();
    let name = entry().name;
    store.create(entry()).expect("create");
    for at in 0..4 {
        store.record(&name, "mv-1", record(at), 2).expect("record");
    }
    store
        .record(&name, "an-older-view", record(9), 2)
        .expect("record");
    let kept: Vec<i64> = store
        .history(&name)
        .expect("history")
        .iter()
        .map(|r| r.started_us)
        .collect();
    assert_eq!(kept, [2, 3]);
}

#[test]
fn checks_are_kept_apart_from_refreshes_and_go_with_their_view() {
    let check = |at| CheckRecord {
        started_us: at,
        duration_us: 5,
        table_version: Some(3),
        source_versions: BTreeMap::from([("file:///s".to_owned(), "id@4".to_owned())]),
        rows: 7,
        outcome: CheckOutcome::Drifted {
            groups: 1,
            missing: 2,
            extra: 0,
            repaired: Some(4),
        },
    };
    let bytes = check(1).encode().expect("encode");
    assert_eq!(CheckRecord::decode(&bytes).expect("decode"), check(1));
    assert!(CheckRecord::decode(b"{").is_err());

    let store = MemoryMvStore::new();
    let name = entry().name;
    store.create(entry()).expect("create");
    for at in 0..3 {
        store
            .record_check(&name, "mv-1", check(at), 2)
            .expect("record");
    }
    store
        .record_check(&name, "an-older-view", check(9), 2)
        .expect("record");
    assert_eq!(store.checks(&name).expect("checks"), [check(1), check(2)]);
    assert!(store.history(&name).expect("history").is_empty());
    store.remove(&name).expect("remove");
    store.create(entry()).expect("create");
    assert!(store.checks(&name).expect("checks").is_empty());
}
