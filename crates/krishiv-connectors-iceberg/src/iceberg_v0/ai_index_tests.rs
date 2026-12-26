// SPDX-License-Identifier: Apache-2.0
//! The commit of the `krishiv.ai-index` table property (`maintenance/ai_index.rs`) over the
//! in-memory table of `refs_tests.rs`: races, conflicts, unknown answers and a replaced table.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64};

use iceberg::TableUpdate;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::commit::CommitContext;
use super::commit_tests::TestClock;
use super::maintenance::ai_index::{Change, PROPERTY, State, change};
use super::refs_tests::{Before, Memory, two};

fn run(on: &Memory, what: &Change) -> Result<State, KrishivError> {
    let clock = TestClock {
        now: AtomicI64::new(0),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let cx = CommitContext {
        io: &on.io,
        clock: &clock,
        max_metadata_bytes: 1 << 20,
    };
    futures::executor::block_on(change(on, cx, what))
}

fn put(key: &str, value: &str) -> TableUpdate {
    TableUpdate::SetProperties {
        updates: HashMap::from([(key.to_owned(), value.to_owned())]),
    }
}

fn set(value: &str) -> Change {
    Change::Set(value.to_owned())
}

fn property(t: &Memory) -> Option<String> {
    t.metadata().properties().get(PROPERTY).cloned()
}

#[test]
fn the_property_is_set_read_and_removed() {
    let t = Memory::new(two());
    let none = run(&t, &Change::Get).unwrap();
    assert_eq!(none.value, None);
    assert_eq!(none.uuid, t.metadata().uuid().to_string());
    assert_eq!(none.location, t.metadata().location());
    assert_eq!(t.requests(), 0);

    assert_eq!(run(&t, &set("a")).unwrap().value.as_deref(), Some("a"));
    assert_eq!(run(&t, &Change::Get).unwrap().value.as_deref(), Some("a"));
    assert_eq!(t.requests(), 1);
    // A property commit adds no snapshot.
    assert_eq!(t.metadata().snapshots().count(), 2);

    let gone = run(&t, &Change::Remove("a".to_owned())).unwrap();
    assert_eq!(gone.value, None);
    assert_eq!(property(&t), None);
    assert_eq!(t.requests(), 2);
}

#[test]
fn a_value_in_the_way_is_reported_and_kept() {
    let t = Memory::new(two());
    run(&t, &set("a")).unwrap();
    let there = run(&t, &set("b")).unwrap();
    assert_eq!(there.value.as_deref(), Some("a"));
    let there = run(&t, &Change::Remove("b".to_owned())).unwrap();
    assert_eq!(there.value.as_deref(), Some("a"));
    assert_eq!(property(&t).as_deref(), Some("a"));
    // Only the first statement sent a request.
    assert_eq!(t.requests(), 1);
}

#[test]
fn a_conflict_is_retried_on_the_table_as_it_is_now() {
    // Something else moved: both changes are kept.
    let t = Memory::new(two())
        .then(Before::Refused)
        .then(Before::Other(vec![put("owner", "x")]));
    assert_eq!(run(&t, &set("a")).unwrap().value.as_deref(), Some("a"));
    assert_eq!(t.requests(), 2);
    assert_eq!(t.metadata().properties().get("owner").unwrap(), "x");

    // The first request applied, its duplicate got the conflict: done, not sent again.
    let t = Memory::new(two()).then(Before::Duplicated);
    assert_eq!(run(&t, &set("a")).unwrap().value.as_deref(), Some("a"));
    assert_eq!(t.requests(), 1);
}

#[test]
fn the_retry_budget_ends_in_property_commit_failed() {
    let mut t = Memory::new(two());
    for _ in 0..6 {
        t = t.then(Before::Refused);
    }
    let e = run(&t, &set("a")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergPropertyCommitFailed
    );
    // The first request and the default four retries.
    assert_eq!(t.requests(), 5);
    assert_eq!(property(&t), None);
}

#[test]
fn an_unknown_answer_and_a_replaced_table_stop_the_change() {
    let t = Memory::new(two()).then(Before::Unknown);
    let e = run(&t, &set("a")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergPropertyCommitStateUnknown
    );
    assert_eq!(t.requests(), 1);

    let t = Memory::new(two()).then(Before::Replaced);
    let e = run(&t, &set("a")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
    assert_eq!(property(&t), None);
}
