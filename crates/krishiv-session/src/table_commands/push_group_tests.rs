// SPDX-License-Identifier: Apache-2.0
//! Who shares a push ingest commit, and when its window ends. The commits themselves are in
//! `tests/push_ingest.rs`.

use arrow_schema::{DataType, Field, Schema};

use super::*;

const LONG: Duration = Duration::from_secs(3600);

fn schema(name: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, DataType::Int32, true)]))
}

fn setup() -> (Session, Arc<Lane>) {
    let session = Session::new().unwrap();
    let lane = session.state.runtime.pushes.lane(vec!["t".to_owned()]);
    (session, lane)
}

fn shared(a: &Member, b: &Member) -> bool {
    Arc::ptr_eq(&a.window, &b.window)
}

#[test]
fn a_table_has_one_lane_while_a_stream_holds_it() {
    let groups = PushGroups::default();
    let name = || vec!["c".to_owned(), "t".to_owned()];
    let lane = groups.lane(name());
    assert!(Arc::ptr_eq(&lane, &groups.lane(name())));
    assert!(!Arc::ptr_eq(&lane, &groups.lane(vec!["other".to_owned()])));
    drop(lane);
    // The next new lane sweeps the ones without a stream.
    let _other = groups.lane(vec!["other".to_owned()]);
    assert_eq!(locked(&groups.lanes).len(), 1);
}

#[test]
fn a_shorter_wait_brings_the_end_forward_for_every_stream() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let clock = first.clock(u64::MAX);
    let before = clock.until();
    let second = Member::join(&lane, &session, &schema("a"), LONG / 2);
    assert!(shared(&first, &second));
    let brought = clock.until();
    assert!(brought < before);
    let third = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(shared(&first, &third));
    assert_eq!(clock.until(), brought, "a longer wait changes nothing");
}

#[test]
fn the_bytes_of_all_streams_fill_the_window() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    let (one, two) = (first.clock(100), second.clock(100));
    one.add(60);
    assert!(!one.is_closed());
    two.add(40);
    assert!(one.is_closed() && two.is_closed());
    let next = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(!shared(&first, &next), "a full window takes no stream");
}

#[test]
fn a_window_past_its_end_takes_no_stream() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), Duration::ZERO);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(!shared(&first, &second));
    // The first one leaving takes only its own window away.
    drop(first);
    let third = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(shared(&second, &third));
}

#[test]
fn other_columns_or_settings_have_a_window_of_their_own() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let columns = Member::join(&lane, &session, &schema("b"), LONG);
    assert!(!shared(&first, &columns));
    let other = session.new_session();
    let same = Member::join(&lane, &other, &schema("a"), LONG);
    assert!(shared(&first, &same), "another session with equal settings");
    other.conf().set("spark.sql.ansi.enabled", "false").unwrap();
    let settings = Member::join(&lane, &other, &schema("a"), LONG);
    assert!(!shared(&first, &settings));
}

#[test]
fn the_last_stream_to_leave_ends_the_window() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    let clock = first.clock(u64::MAX);
    drop(first);
    assert!(!clock.is_closed());
    drop(second);
    assert!(clock.is_closed());
    assert!(locked(&lane.windows).is_empty());
}

#[test]
fn only_a_newer_call_takes_a_stream_id_over() {
    let (_session, lane) = setup();
    let (first, took) = Call::open(&lane, "a");
    assert!(!took);
    let (_other, took) = Call::open(&lane, "b");
    assert!(!took);
    assert!(!*first.watch().borrow());
    let (second, took) = Call::open(&lane, "a");
    assert!(took);
    let watch = first.watch();
    assert!(*watch.borrow() && !*second.watch().borrow());
    // The older call going away leaves the newer one's hold in place.
    drop(first);
    assert_eq!(locked(&lane.calls).len(), 2);
    drop(second);
    assert_eq!(locked(&lane.calls).len(), 1);
    assert!(!Call::open(&lane, "a").1);
}
