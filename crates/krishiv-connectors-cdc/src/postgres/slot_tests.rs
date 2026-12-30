// SPDX-License-Identifier: Apache-2.0
//! The confirm rule and the slot's files: no step may let the server drop what a table still needs.

use std::sync::Arc;

use krishiv_connector_sdk::{BoxFuture, ConnectorError, StateFiles, StateRecord};
use krishiv_stream::WriterId;
use krishiv_stream::checkpoint_file;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::CheckpointState;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;

fn slot(id: &str) -> SlotKey {
    SlotKey {
        name: "krishiv_orders".to_owned(),
        id: id.to_owned(),
    }
}

fn server() -> ServerId {
    ServerId {
        system: "7431".to_owned(),
        timeline: 1,
    }
}

struct Place(Arc<InMemory>);

impl Place {
    fn new() -> Self {
        Self(Arc::new(InMemory::new()))
    }

    fn root(&self) -> Arc<dyn StateFiles> {
        let store: Arc<dyn ObjectStore> = Arc::<InMemory>::clone(&self.0);
        let root = CheckpointRoot::new(store, Path::from("slots/krishiv_orders"));
        Arc::new(CheckpointState::new(root))
    }

    async fn create(&self, at: u64) -> Slot {
        Slot::create(self.root(), slot("one"), server(), Lsn(at))
            .await
            .unwrap()
    }

    async fn open(&self, at: u64) -> Result<Slot, SlotError> {
        Slot::open(self.root(), &slot("one"), &server(), Lsn(at)).await
    }
}

/// Copies and attaches `table`, with the copy at `point`.
async fn add(slot: &mut Slot, table: &str, point: u64) {
    slot.join(table).await.unwrap();
    slot.copy_from(table, Lsn(point)).await.unwrap();
    slot.attach(table).await.unwrap();
}

#[tokio::test]
async fn the_slot_follows_the_slowest_table() {
    let mut slot = Place::new().create(100).await;
    add(&mut slot, "a", 100).await;
    add(&mut slot, "b", 100).await;
    slot.report("a", Lsn(300)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), None, "b has not reported");
    slot.report("b", Lsn(200)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(200)));
    assert_eq!(slot.advance().await.unwrap(), None, "nothing new");
    slot.report("b", Lsn(400)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(300)));
}

#[tokio::test]
async fn after_a_restart_every_table_must_report_again() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    add(&mut slot, "b", 100).await;
    drop(slot);
    let mut slot = place.open(150).await.unwrap();
    assert_eq!(slot.record().confirmed, Lsn(150), "the server is ahead");
    slot.report("a", Lsn(900)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), None);
    slot.report("b", Lsn(160)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(160)));
}

#[tokio::test]
async fn a_joining_table_holds_the_slot_until_its_first_report() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    slot.report("a", Lsn(200)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(200)));
    slot.join("b").await.unwrap();
    slot.report("a", Lsn(500)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), None);
    slot.copy_from("b", Lsn(400)).await.unwrap();
    assert_eq!(slot.advance().await.unwrap(), None);

    // The hold survives a restart in the middle of the copy.
    let mut again = place.open(200).await.unwrap();
    again.report("a", Lsn(500)).unwrap();
    assert_eq!(again.advance().await.unwrap(), None);

    again.attach("b").await.unwrap();
    assert_eq!(again.advance().await.unwrap(), None);
    again.report("b", Lsn(450)).unwrap();
    assert_eq!(again.advance().await.unwrap(), Some(Lsn(450)));
}

#[tokio::test]
async fn a_stopped_table_holds_the_slot_and_a_detached_one_does_not() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    add(&mut slot, "b", 100).await;
    slot.report("a", Lsn(300)).unwrap();
    slot.report("b", Lsn(200)).unwrap();
    slot.stop("b").await.unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(200)));
    slot.report("a", Lsn(400)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), None);

    slot.restart("b").await.unwrap();
    assert_eq!(
        slot.advance().await.unwrap(),
        None,
        "its old report does not count"
    );
    slot.detach("b").await.unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(400)));
    let error = slot.report("b", Lsn(500)).unwrap_err();
    assert!(matches!(error, SlotError::State { .. }), "{error}");
}

#[tokio::test]
async fn a_table_that_stops_before_it_reports_holds_the_confirmed_position() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    drop(slot);
    let mut slot = place.open(100).await.unwrap();
    slot.stop("a").await.unwrap();
    let stopped = TableState::Stopped { position: Lsn(100) };
    assert_eq!(slot.record().tables["a"], stopped);
}

#[tokio::test]
async fn a_table_that_stops_before_it_reports_does_not_go_back_before_its_copy() {
    let mut slot = Place::new().create(100).await;
    add(&mut slot, "a", 100).await;
    add(&mut slot, "b", 400).await;
    slot.stop("b").await.unwrap();
    let stopped = TableState::Stopped { position: Lsn(400) };
    assert_eq!(slot.record().tables["b"], stopped);
    slot.restart("b").await.unwrap();
    let attached = TableState::Attached { start: Lsn(400) };
    assert_eq!(slot.record().tables["b"], attached);
}

#[tokio::test]
async fn an_empty_set_confirms_nothing() {
    let mut slot = Place::new().create(100).await;
    assert_eq!(slot.advance().await.unwrap(), None);
    add(&mut slot, "a", 100).await;
    slot.report("a", Lsn(200)).unwrap();
    slot.detach("a").await.unwrap();
    assert_eq!(slot.advance().await.unwrap(), None);
}

#[tokio::test]
async fn a_position_outside_the_servers_log_needs_a_new_copy() {
    let mut slot = Place::new().create(100).await;
    add(&mut slot, "a", 100).await;
    slot.check_resume("a", Lsn(100), Lsn(100)).unwrap();
    let gap = slot.check_resume("a", Lsn(99), Lsn(500)).unwrap_err();
    assert!(matches!(gap, SlotError::Gap { .. }), "{gap}");
    let ahead = slot.check_resume("a", Lsn(501), Lsn(500)).unwrap_err();
    assert!(matches!(ahead, SlotError::AheadOfServer { .. }), "{ahead}");
    let gap = slot.report("a", Lsn(99)).unwrap_err();
    assert!(matches!(gap, SlotError::Gap { .. }), "{gap}");
}

#[tokio::test]
async fn a_lower_report_lowers_the_floor() {
    let mut slot = Place::new().create(100).await;
    add(&mut slot, "a", 100).await;
    slot.report("a", Lsn(300)).unwrap();
    slot.report("a", Lsn(200)).unwrap();
    assert_eq!(slot.advance().await.unwrap(), Some(Lsn(200)));
}

#[tokio::test]
async fn another_server_timeline_or_slot_is_refused() {
    let place = Place::new();
    place.create(100).await;
    for other in [
        ServerId {
            timeline: 2,
            ..server()
        },
        ServerId {
            system: "7432".to_owned(),
            ..server()
        },
    ] {
        let error = Slot::open(place.root(), &slot("one"), &other, Lsn(100)).await;
        assert!(matches!(error, Err(SlotError::OtherServer { .. })));
    }
    let error = Slot::open(place.root(), &slot("two"), &server(), Lsn(100)).await;
    assert!(matches!(error, Err(SlotError::OtherSlot { .. })));
}

#[tokio::test]
async fn a_slot_made_again_under_its_name_starts_with_no_tables() {
    let place = Place::new();
    let mut old = place.create(100).await;
    add(&mut old, "a", 100).await;
    let again = Slot::create(place.root(), slot("one"), server(), Lsn(100)).await;
    assert!(matches!(again, Err(SlotError::Exists(_))));

    Slot::create(place.root(), slot("two"), server(), Lsn(900))
        .await
        .unwrap();
    let new = Slot::open(place.root(), &slot("two"), &server(), Lsn(900))
        .await
        .unwrap();
    assert!(new.record().tables.is_empty());
    let error = place.open(100).await;
    assert!(matches!(error, Err(SlotError::OtherSlot { .. })));
    // The old creation's process, if it still runs, cannot write either.
    assert!(matches!(old.stop("a").await, Err(SlotError::Store(_))));
}

#[tokio::test]
async fn a_missing_or_damaged_record_is_an_error() {
    let place = Place::new();
    let error = place.open(100).await.unwrap_err();
    assert!(matches!(error, SlotError::NoRecord(_)), "{error}");

    let mut slot = place.create(100).await;
    slot.join("a").await.unwrap();
    let newest = Path::from("slots/krishiv_orders/1.json");
    let bytes = place.0.get(&newest).await.unwrap().bytes().await.unwrap();
    let cut = bytes.slice(..bytes.len() / 2);
    place.0.put(&newest, cut.into()).await.unwrap();
    // File 0 is whole, but it does not know that `a` joined.
    let error = place.open(100).await.unwrap_err();
    assert!(matches!(error, SlotError::File { .. }), "{error}");
}

/// Files whose store cannot be read.
#[derive(Debug)]
struct Unreachable(Arc<dyn StateFiles>);

impl StateFiles for Unreachable {
    fn create<'a>(
        &'a self,
        name: &'a str,
        kind: &'static str,
        version: u16,
        json: String,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        self.0.create(name, kind, version, json)
    }

    fn get<'a>(
        &'a self,
        _: &'a str,
        _: &'static str,
        _: u16,
    ) -> BoxFuture<'a, Result<Option<StateRecord>, ConnectorError>> {
        Box::pin(std::future::ready(Err(ConnectorError::io("no route"))))
    }

    fn list(&self) -> BoxFuture<'_, Result<Vec<String>, ConnectorError>> {
        self.0.list()
    }

    fn location(&self) -> String {
        self.0.location()
    }
}

#[tokio::test]
async fn a_store_that_cannot_be_read_is_a_store_error() {
    let place = Place::new();
    place.create(100).await;
    let files = Arc::new(Unreachable(place.root()));
    let error = Slot::open(files, &slot("one"), &server(), Lsn(100)).await;
    assert!(matches!(error, Err(SlotError::Store(_))), "{error:?}");
}

#[tokio::test]
async fn the_newest_file_is_the_highest_number() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    for _ in 0..11 {
        slot.join("a").await.unwrap();
    }
    slot.join("last").await.unwrap();
    let slot = place.open(100).await.unwrap();
    assert!(slot.record().tables.contains_key("last"));
}

#[tokio::test]
async fn a_second_owner_fails_to_write_and_stops_confirming() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    let mut old = place.open(100).await.unwrap();
    let mut new = place.open(100).await.unwrap();
    new.join("b").await.unwrap();
    old.report("a", Lsn(200)).unwrap();
    let error = old.join("c").await.unwrap_err();
    assert!(matches!(error, SlotError::Store(_)), "{error}");
    assert!(!old.record().tables.contains_key("c"));
    assert_eq!(old.advance().await.unwrap(), None);
}

#[tokio::test]
async fn an_owner_that_was_replaced_confirms_nothing_past_the_new_table() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    let mut old = place.open(100).await.unwrap();
    let mut new = place.open(100).await.unwrap();
    new.join("b").await.unwrap();
    old.report("a", Lsn(200)).unwrap();
    assert_eq!(old.advance().await.unwrap(), None);
    assert_eq!(old.record().confirmed, Lsn(100));
}

#[tokio::test]
async fn steps_out_of_order_are_refused() {
    let mut slot = Place::new().create(100).await;
    assert!(slot.attach("a").await.is_err(), "not in the set");
    assert!(slot.detach("a").await.is_err(), "not in the set");
    slot.join("a").await.unwrap();
    assert!(slot.attach("a").await.is_err(), "no copy yet");
    assert!(slot.report("a", Lsn(200)).is_err(), "not attached");
    let below = slot.copy_from("a", Lsn(99)).await;
    assert!(matches!(below, Err(SlotError::Gap { .. })));
    slot.copy_from("a", Lsn(100)).await.unwrap();
    slot.attach("a").await.unwrap();
    assert!(slot.join("a").await.is_err(), "already attached");
    assert!(slot.restart("a").await.is_err(), "not stopped");
}

#[test]
fn positions_are_text_in_the_file() {
    let state = TableState::Joining {
        hold: Lsn(0x16_B374_D848),
        start: None,
    };
    let bytes = checkpoint_file::encode(KIND, 1, WriterId::random(), &state).unwrap();
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains(r#""state":"joining""#), "{text}");
    assert!(text.contains(r#""hold":"16/B374D848""#), "{text}");
    let (_, back): (_, TableState) = checkpoint_file::decode(KIND, 1..=1, &bytes).unwrap();
    assert_eq!(back, state);
}

/// The connector hands its record over as JSON. The file must be the one `checkpoint_file::encode` makes of the
/// record itself, which is what releases before the SDK wrote.
#[tokio::test]
async fn the_file_is_the_one_written_before_the_sdk() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    let newest = Path::from("slots/krishiv_orders/3.json");
    let bytes = place.0.get(&newest).await.unwrap().bytes().await.unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    let (header, body) = text.split_once('\n').unwrap();
    assert_eq!(
        body,
        concat!(
            r#"{"slot":{"name":"krishiv_orders","id":"one"},"#,
            r#""server":{"system":"7431","timeline":1},"confirmed":"0/64","#,
            r#""tables":{"a":{"state":"attached","start":"0/64"}}}"#
        )
    );

    let header: serde_json::Value = serde_json::from_str(header).unwrap();
    let writer = u128::from_str_radix(header["writer"].as_str().unwrap(), 16).unwrap();
    let writer = WriterId(writer.to_be_bytes());
    let before = checkpoint_file::encode(KIND, FORMAT_VERSION, writer, slot.record()).unwrap();
    assert_eq!(before.as_slice(), &bytes[..]);
}

#[tokio::test]
async fn a_copy_that_starts_again_keeps_its_hold() {
    let place = Place::new();
    let mut slot = place.create(100).await;
    add(&mut slot, "a", 100).await;
    slot.join("b").await.unwrap();
    slot.copy_from("b", Lsn(300)).await.unwrap();
    slot.report("a", Lsn(500)).unwrap();
    slot.advance().await.unwrap();
    // The copy of `b` broke off, and so did the process.
    let mut slot = place.open(100).await.unwrap();
    slot.join("b").await.unwrap();
    assert!(
        slot.attach("b").await.is_err(),
        "the new copy has no position"
    );
    // Anywhere from the first hold on: the log is still there.
    slot.copy_from("b", Lsn(100)).await.unwrap();
    slot.attach("b").await.unwrap();
}

#[tokio::test]
async fn the_partitions_of_a_copy_last_until_the_next_copy() {
    let partitions = |links: &str| -> Partitions {
        serde_json::from_str(&format!(r#"{{"10":{{"name":"s.p","links":"{links}"}}}}"#)).unwrap()
    };
    let place = Place::new();
    let mut slot = place.create(100).await;
    slot.join("a").await.unwrap();
    let early = slot.keep_partitions("a", partitions("1")).await;
    assert!(matches!(early, Err(SlotError::State { .. })), "{early:?}");
    slot.copy_from("a", Lsn(100)).await.unwrap();
    slot.keep_partitions("a", partitions("1")).await.unwrap();
    slot.attach("a").await.unwrap();
    slot.keep_partitions("a", partitions("2")).await.unwrap();
    drop(slot);

    let mut slot = place.open(100).await.unwrap();
    assert_eq!(slot.record().partitions["a"], partitions("2"));
    slot.detach("a").await.unwrap();
    assert!(slot.record().partitions.is_empty());
    let unknown = slot.keep_partitions("b", partitions("1")).await;
    assert!(matches!(unknown, Err(SlotError::State { .. })));
}
