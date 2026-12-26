// SPDX-License-Identifier: Apache-2.0
//! Tables that leave, against answers written here: the record always goes before the publication, and a start that
//! was killed is finished by the next one. That the SQL means what it should is for `tests/live.rs`.

use std::sync::Arc;

use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::CheckpointState;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

use super::super::client::tests::{answer, done, refusal, signed_in};
use super::super::lsn::Lsn;
use super::super::slot::{ServerId, SlotKey};
use super::*;

const PIPELINE: &str = "01hzy3k9q8w7e6r5t4y3u2i1o0";
const NAME: &str = "krishiv_01hzy3k9q8w7e6r5t4y3u2i1o0";
const MANAGED: PublicationChoice = PublicationChoice::Managed;

fn root(store: &Arc<InMemory>) -> Arc<CheckpointState> {
    let root = CheckpointRoot::new(Arc::<InMemory>::clone(store), Path::from("slot"));
    Arc::new(CheckpointState::new(root))
}

fn slot_key() -> SlotKey {
    SlotKey {
        name: NAME.to_owned(),
        id: "one".to_owned(),
    }
}

fn server_id() -> ServerId {
    ServerId {
        system: "7431".to_owned(),
        timeline: 1,
    }
}

async fn open(store: &Arc<InMemory>) -> Slot {
    Slot::open(root(store), &slot_key(), &server_id(), Lsn(100))
        .await
        .unwrap()
}

/// A slot that `tables` read: the files 0 to 3 times their number.
async fn slot_of(tables: &[&str]) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let mut slot = Slot::create(root(&store), slot_key(), server_id(), Lsn(100))
        .await
        .unwrap();
    for table in tables {
        slot.join(&key(table)).await.unwrap();
        slot.copy_from(&key(table), Lsn(200)).await.unwrap();
        slot.attach(&key(table)).await.unwrap();
    }
    store
}

fn key(table: &str) -> String {
    format!("shop/public.{table}")
}

fn name(table: &str) -> TableName {
    TableName {
        schema: "public".to_owned(),
        name: table.to_owned(),
    }
}

fn table(of: &str) -> SourceTable {
    SourceTable {
        key: key(of),
        name: name(of),
    }
}

fn leaving(of: &str) -> Leaving {
    Leaving {
        stream: format!("stream-{of}"),
        table: table(of),
    }
}

fn detached(of: &str, file: u64) -> LeaveEvent {
    LeaveEvent::Detached {
        stream: format!("stream-{of}"),
        key: key(of),
        file,
    }
}

fn unpublished(of: &str) -> LeaveEvent {
    LeaveEvent::Unpublished {
        stream: format!("stream-{of}"),
    }
}

fn still_published(of: &str, publication: &str) -> LeaveEvent {
    LeaveEvent::StillPublished {
        stream: format!("stream-{of}"),
        publication: publication.to_owned(),
        table: name(of),
    }
}

/// The members of the managed publication.
fn members_are(tables: &[&str]) -> Vec<u8> {
    let rows: Vec<_> = tables.iter().map(|t| [Some("public"), Some(*t)]).collect();
    answer(&rows.iter().map(<[_; 2]>::as_slice).collect::<Vec<_>>())
}

fn start<'a>(reads: &'a [SourceTable], leaving: &'a [Leaving]) -> Membership<'a> {
    Membership {
        pipeline: PIPELINE,
        permission: Permission::Existing,
        choice: &MANAGED,
        reads,
        leaving,
    }
}

struct Outcome {
    result: Result<(), LeaveError>,
    events: Vec<LeaveEvent>,
    sent: String,
}

/// Runs the step on `slot` against a server that gives `answers` and is then gone.
async fn run(slot: &mut Slot, membership: Membership<'_>, answers: &[Vec<u8>]) -> Outcome {
    let (mut client, mut server): (_, DuplexStream) = signed_in();
    server.write_all(&answers.concat()).await.unwrap();
    server.shutdown().await.unwrap();
    let mut events = Vec::new();
    let result = leave(&mut client, slot, membership, |event| events.push(event)).await;
    drop(client);
    let mut sent = Vec::new();
    server.read_to_end(&mut sent).await.unwrap();
    Outcome {
        result,
        events,
        sent: String::from_utf8_lossy(&sent).into_owned(),
    }
}

fn drop_of(table: &str) -> String {
    format!("ALTER PUBLICATION \"{NAME}\" DROP TABLE ONLY \"public\".\"{table}\"")
}

fn has_left(slot: &Slot, table: &str) -> bool {
    slot.record().tables.get(&key(table)) == Some(&TableState::Detached)
}

#[tokio::test]
async fn a_table_leaves_the_record_and_then_the_publication() {
    let store = slot_of(&["a", "b"]).await;
    let mut slot = open(&store).await;
    assert_eq!(slot.file(), 6);
    let (reads, gone) = ([table("a")], [leaving("b")]);
    let answers = [members_are(&["a", "b"]), done()];
    let out = run(&mut slot, start(&reads, &gone), &answers).await;
    out.result.unwrap();
    assert_eq!(out.events, [detached("b", 7), unpublished("b")]);
    assert!(out.sent.contains(&drop_of("b")), "{}", out.sent);
    assert!(!out.sent.contains(&drop_of("a")));

    let slot = open(&store).await;
    assert!(has_left(&slot, "b") && !has_left(&slot, "a"));
}

#[tokio::test]
async fn a_start_that_was_killed_is_finished_by_the_next_one() {
    let (reads, gone) = ([table("a")], [leaving("b")]);
    let all = [detached("b", 7), unpublished("b")];
    // The server is gone before the members are read, and before the table is dropped.
    for answers in [vec![], vec![members_are(&["a", "b"])]] {
        let store = slot_of(&["a", "b"]).await;
        let out = run(&mut open(&store).await, start(&reads, &gone), &answers).await;
        assert!(matches!(out.result, Err(LeaveError::Client(_))));
        assert_eq!(out.events, all[..1]);

        let mut slot = open(&store).await;
        assert!(has_left(&slot, "b"));
        let answers = [members_are(&["a", "b"]), done()];
        let out = run(&mut slot, start(&reads, &gone), &answers).await;
        out.result.unwrap();
        assert_eq!(out.events, all);
        assert!(out.sent.contains(&drop_of("b")));

        // Killed after everything, or before the report arrived: the same reports, and nothing is changed.
        let out = run(&mut slot, start(&reads, &gone), &[members_are(&["a"])]).await;
        out.result.unwrap();
        assert_eq!(out.events, all);
        assert!(!out.sent.contains("ALTER"), "{}", out.sent);
    }
}

#[tokio::test]
async fn nothing_leaves_the_publication_when_the_record_is_not_written() {
    let store = slot_of(&["a", "b"]).await;
    let mut slot = open(&store).await;
    // Another process writes the next file.
    open(&store).await.stop(&key("a")).await.unwrap();
    let (reads, gone) = ([table("a")], [leaving("b")]);
    let out = run(&mut slot, start(&reads, &gone), &[]).await;
    assert!(matches!(
        out.result,
        Err(LeaveError::Slot(SlotError::Store(_)))
    ));
    assert_eq!(out.events, []);
    assert_eq!(out.sent, "");
}

#[tokio::test]
async fn a_table_that_was_never_there_is_reported_at_once() {
    let store = slot_of(&["a"]).await;
    let (reads, gone) = ([table("a")], [leaving("b")]);
    let answers = [members_are(&["a"])];
    let out = run(&mut open(&store).await, start(&reads, &gone), &answers).await;
    out.result.unwrap();
    assert_eq!(out.events, [detached("b", 3), unpublished("b")]);
    assert!(!out.sent.contains("ALTER"));
}

#[tokio::test]
async fn a_table_dropped_in_the_meantime_has_left() {
    for code in ["42704", "42P01"] {
        let store = slot_of(&["b"]).await;
        let gone = [leaving("b")];
        let answers = [members_are(&["b"]), refusal(code)];
        let out = run(&mut open(&store).await, start(&[], &gone), &answers).await;
        out.result.unwrap();
        assert_eq!(out.events, [detached("b", 4), unpublished("b")]);
    }
    let store = slot_of(&["b"]).await;
    let gone = [leaving("b")];
    let answers = [members_are(&["b"]), refusal("42501")];
    let out = run(&mut open(&store).await, start(&[], &gone), &answers).await;
    assert!(out.result.is_err());
    assert_eq!(out.events, [detached("b", 4)]);
}

#[tokio::test]
async fn a_table_that_came_back_is_passed_over() {
    let store = slot_of(&["a"]).await;
    let mut slot = open(&store).await;
    let (reads, gone) = ([table("a")], [leaving("a")]);
    let out = run(&mut slot, start(&reads, &gone), &[]).await;
    out.result.unwrap();
    assert_eq!(out.events, []);
    assert_eq!(out.sent, "");
    assert!(!has_left(&slot, "a"));
}

#[tokio::test]
async fn a_table_read_under_another_key_stays_published() {
    let store = slot_of(&["a"]).await;
    let reads = [SourceTable {
        key: "other/public.a".to_owned(),
        name: name("a"),
    }];
    let gone = [leaving("a")];
    let answers = [members_are(&["a"])];
    let out = run(&mut open(&store).await, start(&reads, &gone), &answers).await;
    out.result.unwrap();
    assert_eq!(out.events, [detached("a", 4), still_published("a", NAME)]);
    assert!(!out.sent.contains("ALTER"));
}

#[tokio::test]
async fn a_customers_publication_keeps_the_table() {
    let theirs = PublicationChoice::Provided("shop".to_owned());
    let kinds = || answer(&[&[Some("t"); 5]]);
    let b = [Some("7"), Some("public"), Some("b"), Some("t")];
    let gone = [leaving("b")];
    for permission in [Permission::Existing, Permission::ResumeCreation] {
        let membership = Membership {
            permission,
            choice: &theirs,
            ..start(&[], &gone)
        };
        let store = slot_of(&["b"]).await;
        let mut slot = open(&store).await;
        let out = run(&mut slot, membership, &[kinds(), answer(&[&b])]).await;
        out.result.unwrap();
        assert_eq!(out.events, [detached("b", 4), still_published("b", "shop")]);
        assert!(!out.sent.contains("ALTER"));

        // The customer took it out.
        let out = run(&mut slot, membership, &[kinds(), answer(&[])]).await;
        out.result.unwrap();
        assert_eq!(out.events, [detached("b", 4), unpublished("b")]);
    }
}

#[tokio::test]
async fn a_resumed_start_takes_strays_out_of_the_record_first() {
    let store = slot_of(&["a", "old"]).await;
    let reads = [table("a")];
    let resume = Membership {
        permission: Permission::ResumeCreation,
        ..start(&reads, &[])
    };
    // Killed at the first drop: the record has let the table go already.
    let found = members_are(&["a", "gone", "old"]);
    let out = run(
        &mut open(&store).await,
        resume,
        std::slice::from_ref(&found),
    )
    .await;
    assert!(out.result.is_err());
    let mut slot = open(&store).await;
    assert!(has_left(&slot, "old") && !has_left(&slot, "a"));

    let out = run(&mut slot, resume, &[found, refusal("42P01"), done()]).await;
    out.result.unwrap();
    assert_eq!(out.events, []);
    assert!(out.sent.contains(&drop_of("gone")) && out.sent.contains(&drop_of("old")));
    assert!(!out.sent.contains(&drop_of("a")));

    // Any other start changes nothing that it was not told to.
    let out = run(&mut slot, start(&reads, &[]), &[]).await;
    out.result.unwrap();
    assert_eq!(out.sent, "");
}

#[tokio::test]
async fn a_resumed_start_on_a_customers_publication_settles_the_record() {
    let theirs = PublicationChoice::Provided("shop".to_owned());
    let store = slot_of(&["a", "old"]).await;
    let mut slot = open(&store).await;
    let reads = [table("a")];
    let resume = Membership {
        permission: Permission::ResumeCreation,
        choice: &theirs,
        ..start(&reads, &[])
    };
    let out = run(&mut slot, resume, &[]).await;
    out.result.unwrap();
    assert!(has_left(&slot, "old") && !has_left(&slot, "a"));
    assert_eq!(out.sent, "");
}
