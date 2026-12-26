// SPDX-License-Identifier: Apache-2.0
//! The stored form of a position, and every start the target's history can lead to.

use std::collections::BTreeMap;
use std::sync::Mutex;

use krishiv_common::error::ErrorClass;
use krishiv_connector_sdk::ConnectorError;

use super::*;
use crate::testing::engine_error;

/// A table's commits by id, and the ids that were read.
#[derive(Default)]
struct Table {
    commits: BTreeMap<String, Commit>,
    read: Mutex<Vec<String>>,
}

impl History for Table {
    async fn commit(&self, id: &str) -> Result<Option<Commit>, ConnectorError> {
        self.read.lock().unwrap().push(id.to_owned());
        Ok(self.commits.get(id).cloned())
    }
}

impl Table {
    fn with(mut self, id: &str, parent: Parent, position: Option<Position>) -> Self {
        let position = position.map(|p| p.encode().unwrap());
        let commit = Commit { position, parent };
        self.commits.insert(id.to_owned(), commit);
        self
    }

    /// Commits `1` to `n`, each on the one before; those in `ours` have the stream's position.
    fn linear(n: u32, ours: &[u32]) -> Self {
        (1..=n).fold(Self::default(), |table, i| {
            let parent = if i == 1 { Parent::First } else { on(i - 1) };
            table.with(&i.to_string(), parent, ours.contains(&i).then(|| at(i)))
        })
    }

    fn read(&self) -> Vec<String> {
        self.read.lock().unwrap().clone()
    }

    async fn start(&self, head: u32, recorded: Recorded<'_>) -> Result<Start, StartError> {
        start(
            self,
            target(&head.to_string()),
            &orders(),
            &Kind::Cdc,
            recorded,
        )
        .await
    }
}

fn target(head: &str) -> Target<'_> {
    Target {
        table: "lake.orders",
        head: Some(head),
        has_rows: true,
    }
}

fn on(parent: u32) -> Parent {
    Parent::Commit(parent.to_string())
}

fn orders() -> SourceKey {
    SourceKey {
        connection: "c1".to_owned(),
        object: "public.orders".to_owned(),
    }
}

fn at(i: u32) -> Position {
    Position {
        source: orders(),
        kind: Kind::Cdc,
        at: format!("0/{i}"),
        checkpoint: Some(u64::from(i)),
    }
}

fn entry(last: &str) -> Recorded<'_> {
    Recorded::Entry { last: Some(last) }
}

fn resumed(i: u32) -> Start {
    Start::Resume(Found {
        commit: i.to_string(),
        position: at(i),
    })
}

fn the_gap(start: Result<Start, StartError>) -> Gap {
    match start {
        Err(StartError::Gap { gap, .. }) => gap,
        other => panic!("not a gap: {other:?}"),
    }
}

#[test]
fn the_stored_form_is_fixed() {
    let cdc = r#"{"v":1,"source":{"connection":"c1","object":"public.orders"},"kind":{"mode":"cdc"},"at":"0/7","checkpoint":7}"#;
    let batch = r#"{"v":1,"source":{"connection":"c1","object":"public.orders"},"kind":{"mode":"incremental","cursor":["day","id"]},"at":"[\"2026-12-23\",5]"}"#;
    let by_cursor = Position {
        kind: Kind::Incremental {
            cursor: vec!["day".to_owned(), "id".to_owned()],
        },
        at: r#"["2026-12-23",5]"#.to_owned(),
        checkpoint: None,
        ..at(7)
    };
    for (position, stored) in [(at(7), cdc), (by_cursor, batch)] {
        assert_eq!(position.encode().unwrap(), stored);
        assert_eq!(Position::decode(stored), Ok(position));
    }
}

#[test]
fn the_name_of_the_iceberg_tag_is_fixed() {
    // printf 'c1\0public.orders' | sha256sum
    assert_eq!(orders().iceberg_tag(), "krishiv_cdc_38d9a50b11300f40");
    // The connection and the object cannot run into each other.
    let key = |connection: &str, object: &str| SourceKey {
        connection: connection.to_owned(),
        object: object.to_owned(),
    };
    assert_ne!(key("a", "bc").iceberg_tag(), key("ab", "c").iceberg_tag());
}

#[test]
fn a_newer_or_damaged_value_is_told_apart_and_not_shown() {
    let newer = Position::decode(r#"{"v":2,"from":"elsewhere"}"#);
    assert_eq!(newer, Err(PositionError::Newer(2)));
    for damaged in ["", "secret", "{}", r#"{"v":0}"#, r#"{"v":1,"at":"secret"}"#] {
        let error = Position::decode(damaged).unwrap_err();
        assert_eq!(error, PositionError::Damaged, "{damaged}");
        assert!(!error.to_string().contains("secret"));
    }
}

#[tokio::test]
async fn the_newest_position_counts_and_nothing_older_is_read() {
    let table = Table::linear(6, &[2, 4]);
    assert_eq!(table.start(6, entry("4")).await.unwrap(), resumed(4));
    assert_eq!(table.read(), ["6", "5", "4"]);
}

#[tokio::test]
async fn a_commit_that_the_checkpoint_does_not_know_yet_counts() {
    // The process ended between the table's commit and the checkpoint's.
    let table = Table::linear(5, &[2, 4]);
    assert_eq!(table.start(5, entry("2")).await.unwrap(), resumed(4));
    let first = Recorded::Entry { last: None };
    assert_eq!(table.start(5, first).await.unwrap(), resumed(4));
}

#[tokio::test]
async fn a_restore_leads_to_the_version_it_restored() {
    // Version 7 puts version 3 back, so 4 to 6 are not in the table.
    let table = Table::linear(6, &[2, 5]).with("7", on(3), None);
    assert_eq!(
        the_gap(table.start(7, entry("5")).await),
        Gap::Restored("5".to_owned())
    );
    // A batch run goes on from the older position and loads the time in between again.
    assert_eq!(table.start(7, Recorded::NotKept).await.unwrap(), resumed(2));
    // A restore to a state that has the stream's last commit is no gap.
    let table = Table::linear(6, &[2]).with("7", on(3), None);
    assert_eq!(table.start(7, entry("2")).await.unwrap(), resumed(2));
}

#[tokio::test]
async fn a_history_that_ends_early_is_a_gap() {
    let mut expired = Table::linear(6, &[2]);
    expired.commits.remove("3");
    let unnamed = Table::linear(6, &[2]).with("3", Parent::Unknown, None);
    let circle = Table::linear(6, &[2]).with("3", on(6), None);
    for (table, at) in [(expired, "3"), (unnamed, "3"), (circle, "6")] {
        let cut = Gap::Cut {
            last: "2".to_owned(),
            at: at.to_owned(),
        };
        assert_eq!(the_gap(table.start(6, entry("2")).await), cut);
        // Without a checkpoint the older position is simply not there.
        let start = table.start(6, Recorded::NotKept).await;
        assert!(
            matches!(start, Err(StartError::NotEmpty { .. })),
            "{start:?}"
        );
    }
}

#[tokio::test]
async fn a_source_that_the_checkpoint_does_not_know_never_resumes() {
    let table = Table::linear(3, &[2]);
    assert_eq!(
        the_gap(table.start(3, Recorded::Missing).await),
        Gap::NoEntry
    );
}

#[tokio::test]
async fn another_source_or_kind_is_no_position() {
    let elsewhere = SourceKey {
        connection: "c2".to_owned(),
        ..orders()
    };
    let by = |column: &str| Kind::Incremental {
        cursor: vec![column.to_owned()],
    };
    let position = |source: SourceKey, kind: Kind| Position {
        source,
        kind,
        ..at(9)
    };
    let table = Table::linear(1, &[1])
        .with("2", on(1), Some(position(elsewhere, Kind::Cdc)))
        .with("3", on(2), Some(position(orders(), by("created"))));
    assert_eq!(table.start(3, entry("1")).await.unwrap(), resumed(1));

    let updated = by("updated_at");
    let start = start(&table, target("3"), &orders(), &updated, Recorded::NotKept).await;
    assert!(
        matches!(start, Err(StartError::NotEmpty { .. })),
        "{start:?}"
    );
}

#[tokio::test]
async fn a_first_load_needs_an_empty_table() {
    let table = Table::linear(2, &[]);
    let mut target = target("2");
    for recorded in [
        Recorded::Missing,
        Recorded::NotKept,
        Recorded::Entry { last: None },
    ] {
        target.has_rows = true;
        let refused = start(&table, target, &orders(), &Kind::Cdc, recorded).await;
        let error = engine_error(&ConnectorError::from(refused.unwrap_err()));
        assert_eq!(error.error_class(), ErrorClass::KrishivIngestTargetNotEmpty);
        target.has_rows = false;
        let first = start(&table, target, &orders(), &Kind::Cdc, recorded).await;
        assert_eq!(first.unwrap(), Start::FirstLoad);
    }
    target.head = None;
    let first = start(&table, target, &orders(), &Kind::Cdc, Recorded::Missing).await;
    assert_eq!(first.unwrap(), Start::FirstLoad);
}

#[tokio::test]
async fn an_emptied_table_that_lost_the_streams_commit_is_a_gap_not_a_first_load() {
    let table = Table::linear(4, &[3]).with("5", on(1), None);
    let mut target = target("5");
    target.has_rows = false;
    let start = start(&table, target, &orders(), &Kind::Cdc, entry("3")).await;
    assert_eq!(the_gap(start), Gap::Restored("3".to_owned()));
}

#[tokio::test]
async fn a_position_that_cannot_be_read_stops_the_start() {
    let mut table = Table::linear(3, &[1]);
    let newer = Commit {
        position: Some(r#"{"v":2}"#.to_owned()),
        parent: on(1),
    };
    table.commits.insert("2".to_owned(), newer);
    let error = table.start(3, entry("1")).await.unwrap_err();
    assert!(error.to_string().contains("commit 2"), "{error}");
    let error = engine_error(&ConnectorError::from(error));
    assert_eq!(error.error_class(), ErrorClass::KrishivIngestHistoryGap);
}
