// SPDX-License-Identifier: Apache-2.0
//! Tests of the reader's record in its state path.

use std::sync::Arc;

use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};

use super::*;

const TABLE: &str = "shop.orders";

struct Fixture {
    store: Arc<dyn ObjectStore>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
        }
    }

    fn root(&self) -> CheckpointRoot {
        CheckpointRoot::new(Arc::clone(&self.store), Path::from("checkpoints/mysql"))
    }

    async fn create(&self) -> Record {
        Record::create(self.root(), server()).await.unwrap()
    }

    async fn open(&self) -> Record {
        Record::open(self.root()).await.unwrap()
    }
}

fn names(name: &str) -> FileNames {
    FileNames::split(name).unwrap().0
}

fn server() -> Server {
    Server::new("3e11fa47".to_owned(), names("binlog.000001"), 3_000_000_001)
}

fn at(file: u64, offset: u64) -> Place {
    Place::new(file, offset).unwrap()
}

#[tokio::test]
async fn a_record_survives_a_restart() {
    let fixture = Fixture::new();
    assert!(matches!(
        Record::open(fixture.root()).await,
        Err(RecordError::NoRecord(_))
    ));
    let mut record = fixture.create().await;
    record.attach(TABLE, at(3, 400), "a:1-5").await.unwrap();
    record
        .attach("shop.items", at(3, 500), "a:1-6")
        .await
        .unwrap();
    record
        .stop("shop.items", at(3, 900).position())
        .await
        .unwrap();
    record
        .note_files(&BTreeMap::from([(3, 1000), (4, 2000)]), at(3, 4).position())
        .await
        .unwrap();
    drop(record);

    let record = fixture.open().await;
    assert_eq!(record.server(), &server());
    assert_eq!(record.gtids(), "a:1-6");
    assert_eq!(record.files(), &BTreeMap::from([(3, 1000), (4, 2000)]));
    assert_eq!(record.tables().len(), 2);
    assert!(matches!(
        record.tables()[TABLE],
        TableState::Attached { .. }
    ));
    assert!(matches!(
        record.tables()["shop.items"],
        TableState::Stopped { .. }
    ));
    assert!(matches!(
        Record::create(fixture.root(), server()).await,
        Err(RecordError::Exists(_))
    ));
}

#[tokio::test]
async fn a_table_goes_through_its_states_in_order() {
    let fixture = Fixture::new();
    let mut record = fixture.create().await;
    let position = at(3, 900).position();
    assert!(matches!(
        record.stop(TABLE, position).await,
        Err(RecordError::State { .. })
    ));
    record.attach(TABLE, at(3, 400), "").await.unwrap();
    assert!(matches!(
        record.attach(TABLE, at(3, 400), "").await,
        Err(RecordError::State { .. })
    ));
    record.stop(TABLE, position).await.unwrap();
    record.detach(TABLE).await.unwrap();
    assert!(fixture.open().await.tables().is_empty());
    record.attach(TABLE, at(5, 4), "").await.unwrap();
}

#[tokio::test]
async fn files_that_no_table_needs_are_forgotten() {
    let fixture = Fixture::new();
    let mut record = fixture.create().await;
    record.attach(TABLE, at(3, 400), "").await.unwrap();
    let files = BTreeMap::from([(3, 1000), (4, 2000)]);
    record
        .note_files(&files, at(3, 4).position())
        .await
        .unwrap();
    let files = BTreeMap::from([(4, 2000), (5, 3000)]);
    record
        .note_files(&files, at(4, 4).position())
        .await
        .unwrap();
    assert_eq!(record.files(), &files);
    // A file made at another time is another log.
    let other = BTreeMap::from([(4, 2001)]);
    assert!(matches!(
        record.note_files(&other, at(4, 4).position()).await,
        Err(RecordError::OtherLog { file: 4 })
    ));
}

#[tokio::test]
async fn another_server_or_a_gap_is_refused() {
    let mut record = Fixture::new().create().await;
    // Before the log's start, so that the start is what refuses.
    record.attach(TABLE, at(2, 4), "").await.unwrap();
    record
        .check_server("3e11fa47", &names("binlog.000009"))
        .unwrap();
    assert!(matches!(
        record.check_server("4e11fa47", &names("binlog.000009")),
        Err(RecordError::OtherServer)
    ));
    assert!(matches!(
        record.check_server("3e11fa47", &names("mysql-bin.000009")),
        Err(RecordError::OtherNames)
    ));

    let check = |position: Place| {
        record.check_resume(
            TABLE,
            position.position(),
            at(3, 4).position(),
            at(5, 700).position(),
        )
    };
    check(at(3, 4)).unwrap();
    check(at(5, 700)).unwrap();
    assert!(matches!(check(at(2, 900)), Err(RecordError::Gap { .. })));
    assert!(matches!(
        check(at(5, 701)),
        Err(RecordError::AheadOfServer { .. })
    ));
}

#[tokio::test]
async fn a_damaged_record_is_not_used() {
    use futures::TryStreamExt as _;

    let fixture = Fixture::new();
    fixture
        .create()
        .await
        .attach(TABLE, at(3, 400), "")
        .await
        .unwrap();
    let files: Vec<_> = fixture.store.list(None).try_collect().await.unwrap();
    let newest = files.iter().map(|file| &file.location).max().unwrap();
    fixture.store.put(newest, "{}".into()).await.unwrap();
    assert!(matches!(
        Record::open(fixture.root()).await,
        Err(RecordError::File { .. })
    ));
}
