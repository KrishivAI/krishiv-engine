// SPDX-License-Identifier: Apache-2.0
//! Tests of the committing half against one table in a catalog in memory, with files on disk.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use async_trait::async_trait;
use krishiv_common::config::Config;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use serde_json::Value;

use super::super::super::commit_tests::TestClock;
use super::super::clean::{Touched, TouchedId};
use super::super::prepared::Preparer;
use super::super::retry::Retries;
use super::super::table::tests::{Answer, ClosedBelow, World};
use super::*;
use crate::sink_tables::CreateOutcome;
use crate::{IcebergMetadata, IcebergTable};

const WRITER: WriterId = WriterId([0xab; 16]);
const OTHER: WriterId = WriterId([0xcd; 16]);
/// The sink's folder in the table.
const FOLDER: &str = "krishiv-stream/q/s/";

/// Has the world's table as `db.t` while `there`.
pub(crate) struct Names {
    world: Arc<World>,
    pub(crate) there: AtomicBool,
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Names")
    }
}

#[async_trait]
impl Catalog for Names {
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable> {
        if namespace != ["db"] || name != "t" || !self.there.load(Ordering::SeqCst) {
            return Ok(NamedTable::Missing);
        }
        let metadata = serde_json::to_value(self.world.catalog.now()).unwrap();
        let table = IcebergTable::from_metadata(
            &self.world.env.reg,
            &IcebergMetadata::from_json(metadata)?,
            &self.world.env.at("metadata/v1.metadata.json"),
            namespace,
            name,
            &Config::new(),
        )?;
        let table = table.with_committer(Arc::clone(&self.world.catalog) as Arc<dyn CommitTable>);
        Ok(NamedTable::Table(Box::new(table)))
    }

    async fn create_table(&self, _: &[String], _: &str, _: &Value) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }

    async fn create_namespace(&self, _: &[String]) -> Result<CreateOutcome> {
        Ok(CreateOutcome::Exists)
    }
}

pub(crate) struct Setup {
    pub(crate) world: Arc<World>,
    pub(crate) names: Arc<Names>,
    pub(crate) closed: Arc<ClosedBelow>,
    pub(in crate::iceberg_v0) clock: Arc<TestClock>,
    pub(crate) records: Records,
}

impl Setup {
    pub(crate) fn new() -> Self {
        let world = Arc::new(World::new());
        let root = world.env.at("cp/sinks/s");
        let root = world.storage.paths.locate(&root).unwrap();
        Self {
            names: Arc::new(Names {
                world: Arc::clone(&world),
                there: AtomicBool::new(true),
            }),
            closed: Arc::new(ClosedBelow(AtomicU64::new(0))),
            clock: Arc::new(TestClock {
                now: AtomicI64::new(1),
                waits: Mutex::default(),
                max_jitter: AtomicBool::new(false),
            }),
            records: Records::new(world.storage.io.clone(), root),
            world,
        }
    }

    pub(crate) fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.world.env.rt.block_on(work)
    }

    fn committer(&self, generation: u32) -> Committer {
        Committer::new(self.parts(generation))
    }

    pub(crate) fn parts(&self, generation: u32) -> Parts {
        Parts {
            catalog: Arc::clone(&self.names) as Arc<dyn Catalog>,
            closed: Arc::clone(&self.closed) as Arc<dyn ClosedGroups>,
            clock: Arc::clone(&self.clock) as Arc<dyn CommitClock>,
            records: self.records.clone(),
            query_id: QueryId(5).to_string(),
            sink_id: "s".into(),
            generation,
            rules: Rules {
                parallel: 4,
                timeout: Duration::from_secs(60),
                defer: true,
                skip: false,
            },
            on_lost: OnLost::Fail,
            max_age: Duration::from_secs(3600),
            fence: None,
        }
    }

    /// The transaction of one task with `files`.
    pub(crate) fn txn(&self, task: u32, epoch: u64, files: Files<StagedFile>) -> PreparedTxn {
        let preparer = Preparer {
            sink: sink_id(),
            generation: 1,
            task,
            attempt: 0,
        };
        let sections = [Section {
            uuid: self.world.uuid.clone(),
            namespace: vec!["db".into()],
            table: "t".into(),
            branch: "main".into(),
            target: 1 << 20,
            files,
        }];
        let prepared = preparer.prepare(&self.records, EpochId(epoch), &sections);
        self.run(prepared).unwrap()
    }

    /// Writes a data file below the sink's folder.
    fn put(&self, name: &str) -> std::path::PathBuf {
        let path = self.world.env.dir.path().join(FOLDER).join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"data").unwrap();
        path
    }

    /// The record that generation 1 wrote to the sink's folder.
    fn touch(&self) {
        let id = TouchedId {
            generation: 1,
            task: 0,
            attempt: 0,
            n: 0,
        };
        let folder = Folder {
            uuid: self.world.uuid.clone(),
            prefix: self.world.env.at(FOLDER),
            namespace: vec!["db".into()],
            table: "t".into(),
        };
        let touched = Touched {
            folders: vec![folder],
        };
        let written = self.records.write_touched(id, &touched);
        self.run(written).unwrap();
    }

    fn touched(&self) -> usize {
        let touched = self.run(self.records.touched_before(9)).unwrap();
        touched.records.len()
    }

    fn recover(&self, keep: &[PreparedTxn], writers: &BTreeSet<WriterId>) -> LeftStaged {
        let cleanup = StagedCleanup {
            generation: 2,
            writer: WRITER,
            committed_through: Some(EpochId(3)),
            closed_through: None,
            floor: None,
            keep,
            writers,
        };
        self.run(self.committer(2).recover(cleanup)).unwrap()
    }
}

pub(crate) fn sink_id() -> SinkId {
    SinkId::parse("s").unwrap()
}

pub(crate) fn key(epoch: u64, recovered: bool) -> StreamCommit {
    StreamCommit {
        query_id: QueryId(5),
        sink_id: sink_id(),
        c: EpochId(epoch),
        committed_through: None,
        recovered,
        recovered_set_has_files: recovered,
    }
}

pub(crate) fn snapshot(epoch: u64, rows: &str) -> (Option<String>, String) {
    (Some(epoch.to_string()), rows.to_owned())
}

#[test]
fn the_sections_of_all_tasks_are_one_snapshot_and_a_replay_adds_nothing() {
    let setup = Setup::new();
    let first = setup.committer(1);
    setup.run(first.first_start()).unwrap();
    let txns = [
        setup.txn(0, 1, setup.world.files_in("a/", 1)),
        setup.txn(1, 1, setup.world.files_in("b/", 1)),
    ];
    let done = setup.run(first.commit(&key(1, false), &txns)).unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(setup.world.catalog.history(), [snapshot(1, "40")]);

    // The marker was not written before the crash.
    let second = setup.committer(2);
    setup.run(second.commit(&key(1, true), &txns)).unwrap();
    assert_eq!(setup.world.catalog.history(), [snapshot(1, "40")]);
}

#[test]
fn a_group_without_rows_opens_no_table() {
    let setup = Setup::new();
    setup.names.there.store(false, Ordering::SeqCst);
    let committer = setup.committer(1);
    let done = setup.run(committer.commit(&key(1, false), &[])).unwrap();
    assert!(done.advances_mark());
    assert_eq!(setup.world.catalog.history(), []);
}

#[test]
fn a_dropped_table_fails_the_group_with_its_name() {
    let setup = Setup::new();
    let committer = setup.committer(1);
    let txns = [setup.txn(0, 1, setup.world.files(1))];
    setup.names.there.store(false, Ordering::SeqCst);
    let error = setup
        .run(committer.commit(&key(1, false), &txns))
        .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("db.t"), "{text}");
    assert!(text.contains("dropped or renamed"), "{text}");
}

#[test]
fn a_deferred_table_is_taken_over_by_the_next_generation() {
    let setup = Setup::new();
    let first = setup.committer(1);
    setup.run(first.first_start()).unwrap();
    setup.world.catalog.down.store(true, Ordering::SeqCst);
    let txns = [setup.txn(0, 1, setup.world.files(1))];
    setup.run(first.commit(&key(1, false), &txns)).unwrap();
    assert_eq!(first.waiting().len(), 1);
    setup.world.catalog.down.store(false, Ordering::SeqCst);
    setup.closed.0.store(2, Ordering::SeqCst);

    let second = setup.committer(2);
    setup.run(second.restore()).unwrap();
    let waiting = second.waiting();
    assert_eq!(waiting[0].table, "db.t");
    let mut retries = Retries::default();
    setup.run(second.retrier().drain(&mut retries)).unwrap();
    assert_eq!(second.waiting(), []);
    assert_eq!(setup.world.catalog.history(), [snapshot(1, "20")]);
}

#[test]
fn a_lost_answer_does_not_write_the_rows_twice() {
    let setup = Setup::new();
    let committer = setup.committer(1);
    setup.run(committer.first_start()).unwrap();
    setup.world.catalog.script([Answer::Applied]);
    let txns = [setup.txn(0, 1, setup.world.files(1))];
    setup.run(committer.commit(&key(1, false), &txns)).unwrap();
    let txns = [setup.txn(0, 2, setup.world.files(2))];
    setup.run(committer.commit(&key(2, false), &txns)).unwrap();
    assert_eq!(
        setup.world.catalog.history(),
        [snapshot(2, "20"), snapshot(1, "20")]
    );
}

#[test]
fn intents_are_deleted_once_no_kept_manifest_needs_them() {
    let setup = Setup::new();
    let committer = setup.committer(1);
    setup.run(committer.first_start()).unwrap();
    for epoch in [1, 2] {
        let txns = [setup.txn(0, epoch, setup.world.files(epoch))];
        let key = key(epoch, false);
        let committed = committer.commit(&key, &txns);
        setup.run(committed).unwrap();
        setup.closed.0.store(epoch + 1, Ordering::SeqCst);
    }
    let groups = || {
        let intents = setup.run(setup.records.intents()).unwrap();
        let groups: Vec<u64> = intents.records.keys().map(|id| id.group).collect();
        (groups, intents.proven_floor())
    };
    assert_eq!(groups(), (vec![1, 2], Some(Floor::Start)));
    // A manifest of epoch 2 is kept. The table's newer intent replaces the one of group 1.
    setup.run(committer.clean_intents(2, 2)).unwrap();
    assert_eq!(groups(), (vec![2], Some(Floor::Start)));
    setup.run(committer.clean_intents(3, 2)).unwrap();
    assert_eq!(groups(), (vec![], Some(Floor::Group(2))));

    let next = setup.committer(2);
    let txns = [setup.txn(0, 3, setup.world.files(3))];
    setup.run(next.commit(&key(3, true), &txns)).unwrap();
    assert_eq!(setup.world.catalog.history().len(), 3);
}

#[test]
fn recovery_deletes_only_files_that_nothing_names() {
    let setup = Setup::new();
    setup.touch();
    let own = WRITER.hex();
    let orphan = setup.put(&format!("g1-{own}/e5/x=1/a.parquet"));
    let committed = setup.put(&format!("g1-{own}/e3/a.parquet"));
    let running = setup.put(&format!("g2-{own}/e5/a.parquet"));
    let kept = setup.world.files_in(&format!("{FOLDER}g1-{own}/e4/"), 4);
    let keep = [setup.txn(0, 4, kept)];

    let left = setup.recover(&keep, &BTreeSet::from([WRITER]));
    assert_eq!(left, LeftStaged::default());
    assert!(!orphan.exists());
    assert!(committed.exists() && running.exists());
    let kept = setup.put(&format!("g1-{own}/e4/other.parquet"));
    let names = std::fs::read_dir(kept.parent().unwrap()).unwrap();
    assert_eq!(names.count(), 3, "the two kept files and the new one");
    assert_eq!(setup.touched(), 0);
}

#[test]
fn files_of_another_root_stay_and_are_counted() {
    let setup = Setup::new();
    setup.touch();
    let foreign = setup.put(&format!("g1-{}/e5/a.parquet", OTHER.hex()));
    let left = setup.recover(&[], &BTreeSet::from([WRITER]));
    assert_eq!(left, LeftStaged { files: 1, bytes: 4 });
    assert!(foreign.exists());
    assert_eq!(setup.touched(), 1, "the next generation looks again");
}

#[test]
fn the_record_of_a_dropped_table_goes() {
    let setup = Setup::new();
    setup.touch();
    setup.names.there.store(false, Ordering::SeqCst);
    let left = setup.recover(&[], &BTreeSet::from([WRITER]));
    assert_eq!(left, LeftStaged::default());
    assert_eq!(setup.touched(), 0);
}

#[test]
fn a_declined_checkpoint_leaves_no_data_files() {
    let setup = Setup::new();
    let files = setup.world.files_in("a/", 1);
    let txns = [setup.txn(0, 1, files)];
    setup.run(setup.committer(1).abort(&txns)).unwrap();
    let left = std::fs::read_dir(setup.world.env.dir.path().join("a")).unwrap();
    assert_eq!(left.count(), 0);
}

#[test]
fn a_name_in_a_record_reads_back() {
    for parts in [&["db", "t"][..], &["a.b", "c`d", "ü t"]] {
        let (table, namespace) = parts.split_last().unwrap();
        let target = Target {
            namespace: namespace.iter().map(ToString::to_string).collect(),
            table: (*table).to_owned(),
        };
        assert_eq!(name_parts(&quoted(&target)).unwrap(), parts);
    }
}
