// SPDX-License-Identifier: Apache-2.0
//! Tests of one table's loads and appends against a catalog in memory with files on disk.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};

use iceberg::spec::{Operation, Snapshot, Summary};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    ErrorClass, KrishivCatalogDelegationUnavailable, KrishivCatalogFailure,
};
use krishiv_exec::mv_table::SinkMark;
use krishiv_io::ScalarValue;
use tokio::sync::Semaphore;

use super::super::super::append_tests::{MAX, create};
use super::super::super::commit_tests::{TestClock, refs_only};
use super::super::super::data_file::{WrittenDataFile, partition_tuple};
use super::super::super::provider_tests::{Env, env};
use super::super::super::scan::read_manifest_files;
use super::super::super::storage::Registered;
use super::super::attempt::{OnLost, Order, TableState, commit_table};
use super::*;

/// How the catalog treats one request.
pub(crate) enum Answer {
    Conflict,
    /// Applied, but the answer is lost.
    Applied,
    /// Neither applied nor answered.
    Dropped,
    Refused(KrishivError),
    /// Refused with a class of the catalog; `applied`: an earlier copy of the request was not.
    Classed {
        applied: bool,
    },
    /// Never answered: the process that sent it is gone by then.
    Killed {
        applied: bool,
    },
    /// Takes effect when the gate opens, and is then answered.
    Held(Arc<Semaphore>),
    /// Timed out; [`Catalog::deliver`] brings it to the catalog.
    Late,
}

/// One call of a sink's observer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SeenCommit {
    pub(crate) table: Option<String>,
    pub(crate) uuid: String,
    pub(crate) snapshot: i64,
    pub(crate) sizes: Vec<u64>,
}

/// An observer that keeps what it is told.
#[derive(Debug, Default)]
pub(crate) struct Seen(Mutex<Vec<SeenCommit>>);

impl Seen {
    pub(crate) fn take(&self) -> Vec<SeenCommit> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

impl SinkCommitObserver for Seen {
    fn committed(&self, commit: &SinkCommitted<'_>) {
        self.0.lock().unwrap().push(SeenCommit {
            table: commit.table.map(str::to_owned),
            uuid: commit.table_uuid.to_owned(),
            snapshot: commit.snapshot_id,
            sizes: commit.file_sizes.to_vec(),
        });
    }
}

type Request = (Vec<TableRequirement>, Vec<TableUpdate>);

pub(crate) struct Catalog {
    name: String,
    metadata: Mutex<TableMetadata>,
    /// The answers to the next requests; a request without one is applied.
    answers: Mutex<VecDeque<Answer>>,
    /// Whether each load asked for all snapshots.
    loads: Mutex<Vec<bool>>,
    /// Loads fail after the next request.
    cut: AtomicBool,
    pub(crate) down: AtomicBool,
    /// The commit requests so far. One that is applied at once is counted after that.
    pub(crate) requests: AtomicUsize,
    late: Mutex<Vec<Request>>,
}

impl Catalog {
    pub(crate) fn new(name: &str, metadata: TableMetadata) -> Self {
        Self {
            name: name.to_owned(),
            metadata: Mutex::new(metadata),
            answers: Mutex::default(),
            loads: Mutex::default(),
            cut: AtomicBool::default(),
            down: AtomicBool::default(),
            requests: AtomicUsize::default(),
            late: Mutex::default(),
        }
    }

    /// Answers as usual again.
    pub(crate) fn unscripted(&self) {
        self.answers.lock().unwrap().clear();
    }

    /// The scripted answers that no request got yet.
    pub(crate) fn unused(&self) -> usize {
        self.answers.lock().unwrap().len()
    }

    /// Brings the late requests to the catalog, and says how many it applied.
    pub(crate) fn deliver(&self) -> usize {
        let late = std::mem::take(&mut *self.late.lock().unwrap());
        late.into_iter().filter(|r| self.land(r.clone())).count()
    }

    /// Applies the request if its requirements hold.
    fn land(&self, (requirements, updates): Request) -> bool {
        let mut metadata = self.metadata.lock().unwrap();
        match apply(&metadata, &requirements, updates) {
            Ok(after) => {
                *metadata = after;
                true
            }
            Err(_) => false,
        }
    }

    /// Another engine compacts the table: a snapshot without a mark, over the same rows.
    pub(crate) fn compact(&self) {
        let mut metadata = self.metadata.lock().unwrap();
        let head = metadata.current_snapshot().unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(metadata.last_sequence_number() + 1)
            .with_parent_snapshot_id(Some(head.snapshot_id()))
            .with_sequence_number(metadata.last_sequence_number() + 1)
            .with_timestamp_ms(metadata.last_updated_ms())
            .with_manifest_list(head.manifest_list())
            .with_summary(Summary {
                operation: Operation::Replace,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema_id())
            .build();
        let builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), None);
        let builder = builder.set_branch_snapshot(snapshot, "main").unwrap();
        *metadata = builder.build().unwrap().metadata;
    }

    /// Removes every snapshot but the newest.
    pub(crate) fn expire(&self) {
        let mut metadata = self.metadata.lock().unwrap();
        let head = metadata.current_snapshot_id();
        let old = metadata.snapshots().map(|s| s.snapshot_id());
        let old: Vec<i64> = old.filter(|id| Some(*id) != head).collect();
        let builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), None);
        let after = builder.remove_snapshots(&old).build().unwrap();
        *metadata = after.metadata;
    }

    pub(crate) fn now(&self) -> TableMetadata {
        self.metadata.lock().unwrap().clone()
    }

    pub(crate) fn script(&self, answers: impl IntoIterator<Item = Answer>) {
        self.answers.lock().unwrap().extend(answers);
    }

    fn take_loads(&self) -> Vec<bool> {
        std::mem::take(&mut *self.loads.lock().unwrap())
    }

    /// The marks and row counts of the current branch, newest first.
    pub(crate) fn history(&self) -> Vec<(Option<String>, String)> {
        let metadata = self.now();
        let mut at = metadata.current_snapshot().cloned();
        let mut all = Vec::new();
        while let Some(snapshot) = at {
            let summary = &snapshot.summary().additional_properties;
            let rows = summary.get("added-records").cloned();
            all.push((
                summary.get(EPOCH_PROP).cloned(),
                rows.unwrap_or_else(|| "0".into()),
            ));
            at = snapshot
                .parent_snapshot_id()
                .and_then(|id| metadata.snapshot_by_id(id).cloned());
        }
        all
    }
}

fn apply(
    metadata: &TableMetadata,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
) -> iceberg::Result<TableMetadata> {
    for requirement in requirements {
        requirement.check(Some(metadata))?;
    }
    let mut builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), None);
    for update in updates {
        builder = update.apply(builder)?;
    }
    Ok(builder.build()?.metadata)
}

#[async_trait]
impl CommitTable for Catalog {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let answer = self.answers.lock().unwrap().pop_front();
        let request = (requirements, updates);
        let count = || self.requests.fetch_add(1, Ordering::SeqCst);
        match answer {
            Some(Answer::Killed { applied }) => {
                // Only the last request of a process that was killed before can be stale here.
                if applied && !self.land(request) {
                    return CommitOutcome::Conflict {
                        stale: true,
                        class: None,
                    };
                }
                count();
                return std::future::pending().await;
            }
            Some(Answer::Late) => {
                self.late.lock().unwrap().push(request);
                count();
                return CommitOutcome::Unknown("timed out".into());
            }
            Some(Answer::Held(gate)) => {
                count();
                gate.acquire().await.unwrap().forget();
                return if self.land(request) {
                    CommitOutcome::Committed(Box::new(self.now()))
                } else {
                    CommitOutcome::Conflict {
                        stale: true,
                        class: None,
                    }
                };
            }
            _ => {}
        }
        let (requirements, updates) = request;
        self.down
            .store(self.cut.load(Ordering::SeqCst), Ordering::SeqCst);
        let refused = || CommitOutcome::Refused {
            class: "LOCATION_REFUSED".into(),
            status: 400,
        };
        match answer {
            Some(Answer::Conflict) => {
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
            Some(Answer::Dropped) => return CommitOutcome::Unknown("timed out".into()),
            Some(Answer::Refused(e)) => return CommitOutcome::Failed(e),
            Some(Answer::Classed { applied: false }) => return refused(),
            // Those of the first match are answered above.
            _ => {}
        }
        let mut metadata = self.metadata.lock().unwrap();
        match apply(&metadata, &requirements, updates) {
            Ok(after) => {
                *metadata = after;
                count();
            }
            Err(_) => {
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
        }
        if matches!(answer, Some(Answer::Classed { .. })) {
            refused()
        } else if answer.is_some() {
            CommitOutcome::Unknown("timed out".into())
        } else {
            CommitOutcome::Committed(Box::new(metadata.clone()))
        }
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        self.loads.lock().unwrap().push(all_snapshots);
        if self.down.load(Ordering::SeqCst) {
            return Err(internal("no catalog".into()));
        }
        let metadata = self.now();
        Ok(if all_snapshots {
            metadata
        } else {
            refs_only(&metadata)
        })
    }
}

/// Numbers the intents; with `broken`, storage refuses them.
#[derive(Default)]
struct Memory {
    next: AtomicU64,
    broken: AtomicBool,
}

impl IntentStore for Memory {
    async fn create(
        &self,
        group: u64,
        generation: u64,
        _n: u64,
        _tables: Vec<TableIntent>,
    ) -> Result<IntentId, RecordsError> {
        if self.broken.load(Ordering::SeqCst) {
            return Err(RecordsError::Storage(internal("no storage".into())));
        }
        let n = self.next.fetch_add(1, Ordering::SeqCst);
        Ok(IntentId {
            group,
            generation,
            n,
        })
    }
}

/// Every group below this one is closed.
pub(crate) struct ClosedBelow(pub(crate) AtomicU64);

#[async_trait]
impl ClosedGroups for ClosedBelow {
    async fn closed(&self, group: u64) -> Result<bool, KrishivError> {
        Ok(group < self.0.load(Ordering::SeqCst))
    }
}

pub(crate) struct World {
    pub(in crate::iceberg_v0) env: Env,
    io: FileIO,
    pub(crate) storage: Registered,
    clock: TestClock,
    pub(crate) catalog: Arc<Catalog>,
    closed: ClosedBelow,
    intents: IntentWriter<Memory>,
    pub(crate) uuid: String,
}

impl World {
    pub(crate) fn new() -> Self {
        let env = env();
        let metadata = create(&env, 2).metadata().clone();
        Self {
            io: env.reg.file_io(),
            storage: env.reg.registered().unwrap(),
            clock: TestClock {
                now: AtomicI64::new(1),
                waits: Mutex::default(),
                max_jitter: AtomicBool::new(false),
            },
            uuid: metadata.uuid().to_string(),
            catalog: Arc::new(Catalog::new("db.t", metadata)),
            closed: ClosedBelow(AtomicU64::new(0)),
            intents: IntentWriter::new(Memory::default(), 1),
            env,
        }
    }

    fn sink<'a>(&'a self, query_id: &'a str) -> SinkContext<'a, Memory> {
        SinkContext {
            commit: CommitContext {
                io: &self.io,
                clock: &self.clock,
                max_metadata_bytes: MAX,
            },
            io: &self.storage.io,
            paths: self.storage.paths.as_ref(),
            closed: &self.closed,
            intents: &self.intents,
            query_id,
            sink_id: "s",
            fence: None,
            told: None,
        }
    }

    fn table<'a>(&'a self, sink: &'a SinkContext<'a, Memory>) -> SinkTable<'a, Memory> {
        SinkTable {
            sink,
            catalog: self.catalog.as_ref(),
            uuid: &self.uuid,
            branch: "main",
        }
    }

    /// Two files with 10 rows each, staged by `epoch`.
    pub(crate) fn files(&self, epoch: u64) -> Files<StagedFile> {
        self.files_in("", epoch)
    }

    /// As [`World::files`], in `folder`, which is empty or ends in `/`.
    pub(crate) fn files_in(&self, folder: &str, epoch: u64) -> Files<StagedFile> {
        std::fs::create_dir_all(self.env.dir.path().join(folder)).unwrap();
        let metadata = self.catalog.now();
        let file = |x: i32| {
            let name = format!("{folder}e{epoch}-{x}.parquet");
            std::fs::write(self.env.dir.path().join(&name), b"data").unwrap();
            let partition = partition_tuple(
                metadata.default_partition_spec(),
                metadata.current_schema(),
                &[Some(ScalarValue::Int32(x))],
            );
            StagedFile::new(WrittenDataFile {
                location: self.env.at(&name),
                size: 4,
                rows: 10,
                metrics: Default::default(),
                partition: partition.unwrap(),
                spec_id: 0,
                split_offsets: None,
                sort_order_id: None,
            })
            .unwrap()
        };
        Files {
            epoch,
            schema_id: metadata.current_schema_id(),
            spec_id: 0,
            rows: 20,
            files: vec![file(1), file(2)],
        }
    }

    /// Commits `epoch` of the query `query_id` without the commit loop.
    fn append(&self, query_id: &str, epoch: u64) {
        let sink = self.sink(query_id);
        let table = self.table(&sink);
        self.env.rt.block_on(async {
            let on = table.load().await.unwrap();
            let sections = [self.files(epoch)];
            table.append(&on, epoch, &sections).await.unwrap();
        });
        self.catalog.take_loads();
    }

    /// Commits `epoch` through the commit loop.
    fn commit(
        &self,
        state: &mut TableState<Loaded>,
        epoch: u64,
        fresh: bool,
    ) -> Result<Vec<u64>, Failure<KrishivError>> {
        let sink = self.sink("q");
        let table = self.table(&sink);
        let order = Order {
            uuid: &self.uuid,
            branch: "main",
            floor: None,
            fresh,
            on_lost: OnLost::Fail,
        };
        let group = Some((epoch, vec![self.files(epoch)]));
        self.env
            .rt
            .block_on(commit_table(&table, state, order, BTreeMap::new(), group))
    }

    /// The names of the metadata files in the table's folder.
    fn avro_files(&self) -> BTreeSet<String> {
        let mut folders = vec![self.env.dir.path().to_path_buf()];
        let mut found = BTreeSet::new();
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.extension().is_some_and(|e| e == "avro") {
                    found.insert(path.to_string_lossy().into_owned());
                }
            }
        }
        found
    }

    fn data_files(&self) -> usize {
        let entries = std::fs::read_dir(self.env.dir.path()).unwrap();
        let is_data = |p: std::path::PathBuf| p.extension().is_some_and(|e| e == "parquet");
        entries
            .filter(|e| is_data(e.as_ref().unwrap().path()))
            .count()
    }
}

fn catalog_error(reason: &str) -> KrishivError {
    KrishivError::from(KrishivCatalogFailure {
        catalog: "c".into(),
        relation_name: "db.t".into(),
        reason: reason.into(),
    })
}

fn mark(epoch: u64) -> (Option<String>, String) {
    (Some(epoch.to_string()), "20".into())
}

#[test]
fn files_staged_before_a_partition_column_was_widened_can_be_committed() {
    use iceberg::spec::{Literal, Manifest, NestedField, PrimitiveType, Schema, Struct, Type};

    let world = World::new();
    let sections = [world.files(3)];
    let field = |id, name: &str, of| NestedField::optional(id, name, Type::Primitive(of)).into();
    let widened = Schema::builder()
        .with_fields(vec![
            field(1, "id", PrimitiveType::Long),
            field(2, "x", PrimitiveType::Long),
            field(3, "name", PrimitiveType::String),
        ])
        .build()
        .unwrap();
    let builder = TableMetadataBuilder::new_from_metadata(world.catalog.now(), None);
    let after = builder
        .add_current_schema(widened)
        .unwrap()
        .build()
        .unwrap();
    *world.catalog.metadata.lock().unwrap() = after.metadata;

    let sink = world.sink("q");
    let table = world.table(&sink);
    let partitions = world.env.rt.block_on(async {
        let on = table.load().await.unwrap();
        table.append(&on, 3, &sections).await.unwrap();
        let metadata = world.catalog.now();
        let snapshot = metadata.current_snapshot().unwrap();
        let list = read_manifest_files(&world.io, snapshot.manifest_list(), 2, MAX).await;
        let mut partitions = Vec::new();
        for manifest in list.unwrap() {
            let input = world.io.new_input(&manifest.manifest_path).unwrap();
            let (entries, _) = Manifest::parse_avro(&input.read().await.unwrap())
                .unwrap()
                .into_parts();
            let files = entries.iter();
            partitions.extend(files.map(|e| e.data_file().partition().clone()));
        }
        partitions
    });
    let x = |x| Struct::from_iter([Some(Literal::long(x))]);
    assert_eq!(partitions, [x(1), x(2)]);
}

#[test]
fn a_new_table_and_an_own_head_need_one_light_load() {
    let world = World::new();
    let sink = world.sink("q");
    let table = world.table(&sink);
    let loaded = world.env.rt.block_on(table.load()).unwrap();
    assert_eq!(loaded.head(), None);
    assert_eq!(world.catalog.take_loads(), [false]);

    world.append("q", 4);
    let loaded = world.env.rt.block_on(table.load()).unwrap();
    let head = loaded.head().unwrap();
    assert_eq!(loaded.node(head).unwrap().mark, Some(4));
    assert_eq!(world.catalog.take_loads(), [false]);
}

#[test]
fn a_foreign_head_is_walked_back_to_the_newest_own_mark() {
    let world = World::new();
    for (query, epoch) in [("q", 1), ("q", 2), ("other", 7), ("other", 8)] {
        world.append(query, epoch);
    }
    let sink = world.sink("q");
    let loaded = world.env.rt.block_on(world.table(&sink).load()).unwrap();
    assert_eq!(world.catalog.take_loads(), [false, true]);

    let mut at = loaded.head();
    let mut marks = Vec::new();
    while let Some(node) = at.and_then(|id| loaded.node(id)) {
        marks.push(node.mark);
        at = node.parent;
    }
    // Another query's mark is no mark, and nothing behind the newest own one is kept.
    assert_eq!(marks, [None, None, Some(2)]);
    assert_eq!(loaded.metadata().snapshots().count(), 1);
}

#[test]
fn a_recreated_table_and_a_missing_branch_do_not_recover() {
    let world = World::new();
    world.append("q", 1);
    let sink = world.sink("q");
    let mut table = world.table(&sink);
    table.branch = "audit";
    let error = world.env.rt.block_on(table.load()).unwrap_err();
    assert!(
        matches!(&error, Failure::Lasting(e) if e.message().contains("no branch \"audit\"")),
        "{error:?}"
    );

    let mut table = world.table(&sink);
    table.uuid = "00000000-0000-0000-0000-000000000001";
    let error = world.env.rt.block_on(table.load()).unwrap_err();
    assert!(
        matches!(&error, Failure::Lasting(e) if e.message().contains("dropped and created again")),
        "{error:?}"
    );
}

#[test]
fn an_append_is_one_snapshot_with_the_sinks_marks() {
    let world = World::new();
    let sink = world.sink("q");
    let table = world.table(&sink);
    world.env.rt.block_on(async {
        let on = table.load().await.unwrap();
        let sections = [world.files(3), world.files(5)];
        let after = table.append(&on, 5, &sections).await.unwrap();
        assert_eq!(after.node(after.head().unwrap()).unwrap().mark, Some(5));

        // Without sections, only the mark goes in.
        let after = table.append(&after, 6, &[]).await.unwrap();
        assert_eq!(after.node(after.head().unwrap()).unwrap().mark, Some(6));
        assert_eq!(after.metadata().snapshots().count(), 1);
    });
    let metadata = world.catalog.now();
    assert_eq!(metadata.snapshots().count(), 2);
    let summary = &metadata
        .current_snapshot()
        .unwrap()
        .summary()
        .additional_properties;
    assert_eq!(summary[QUERY_ID_PROP], "q");
    assert_eq!(summary[SINK_ID_PROP], "s");
    assert_eq!(summary["total-records"], "40");
    assert_eq!(
        world.catalog.history(),
        [
            (Some("6".into()), "0".into()),
            (Some("5".into()), "40".into())
        ]
    );
}

#[test]
fn the_observer_hears_of_the_appends_that_landed() {
    let world = World::new();
    let seen = Seen::default();
    let sink = SinkContext {
        told: Some(Told {
            observer: &seen,
            table: "db.`a b`".into(),
        }),
        ..world.sink("q")
    };
    let table = world.table(&sink);
    let append = |mark, sections: &[Files<StagedFile>]| {
        world.env.rt.block_on(async {
            let on = table.load().await.unwrap();
            table.append(&on, mark, sections).await.is_ok()
        })
    };
    let newest = |sizes: &[u64]| SeenCommit {
        table: Some("db.`a b`".into()),
        uuid: world.uuid.clone(),
        snapshot: world.catalog.now().current_snapshot_id().unwrap(),
        sizes: sizes.to_vec(),
    };

    // A deferred group's files count with those of the newest.
    assert!(append(2, &[world.files(1), world.files(2)]));
    assert_eq!(seen.take(), [newest(&[4; 4])]);
    // Only the mark.
    assert!(append(3, &[]));
    assert!(seen.take().is_empty());
    // Refused, but an earlier copy of the request is in the table.
    world.catalog.script([Answer::Classed { applied: true }]);
    assert!(append(4, &[world.files(4)]));
    assert_eq!(seen.take(), [newest(&[4; 2])]);
    // Not in the table, or not known to be.
    for answer in [
        Answer::Conflict,
        Answer::Dropped,
        Answer::Applied,
        Answer::Classed { applied: false },
    ] {
        world.catalog.script([answer]);
        assert!(!append(5, &[world.files(5)]));
        assert!(seen.take().is_empty());
    }
}

#[test]
fn only_an_attempt_known_to_be_out_loses_its_metadata_files() {
    let world = World::new();
    world.append("q", 1);
    let before = world.avro_files();
    let sink = world.sink("q");
    let table = world.table(&sink);
    let sections = [world.files(2)];
    let attempt = |answer| {
        world.catalog.script([answer]);
        world.env.rt.block_on(async {
            let on = table.load().await.unwrap();
            table.append(&on, 2, &sections).await.unwrap_err()
        })
    };

    let refused = attempt(Answer::Refused(catalog_error("HTTP 403 (Forbidden)")));
    assert!(matches!(
        refused,
        Refused::Failed(Failure::Passing { denied: true, .. })
    ));
    assert_eq!(world.avro_files(), before);

    // A conflict may be the answer to the second copy of a request that committed.
    assert!(matches!(attempt(Answer::Conflict), Refused::Conflict(_)));
    // The manifest and the manifest list.
    assert_eq!(world.avro_files().len(), before.len() + 2);
    assert!(matches!(attempt(Answer::Dropped), Refused::Unknown(_)));
    assert_eq!(world.avro_files().len(), before.len() + 4);
    assert_eq!(world.data_files(), 4);
}

#[test]
fn a_refusal_with_a_class_is_final_after_one_look() {
    let world = World::new();
    world.append("q", 1);
    let before = world.avro_files().len();
    let sink = world.sink("q");
    let table = world.table(&sink);
    let sections = [world.files(2)];
    let attempt = |mark, applied| {
        world.catalog.script([Answer::Classed { applied }]);
        world.env.rt.block_on(async {
            let on = table.load().await.unwrap();
            world.catalog.take_loads();
            table.append(&on, mark, &sections).await
        })
    };
    let undecided = |answer: Result<Loaded, Refused<KrishivError>>| match answer {
        Err(Refused::Failed(Failure::Undecided(e))) => {
            assert!(e.to_string().contains("LOCATION_REFUSED"), "{e}");
        }
        Err(_) => panic!("another failure"),
        Ok(_) => panic!("committed"),
    };

    // Not in the table: its metadata files go, the rows' files stay.
    undecided(attempt(2, false));
    assert_eq!(world.catalog.take_loads(), [true]);
    assert_eq!(world.avro_files().len(), before);
    assert_eq!(world.data_files(), 4);
    assert_eq!(world.catalog.history().len(), 1);

    // An earlier copy of the request is in the table.
    assert!(attempt(3, true).is_ok());
    assert_eq!(world.catalog.history()[0].0.as_deref(), Some("3"));
    assert_eq!(world.avro_files().len(), before + 2);

    // Nobody knows: everything stays.
    world.catalog.cut.store(true, Ordering::SeqCst);
    undecided(attempt(4, false));
    assert_eq!(world.avro_files().len(), before + 4);
}

#[test]
fn errors_are_sorted_by_what_can_recover() {
    let kind = |error| match failure(error) {
        Failure::Passing { denied, .. } => Some(denied),
        Failure::Lasting(_) => None,
        Failure::Undecided(e) => panic!("{e}"),
    };
    for reason in NO_SUCH_TABLE {
        assert_eq!(kind(catalog_error(reason)), None, "{reason}");
    }
    let refused = "the catalog refused the request with HTTP";
    for (status, denied) in [
        (401, true),
        (403, true),
        (404, false),
        (429, false),
        (503, false),
    ] {
        let error = catalog_error(&format!("{refused} {status} (x)"));
        assert_eq!(kind(error), Some(denied), "{status}");
    }
    assert_eq!(kind(internal("anything".into())), Some(false));

    let storage = RecordsError::Storage(internal("x".into()));
    let passing = |f| matches!(f, Failure::Passing { denied: false, .. });
    assert!(passing(records_failure(storage)));
    let taken = || RecordsError::Taken("x".into());
    assert!(matches!(records_failure(taken()), Failure::Undecided(_)));
    // The same when other tables hold the error too.
    let shared = Arc::new(taken());
    assert!(matches!(
        shared_failure(Arc::clone(&shared)),
        Failure::Undecided(_)
    ));
    let shared = Arc::new(RecordsError::Storage(internal("x".into())));
    assert!(passing(shared_failure(Arc::clone(&shared))));
}

#[test]
fn a_missing_staged_file_is_reported_with_its_epoch() {
    let world = World::new();
    let sink = world.sink("q");
    let table = world.table(&sink);
    let (old, new) = (world.files(3), world.files(4));
    let check = || world.env.rt.block_on(table.check_files(&[&new, &old]));
    assert!(check().is_ok());

    for name in ["e4-1.parquet", "e3-2.parquet"] {
        std::fs::remove_file(world.env.dir.path().join(name)).unwrap();
    }
    let Err(Failure::Undecided(error)) = check() else {
        panic!("a missing file must stop the query");
    };
    let expected = KrishivError::from(KrishivStreamStagedFileMissing {
        epoch: "3".into(),
        table: "db.t".into(),
        count: "2".into(),
        path: world.env.at("e3-2.parquet"),
    });
    assert_eq!(error.message(), expected.message());
}

#[test]
fn the_tables_retry_properties_limit_the_waits() {
    let world = World::new();
    let sink = world.sink("q");
    let table = world.table(&sink);
    world.env.rt.block_on(async {
        let on = table.load().await.unwrap();
        // `commit.retry.num-retries` is 4 unless the table says otherwise.
        for attempt in 1..=4 {
            assert!(table.wait(&on, attempt).await, "{attempt}");
        }
        assert!(!table.wait(&on, 5).await);
    });
    assert_eq!(world.clock.waits.lock().unwrap().len(), 4);
}

#[test]
fn a_lost_mark_names_the_table_and_the_groups() {
    let world = World::new();
    let sink = world.sink("q");
    let error = world.table(&sink).lost_mark(&BTreeSet::from([4, 9]));
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_COMMIT_MARK_LOST"
    );
    assert_eq!(error.sql_state(), Some("55000"));
    assert!(error.message().contains("db.t"), "{error}");
    assert!(error.message().contains("4, 9"), "{error}");
}

#[test]
fn a_lost_answer_commits_the_rows_once() {
    for landed in [true, false] {
        let world = World::new();
        let mut state = TableState::default();
        world.commit(&mut state, 1, true).unwrap();
        world.catalog.script([if landed {
            Answer::Applied
        } else {
            Answer::Dropped
        }]);
        world.commit(&mut state, 2, true).unwrap();
        world.commit(&mut state, 3, true).unwrap();
        assert_eq!(
            world.catalog.history(),
            [mark(3), mark(2), mark(1)],
            "landed: {landed}"
        );
    }
}

#[test]
fn a_replay_after_a_restart_adds_nothing() {
    let world = World::new();
    world.commit(&mut TableState::default(), 1, true).unwrap();
    // Another writer commits in between, so the mark is not at the head.
    world.append("other", 1);
    world.commit(&mut TableState::default(), 1, false).unwrap();
    assert_eq!(world.catalog.history(), [mark(1), mark(1)]);
}

fn fence(query_id: &str, token: Option<u64>, generation: u64) -> SinkFence {
    let mark = SinkMark::new(query_id, "s").unwrap();
    SinkFence::new(mark, Some("pipe"), token, generation).unwrap()
}

/// Commits `epoch` through the commit loop, as the start with this token and generation.
fn commit_fenced(
    world: &World,
    state: &mut TableState<Loaded>,
    query_id: &str,
    (token, generation): (Option<u64>, u64),
    epoch: u64,
) -> Result<Vec<u64>, Failure<KrishivError>> {
    let fence = fence(query_id, token, generation);
    let sink = SinkContext {
        fence: Some(&fence),
        ..world.sink(query_id)
    };
    let table = world.table(&sink);
    let order = Order {
        uuid: &world.uuid,
        branch: "main",
        floor: None,
        fresh: true,
        on_lost: OnLost::Fail,
    };
    let group = Some((epoch, vec![world.files(epoch)]));
    let commit = commit_table(&table, state, order, BTreeMap::new(), group);
    world.env.rt.block_on(commit)
}

fn refused_with(result: Result<Vec<u64>, Failure<KrishivError>>) -> ErrorClass {
    match result {
        // Never deferred: only the operator can say which run is the right one.
        Err(Failure::Undecided(error)) => error.error_class(),
        other => panic!("{other:?}"),
    }
}

const QUERY: &str = "7d0a0f0e-3c1b-4a57-9b0e-2f5b8f3f6a01";
const REFRESHED: &str = "7d0a0f0e-3c1b-4a57-9b0e-2f5b8f3f6a02";

#[test]
fn a_replaced_run_is_refused_at_its_next_commit() {
    let world = World::new();
    let mut old = TableState::default();
    commit_fenced(&world, &mut old, QUERY, (Some(5), 1), 1).unwrap();
    // A full refresh: a new query id in the same scope, with the next token.
    let mut new = TableState::default();
    commit_fenced(&world, &mut new, REFRESHED, (Some(6), 1), 1).unwrap();

    // The old run's kept state is behind the table: its request conflicts, and the load after
    // that shows the token.
    let result = commit_fenced(&world, &mut old, QUERY, (Some(5), 1), 2);
    assert_eq!(
        refused_with(result),
        ErrorClass::KrishivSinkWriterFencedLowerToken
    );
    // A group that has landed is refused too: a replaced run must stop, not go on.
    let result = commit_fenced(&world, &mut TableState::default(), QUERY, (Some(5), 1), 1);
    assert_eq!(
        refused_with(result),
        ErrorClass::KrishivSinkWriterFencedLowerToken
    );
    let result = commit_fenced(&world, &mut TableState::default(), QUERY, (None, 1), 2);
    assert_eq!(
        refused_with(result),
        ErrorClass::KrishivSinkWriterFencedTokenRequired
    );
    assert_eq!(world.catalog.history(), [mark(1), mark(1)]);

    // The new run goes on; its record is in the table and in the snapshot.
    commit_fenced(&world, &mut new, REFRESHED, (Some(6), 1), 2).unwrap();
    let metadata = world.catalog.now();
    let text = format!("v1:6/{REFRESHED}/1");
    assert_eq!(metadata.properties()["krishiv.writer-token.pipe.s"], text);
    let summary = metadata.current_snapshot().unwrap().summary();
    assert_eq!(
        summary.additional_properties[SINK_FENCE],
        format!("v1:pipe/6/{REFRESHED}/1")
    );
}

#[test]
fn an_earlier_start_of_the_query_is_refused_at_an_equal_token() {
    let world = World::new();
    for token in [None, Some(5)] {
        let mut old = TableState::default();
        let epoch = token.unwrap_or(1);
        commit_fenced(&world, &mut old, QUERY, (token, 1), epoch).unwrap();
        commit_fenced(
            &world,
            &mut TableState::default(),
            QUERY,
            (token, 2),
            epoch + 1,
        )
        .unwrap();
        let result = commit_fenced(&world, &mut old, QUERY, (token, 1), epoch + 2);
        assert_eq!(
            refused_with(result),
            ErrorClass::KrishivSinkWriterFencedReplaced,
            "{token:?}"
        );
    }
}

#[test]
fn a_conflict_is_retried_on_the_new_head() {
    let world = World::new();
    let mut state = TableState::default();
    world.commit(&mut state, 1, true).unwrap();
    // The kept state is now behind the table, so the first request conflicts.
    world.append("other", 9);
    world.commit(&mut state, 2, true).unwrap();
    assert_eq!(world.catalog.history(), [mark(2), mark(9), mark(1)]);
    assert_eq!(world.clock.waits.lock().unwrap().len(), 1);
}

/// A compaction that holds the turn from its load to its answer would else lose every attempt.
#[test]
fn a_request_waits_for_the_turn_at_its_table() {
    let world = World::new();
    let waits = || std::mem::take(&mut *world.clock.waits.lock().unwrap());
    let take = |uuid: &str| {
        let turn = commit_turn::turn(uuid, &world.clock);
        world.env.rt.block_on(turn).unwrap()
    };
    let other = take("another table");
    world.append("q", 1);
    assert!(waits().is_empty());
    drop(other);

    // The waits of this clock end at once, so the request then goes on without the turn.
    let held = take(&world.uuid);
    world.append("q", 2);
    assert_eq!(waits().len(), 1);
    drop(held);

    world.append("q", 3);
    assert!(waits().is_empty());
    assert_eq!(world.catalog.history(), [mark(3), mark(2), mark(1)]);
}

#[test]
fn a_catalog_that_never_answers_ends_as_passing() {
    let world = World::new();
    world.catalog.script((0..5).map(|_| Answer::Dropped));
    let result = world.commit(&mut TableState::default(), 1, true);
    assert!(
        matches!(result, Err(Failure::Passing { denied: false, .. })),
        "{result:?}"
    );
    assert!(world.catalog.answers.lock().unwrap().is_empty());
    assert!(world.catalog.history().is_empty());
}

#[test]
fn nothing_is_sent_without_an_intent() {
    let mut world = World::new();
    let store = Memory::default();
    store.broken.store(true, Ordering::SeqCst);
    world.intents = IntentWriter::new(store, 1);
    let result = world.commit(&mut TableState::default(), 1, true);
    assert!(matches!(result, Err(Failure::Passing { .. })), "{result:?}");
    assert!(world.catalog.history().is_empty());
}

#[test]
fn a_denied_delegation_counts_as_denied() {
    let error = KrishivError::from(KrishivCatalogDelegationUnavailable {
        catalog: "c".into(),
        reason: "no token".into(),
    });
    assert!(matches!(
        failure(error),
        Failure::Passing { denied: true, .. }
    ));
}
