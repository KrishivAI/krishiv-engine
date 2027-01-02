// SPDX-License-Identifier: Apache-2.0
//! The committing half of the sink: a group's prepared transactions to one commit per table.
//!
//! [`Committer`] is what the coordinator holds for one sink id. [`Committer::commit`] sorts the
//! transactions' sections by table and hands them to [`SinkTables`], after it took over what
//! earlier runs deferred and their intents. [`Committer::recover`] deletes the data files that dead
//! generations of this checkpoint root left. [`OwnTable`] is a table that is opened by its name
//! when its commit first needs it: a sink with thousands of tables opens those with rows only, and
//! a table that is gone fails alone.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::stream::{self, StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{SinkCommitObserver, SinkFence};
use krishiv_stream::sink::{
    LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
};
use tokio::sync::OnceCell;

use super::super::commit::{CommitClock, CommitContext, CommitTable};
use super::super::sink::internal;
use super::super::storage::{Registered, warn_left};
use super::attempt::{OnLost, Refused, Table};
use super::catalog::read_only;
use super::clean::{Bounds, Folder, orphans, plan_intents};
use super::defer::Files;
use super::group::{Failure, Rules, commit_group};
use super::intent::{IntentId, TableIntent};
use super::intent_writer::IntentWriter;
use super::prepared::{Section, sections};
use super::records::{PARALLEL, Records, RecordsError};
use super::retry::Retrier;
use super::route::{Target, name_parts};
use super::staged::StagedFile;
use super::table::{ClosedGroups, Loaded, SinkContext, SinkTable, Told, failure, shared_failure};
use super::tables::{Due, SinkTables, Waiting, table_failed};
use crate::sink_tables::{NamedTable, SinkTables as Catalog};

type Result<T> = std::result::Result<T, KrishivError>;

/// What all tables of the sink use.
struct Shared {
    catalog: Arc<dyn Catalog>,
    closed: Arc<dyn ClosedGroups>,
    clock: Arc<dyn CommitClock>,
    intents: IntentWriter<Records>,
    query_id: String,
    sink_id: String,
    observer: Option<Arc<dyn SinkCommitObserver>>,
    fence: Option<SinkFence>,
}

/// The parts of an opened table that a commit uses.
struct Opened {
    io: FileIO,
    registered: Registered,
    committer: Arc<dyn CommitTable>,
    max_metadata_bytes: u64,
}

/// A table of the sink, opened at its first use.
pub(crate) struct OwnTable {
    shared: Arc<Shared>,
    target: Target,
    uuid: String,
    branch: String,
    opened: OnceCell<Opened>,
}

impl OwnTable {
    async fn opened(&self) -> std::result::Result<&Opened, Failure<KrishivError>> {
        self.opened.get_or_try_init(|| self.open()).await
    }

    async fn open(&self) -> std::result::Result<Opened, Failure<KrishivError>> {
        let Target { namespace, table } = &self.target;
        let gone = |reason| Failure::Lasting(table_failed(&quoted(&self.target), reason));
        let found = self.shared.catalog.open(namespace, table).await;
        let table = match found.map_err(failure)? {
            NamedTable::Table(table) => table,
            NamedTable::View => return Err(gone("a view has its name now")),
            NamedTable::Missing => return Err(gone("it was dropped or renamed")),
        };
        if table.table.metadata_ref().uuid().to_string() != self.uuid {
            return Err(gone("it was dropped and created again"));
        }
        let Some(committer) = table.committer.clone() else {
            return Err(Failure::Lasting(read_only(&self.target)));
        };
        Ok(Opened {
            io: table.table.file_io().clone(),
            registered: table.registered.clone(),
            committer,
            max_metadata_bytes: table.max_metadata_bytes,
        })
    }

    fn context<'a>(&'a self, opened: &'a Opened) -> SinkContext<'a, Records> {
        let shared = &*self.shared;
        SinkContext {
            commit: CommitContext {
                io: &opened.io,
                clock: shared.clock.as_ref(),
                max_metadata_bytes: opened.max_metadata_bytes,
            },
            io: &opened.registered.io,
            paths: opened.registered.paths.as_ref(),
            closed: shared.closed.as_ref(),
            intents: &shared.intents,
            query_id: &shared.query_id,
            sink_id: &shared.sink_id,
            fence: shared.fence.as_ref(),
            told: shared.observer.as_deref().map(|observer| Told {
                observer,
                table: quoted(&self.target),
            }),
        }
    }

    fn table<'a>(
        &'a self,
        sink: &'a SinkContext<'a, Records>,
        opened: &'a Opened,
    ) -> SinkTable<'a, Records> {
        SinkTable {
            sink,
            catalog: opened.committer.as_ref(),
            uuid: &self.uuid,
            branch: &self.branch,
        }
    }
}

impl Table for OwnTable {
    type File = StagedFile;
    type Loaded = Loaded;
    type Error = KrishivError;

    async fn load(&self) -> std::result::Result<Loaded, Failure<KrishivError>> {
        let opened = self.opened().await?;
        let sink = self.context(opened);
        self.table(&sink, opened).load().await
    }

    async fn closed(&self, group: u64) -> std::result::Result<bool, Failure<KrishivError>> {
        self.shared.closed.closed(group).await.map_err(failure)
    }

    async fn check_files(
        &self,
        sections: &[&Files<StagedFile>],
    ) -> std::result::Result<(), Failure<KrishivError>> {
        let opened = self.opened().await?;
        let sink = self.context(opened);
        self.table(&sink, opened).check_files(sections).await
    }

    async fn write_intent(
        &self,
        group: u64,
        intent: TableIntent,
    ) -> std::result::Result<IntentId, Failure<KrishivError>> {
        let written = self.shared.intents.write(group, intent).await;
        written.map_err(shared_failure)
    }

    async fn append(
        &self,
        on: &Loaded,
        mark: u64,
        sections: &[Files<StagedFile>],
    ) -> std::result::Result<Loaded, Refused<KrishivError>> {
        let opened = self.opened().await.map_err(Refused::Failed)?;
        let sink = self.context(opened);
        self.table(&sink, opened).append(on, mark, sections).await
    }

    async fn wait(&self, on: &Loaded, attempts: u32) -> bool {
        let Ok(opened) = self.opened().await else {
            return false;
        };
        let sink = self.context(opened);
        self.table(&sink, opened).wait(on, attempts).await
    }

    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> KrishivError {
        super::table::lost_mark(
            quoted(&self.target),
            &self.shared.query_id,
            &self.shared.sink_id,
            epochs,
        )
    }

    async fn number_above(&self, n: u64) {
        self.shared.intents.above(n).await;
    }
}

/// What a [`Committer`] is made of.
pub(crate) struct Parts {
    /// The catalog of the sink's tables.
    pub(crate) catalog: Arc<dyn Catalog>,
    /// Says which groups have their marker.
    pub(crate) closed: Arc<dyn ClosedGroups>,
    /// The clock of waits and deferrals.
    pub(crate) clock: Arc<dyn CommitClock>,
    /// The sink's folder below the checkpoint root.
    pub(crate) records: Records,
    /// The query, as the marks in the tables have it.
    pub(crate) query_id: String,
    /// The sink, as the marks in the tables have it.
    pub(crate) sink_id: String,
    /// The coordinator's generation.
    pub(crate) generation: u32,
    /// The rules of the sink's commits.
    pub(crate) rules: Rules,
    /// The option `onLostCommitMark`.
    pub(crate) on_lost: OnLost,
    /// How long a table may stay deferred.
    pub(crate) max_age: Duration,
    /// Told about each commit to a table's main branch.
    pub(crate) observer: Option<Arc<dyn SinkCommitObserver>>,
    /// What every commit checks and records, so that an older run cannot write any more. `None`
    /// checks nothing.
    pub(crate) fence: Option<SinkFence>,
}

/// The committing half of one sink id in one generation.
pub(crate) struct Committer {
    shared: Arc<Shared>,
    records: Records,
    tables: SinkTables<'static, OwnTable, Records>,
    generation: u32,
    rules: Rules,
    on_lost: OnLost,
    /// Set once the records of earlier runs were taken over.
    restored: OnceCell<()>,
    /// The floor of the intents, if it proves anything.
    floor: Mutex<Option<u64>>,
}

impl Committer {
    /// Reads nothing yet.
    pub(crate) fn new(parts: Parts) -> Self {
        let generation = u64::from(parts.generation);
        Self {
            shared: Arc::new(Shared {
                catalog: parts.catalog,
                closed: parts.closed,
                clock: Arc::clone(&parts.clock),
                intents: IntentWriter::new(parts.records.clone(), generation),
                query_id: parts.query_id,
                sink_id: parts.sink_id,
                observer: parts.observer,
                fence: parts.fence,
            }),
            tables: SinkTables::shared(parts.records.clone(), parts.clock, parts.max_age),
            records: parts.records,
            generation: parts.generation,
            rules: parts.rules,
            on_lost: parts.on_lost,
            restored: OnceCell::new(),
            floor: Mutex::new(None),
        }
    }

    /// Says that no group was ever committed. Only for a start where no retained manifest has an
    /// entry for this sink: with a deleted `intents/` folder it would commit every group again.
    pub(crate) async fn first_start(&self) -> Result<()> {
        let written = self
            .records
            .write_floor(0, u64::from(self.generation))
            .await;
        written.map_err(failed)
    }

    /// The deferred tables, the one that waits longest first.
    pub(crate) fn waiting(&self) -> Vec<Waiting> {
        self.tables.waiting()
    }

    /// Takes over the records of earlier runs, once.
    pub(crate) async fn restore(&self) -> Result<()> {
        let restored = self.restored.get_or_try_init(|| async {
            let deferred = self
                .records
                .deferred::<StagedFile>()
                .await
                .map_err(failed)?;
            let intents = self.records.intents().await.map_err(failed)?;
            self.set_floor(intents.proven_floor());
            self.tables.restore(deferred, intents).await;
            Ok(())
        });
        restored.await.copied()
    }

    /// Commits the group `key.c`. It fails when one table failed for good; the others are then
    /// committed or deferred, and the same call finds that out from their marks.
    pub(crate) async fn commit(
        &self,
        key: &StreamCommit,
        txns: &[PreparedTxn],
    ) -> Result<StreamCommitOutcome> {
        self.restore().await?;
        let floor = self.floor();
        let mut group = BTreeMap::<(String, String), Due<OwnTable>>::new();
        for section in self.sections(txns).await? {
            // Two names can be one table: a catalog may fold case.
            let id = (section.uuid.clone(), section.branch.clone());
            let due = group.entry(id).or_insert_with(|| {
                let target = Target {
                    namespace: section.namespace,
                    table: section.table,
                };
                Due {
                    group: Some((key.c.0, Vec::new())),
                    floor,
                    fresh: !key.recovered,
                    ..self.due(target, section.uuid, section.branch)
                }
            });
            if let Some((_, files)) = &mut due.group {
                files.push(section.files);
            }
        }
        let group: Vec<_> = group.into_values().collect();
        let report = commit_group(&self.tables, &group, self.rules).await;
        match report.failed.into_iter().next() {
            Some((_, error)) => Err(error),
            None => Ok(StreamCommitOutcome::Committed),
        }
    }

    /// A retry of a deferred table.
    fn retry(&self, waiting: &Waiting) -> Due<OwnTable> {
        // `Due::name` wrote the name. One that does not parse is a table that is not found.
        let mut namespace = name_parts(&waiting.table).unwrap_or_default();
        let table = namespace.pop().unwrap_or_else(|| waiting.table.clone());
        let target = Target { namespace, table };
        Due {
            floor: self.floor(),
            ..self.due(target, waiting.uuid.clone(), waiting.branch.clone())
        }
    }

    /// The retries of the deferred tables.
    pub(crate) fn retrier(
        &self,
    ) -> Retrier<'_, OwnTable, Records, impl Fn(&Waiting) -> Due<OwnTable> + Send + Sync + '_> {
        Retrier {
            tables: &self.tables,
            open: |waiting: &Waiting| self.retry(waiting),
            rules: self.rules,
            clock: self.shared.clock.as_ref(),
        }
    }

    /// Whether the marks it writes are of this query and sink.
    pub(crate) fn is_of(&self, query_id: &str, sink_id: &str) -> bool {
        self.shared.query_id == query_id && self.shared.sink_id == sink_id
    }

    /// Deletes intents that nothing needs any more. The marker of `committed` exists, and no
    /// retained manifest is of an epoch below `oldest_manifest`.
    pub(crate) async fn clean_intents(&self, oldest_manifest: u64, committed: u64) -> Result<()> {
        self.restore().await?;
        let intents = self.records.intents().await.map_err(failed)?;
        let deferred = self.waiting().into_iter().map(|w| w.uuid).collect();
        let plan = plan_intents(
            &intents.records,
            oldest_manifest,
            &deferred,
            intents.floor,
            committed,
        );
        let generation = u64::from(self.generation);
        let cleaned = self.records.clean_intents(&intents, &plan, generation);
        cleaned.await.map_err(failed)?;
        if plan.floor.is_some() {
            let intents = self.records.intents().await.map_err(failed)?;
            self.set_floor(intents.proven_floor());
        }
        Ok(())
    }

    /// Deletes the data files that older generations of this checkpoint root left and that no
    /// transaction or deferred record names. It gives those of other roots, which stay. A table
    /// that cannot be cleaned now is tried again by the next generation.
    pub(crate) async fn recover(&self, cleanup: StagedCleanup<'_>) -> Result<LeftStaged> {
        let generation = u64::from(cleanup.generation);
        let touched = self.records.touched_before(generation).await;
        let touched = touched.map_err(failed)?.records;
        if touched.is_empty() {
            return Ok(LeftStaged::default());
        }
        let mut keep = HashMap::<String, Vec<String>>::new();
        for section in self.sections(cleanup.keep).await? {
            let files = section.files.files.iter().map(|f| f.location().to_owned());
            keep.entry(section.uuid).or_default().extend(files);
        }
        // From storage: the coordinator's list may be of before a commit.
        let deferred = self
            .records
            .deferred::<StagedFile>()
            .await
            .map_err(failed)?;
        for (uuid, records) in deferred {
            let sections = records.into_values().flat_map(|record| record.sections);
            let files = sections.flat_map(|s| s.files);
            let files = files.map(|f| f.location().to_owned());
            keep.entry(uuid).or_default().extend(files);
        }
        let bounds = Bounds {
            generation,
            committed_through: cleanup.committed_through.map(|e| e.0),
            floor: cleanup.floor.map(|(g, e)| (u64::from(g), e.0)),
        };

        let folders: BTreeSet<Folder> = touched
            .values()
            .flat_map(|record| record.folders.iter().cloned())
            .collect();
        let mut work = Vec::new();
        for folder in folders {
            let keep = keep.get(&folder.uuid).map_or(&[][..], Vec::as_slice);
            work.push(async move {
                let cleaned = self.clean_folder(&folder, bounds, keep, cleanup).await;
                (folder, cleaned)
            });
        }
        let mut work = stream::iter(work).buffer_unordered(self.rules.parallel.max(1));
        let mut left = LeftStaged::default();
        let mut clean = BTreeSet::new();
        while let Some((folder, cleaned)) = work.next().await {
            match cleaned {
                Ok(Cleaned { done, foreign }) => {
                    left.files = left.files.saturating_add(foreign.files);
                    left.bytes = left.bytes.saturating_add(foreign.bytes);
                    if done {
                        clean.insert(folder);
                    }
                }
                Err(error) => tracing::warn!(
                    table = folder.table,
                    %error,
                    "the files of an earlier run could not be looked for; the next start tries again"
                ),
            }
        }
        let done: Vec<_> = touched
            .iter()
            .filter(|(_, record)| record.is_done(&clean))
            .map(|(id, _)| *id)
            .collect();
        self.records.delete_touched(&done).await.map_err(failed)?;
        Ok(left)
    }

    async fn clean_folder(
        &self,
        folder: &Folder,
        bounds: Bounds,
        keep: &[String],
        cleanup: StagedCleanup<'_>,
    ) -> Result<Cleaned> {
        let Some(storage) = self
            .storage(&folder.namespace, &folder.table, &folder.uuid)
            .await?
        else {
            // The table is gone, and its files are its catalog's to delete.
            return Ok(Cleaned {
                done: true,
                foreign: LeftStaged::default(),
            });
        };
        let mut kept = HashSet::new();
        for url in keep {
            kept.insert(storage.paths.locate(url)?.path.to_string());
        }
        let at = storage.paths.locate(&folder.prefix)?;
        let listed = storage.io.list(&at.store, &at.path).await?;
        let sizes: HashMap<&str, u64> = listed
            .iter()
            .map(|file| (file.location.as_ref(), file.size))
            .collect();
        let prefix = format!("{}/", at.path);
        let names = listed.iter().map(|file| file.location.as_ref());
        let found = orphans(bounds, &prefix, names, &kept, cleanup.writers);

        let own: HashSet<&str> = found.own.into_iter().collect();
        let mut deletes = Vec::new();
        for file in listed.iter().filter(|f| own.contains(f.location.as_ref())) {
            let io = &storage.io;
            let store = &at.store;
            deletes.push(async move {
                let deleted = io.delete(store, &file.location).await;
                deleted_or_warn(file.location.as_ref(), deleted)
            });
        }
        let deleted: Vec<bool> = stream::iter(deletes)
            .buffer_unordered(PARALLEL)
            .collect()
            .await;
        let mut foreign = LeftStaged::default();
        for name in &found.foreign {
            foreign.files = foreign.files.saturating_add(1);
            let bytes = sizes.get(name).copied().unwrap_or(0);
            foreign.bytes = foreign.bytes.saturating_add(bytes);
        }
        Ok(Cleaned {
            done: found.foreign.is_empty() && deleted.into_iter().all(|deleted| deleted),
            foreign,
        })
    }

    /// Deletes the data files of transactions that will never be committed. A file that stays is
    /// logged; the next generation's [`Committer::recover`] finds it.
    pub(crate) async fn abort(&self, txns: &[PreparedTxn]) -> Result<()> {
        let mut tables = BTreeMap::<String, (Target, Vec<String>)>::new();
        for section in self.sections(txns).await? {
            let target = Target {
                namespace: section.namespace,
                table: section.table,
            };
            let (_, files) = tables
                .entry(section.uuid)
                .or_insert_with(|| (target, Vec::new()));
            let names = section.files.files.iter().map(|f| f.location().to_owned());
            files.extend(names);
        }
        let mut work = Vec::new();
        for (uuid, (target, files)) in &tables {
            work.push(async move {
                if let Err(error) = self.delete_files(target, uuid, files).await {
                    tracing::warn!(
                        table = %quoted(target),
                        %error,
                        "the files of a declined checkpoint stay until the next start"
                    );
                }
            });
        }
        let work = stream::iter(work).buffer_unordered(self.rules.parallel.max(1));
        work.collect::<()>().await;
        Ok(())
    }

    async fn delete_files(&self, target: &Target, uuid: &str, files: &[String]) -> Result<()> {
        let opened = self.storage(&target.namespace, &target.table, uuid).await?;
        let Some(storage) = &opened else {
            return Ok(());
        };
        let mut deletes = Vec::new();
        for url in files {
            deletes.push(async move {
                let deleted = match storage.paths.locate(url) {
                    Ok(at) => storage.io.delete(&at.store, &at.path).await,
                    Err(error) => Err(error),
                };
                deleted_or_warn(url, deleted);
            });
        }
        let deletes = stream::iter(deletes).buffer_unordered(PARALLEL);
        deletes.collect::<()>().await;
        Ok(())
    }

    /// The storage of the table with this name, or `None` when the name is no table any more or
    /// another one.
    async fn storage(
        &self,
        namespace: &[String],
        table: &str,
        uuid: &str,
    ) -> Result<Option<Registered>> {
        Ok(match self.shared.catalog.open(namespace, table).await? {
            NamedTable::Table(table) => (table.table.metadata_ref().uuid().to_string() == uuid)
                .then(|| table.registered.clone()),
            NamedTable::View | NamedTable::Missing => None,
        })
    }

    async fn sections(&self, txns: &[PreparedTxn]) -> Result<Vec<Section>> {
        let reads: Vec<_> = txns
            .iter()
            .map(|txn| sections(&self.records, txn))
            .collect();
        let read: Vec<Vec<Section>> = stream::iter(reads).buffered(PARALLEL).try_collect().await?;
        Ok(read.into_iter().flatten().collect())
    }

    /// A retry's work.
    fn due(&self, target: Target, uuid: String, branch: String) -> Due<OwnTable> {
        Due {
            name: quoted(&target),
            table: OwnTable {
                shared: Arc::clone(&self.shared),
                target,
                uuid: uuid.clone(),
                branch: branch.clone(),
                opened: OnceCell::new(),
            },
            uuid,
            branch,
            group: None,
            floor: None,
            fresh: false,
            on_lost: self.on_lost,
        }
    }

    fn floor(&self) -> Option<u64> {
        *self.floor.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_floor(&self, floor: Option<u64>) {
        *self.floor.lock().unwrap_or_else(PoisonError::into_inner) = floor;
    }
}

/// What became of one folder.
struct Cleaned {
    /// Whether nothing is left in it for a later generation to look at.
    done: bool,
    foreign: LeftStaged,
}

/// Whether the file is gone.
fn deleted_or_warn(path: &str, deleted: Result<()>) -> bool {
    match deleted {
        Ok(()) => true,
        Err(error) if error.error_class() == ErrorClass::FailedReadFileFileNotExist => true,
        Err(error) => {
            warn_left(path, &error);
            false
        }
    }
}

/// The name so that [`name_parts`] reads the same parts back: deferred records keep only this text.
fn quoted(name: &Target) -> String {
    let plain = |part: &str| {
        let mut chars = part.chars();
        !part.is_empty() && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    let mut parts = Vec::new();
    for part in name.namespace.iter().chain([&name.table]) {
        parts.push(if plain(part) {
            part.clone()
        } else {
            format!("`{}`", part.replace('`', "``"))
        });
    }
    parts.join(".")
}

fn failed(error: RecordsError) -> KrishivError {
    match error {
        RecordsError::Storage(error) => error,
        other => internal(format!("the records of a dynamic Iceberg sink: {other}")),
    }
}

#[cfg(test)]
pub(crate) mod tests;
