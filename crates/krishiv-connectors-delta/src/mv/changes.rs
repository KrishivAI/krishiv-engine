// SPDX-License-Identifier: Apache-2.0
//! [`DeltaChanges`]: what a Delta table changed between two versions, for the refresh of a view over it
//! (krishiv-exec's [`ChangeSource`]).
//!
//! # Units
//! With no first version the units are the live files of the last one. Otherwise the commits after the first
//! version are walked in log order, and a commit is read in the cheapest way that gives its rows:
//! - one that changes no data (a compaction, a property) gives nothing;
//! - one that only adds rows gives its added files, each row an insertion. It needs no change data feed;
//! - one that removes rows is read from the change data feed, neighbouring commits as one range. Without the
//!   feed the read fails with `DELTA_MISSING_CHANGE_DATA`; it never returns fewer changes.
//!
//! An added file is read as its commit wrote it: a deletion vector a later commit put on it is that commit's
//! change, read from the feed. The file is found through the table at the last version when no later commit of
//! the range names it, and through the table at its own commit otherwise.
//!
//! A commit that gives a read column another place in the files (its column was renamed or dropped, and the name given
//! to another) changes what every row shows and lists no row. The read fails with `DELTA_MISSING_CHANGE_DATA`, also
//! when a later commit undoes it: the files in between are read by the names of their own commits.
//!
//! How many rows a range changed is told from the log alone ([`ChangeSource::change_counts`], `counts.rs`).
//!
//! Whether a range can be applied at all (another table, a changed schema, a missing commit) is the
//! refresh's to decide before it reads; here each is an error.

mod counts;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{DeltaLogFileNotFound, InternalError, KrishivError};
use krishiv_exec::ScanPushdowns;
use krishiv_exec::change_source::{ChangeCounts, ChangeReader, ChangeSource, ChangeUnit};
use krishiv_io::{ColumnPath, project_batch};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_plan::TableVersion;
use krishiv_types::batch::Batch;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::cdf::{ChangeBatches, ChangeFeed, ChangeRange, missing};
use crate::commit::column_mapping::walk;
use crate::commit::winner::{WinningCommit, read_one};
use crate::engine::DeltaEngine;
use crate::engine::relabel::relabel;
use crate::table::scan::UnitReader;
use crate::table::{DeltaScanSource, DeltaTable, ScanUnit, hadoop_path};

/// The version of [`Unit`]'s form.
const UNIT_VERSION: u16 = 1;

/// The tables kept open at other versions: each holds its file listing.
const OPEN_TABLES: usize = 4;

/// The changes of one Delta table, some of its columns (see the module docs).
#[derive(Debug)]
pub struct DeltaChanges {
    table: DeltaTable,
    projection: Vec<ColumnPath>,
    schema: SchemaRef,
    /// The tables last opened at other versions than `table`'s, the newest last.
    opened: Mutex<Vec<DeltaTable>>,
}

/// What one [`ChangeUnit`] reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Unit {
    /// The rows of the file `path` as the table at `version` holds it, each an insertion.
    File { version: u64, path: String },
    /// The change data feed of the commits `start` to `end`.
    Feed { start: u64, end: u64 },
}

impl DeltaChanges {
    /// The changes of `projection`'s columns of `table`.
    ///
    /// # Errors
    /// A column the table lacks.
    pub fn new(table: DeltaTable, projection: Vec<ColumnPath>) -> Result<Self, KrishivError> {
        let schema = krishiv_exec::Source::schema(&scan_source(&table, &projection)?);
        Ok(Self {
            table,
            projection,
            schema,
            opened: Mutex::new(Vec::new()),
        })
    }

    fn engine(&self) -> &DeltaEngine {
        &self.table.inner().engine
    }

    /// The table at `version`. The lock is held while it opens, so readers of one version open it once.
    async fn table_at(&self, version: u64) -> Result<DeltaTable, KrishivError> {
        if version == self.table.version() {
            return Ok(self.table.clone());
        }
        let mut opened = self.opened.lock().await;
        if let Some(i) = opened.iter().position(|t| t.version() == version) {
            let table = opened.remove(i);
            opened.push(table.clone());
            return Ok(table);
        }
        let table = self.table.at_version(version).await?;
        if opened.len() == OPEN_TABLES {
            opened.remove(0);
        }
        opened.push(table.clone());
        Ok(table)
    }

    async fn commit(&self, version: u64) -> Result<WinningCommit, KrishivError> {
        let name = self.table.inner().name.clone();
        let commit = self
            .engine()
            .delta_blocking(move |e| read_one(e, version, &name))
            .await??;
        commit.ok_or_else(|| {
            DeltaLogFileNotFound {
                version: version.to_string(),
                checkpoint_version: "-1".to_owned(),
                log_path: format!("{}/_delta_log", hadoop_path(self.engine().table_root())),
            }
            .into()
        })
    }

    /// Where the table at `version` stores the read columns: the names in its files by the names of the schema.
    async fn stored_columns(
        &self,
        version: u64,
    ) -> Result<BTreeMap<Vec<String>, String>, KrishivError> {
        let table = self.table_at(version).await?;
        let schema = table.inner().snapshot.schema();
        let fields = walk(&schema).into_iter().filter(|f| {
            let read = self.projection.iter().map(|c| c.0.as_slice());
            // A struct above or below a read field counts, too.
            read.into_iter()
                .any(|c| c.iter().zip(&f.path).all(|(a, b)| a == b))
        });
        Ok(fields
            .map(|f| {
                let stored = f.physical_name().unwrap_or(&f.field.name).to_owned();
                (f.path, stored)
            })
            .collect())
    }

    async fn plan(&self, from: Option<u64>, to: u64) -> Result<Vec<Unit>, KrishivError> {
        let Some(from) = from else {
            let table = self.table_at(to).await?;
            return Ok(snapshot_files(&table)
                .into_iter()
                .map(|file| Unit::File {
                    version: to,
                    path: file.path.clone(),
                })
                .collect());
        };
        if from > to {
            return Err(internal(format!(
                "the changes of a Delta table from version {from} back to {to}"
            )));
        }
        let mut units = Vec::new();
        // The last commit of the range that names each file.
        let mut named = HashMap::new();
        let mut columns = None;
        for version in from + 1..=to {
            let commit = self.commit(version).await?;
            if commit.metadata_changed {
                let before = match &columns {
                    Some(before) => before,
                    None => columns.insert(self.stored_columns(from).await?),
                };
                if *before != self.stored_columns(version).await? {
                    return Err(missing(from + 1, to, version));
                }
            }
            for file in commit.adds.iter().chain(&commit.removes) {
                named.insert(file.path.clone(), version);
            }
            plan_commit(&mut units, commit);
        }
        for unit in &mut units {
            if let Unit::File { version, path } = unit
                && named.get(path) == Some(version)
            {
                *version = to;
            }
        }
        Ok(units)
    }

    fn reservation(&self) -> Reservation {
        let io = self.engine().io();
        // As the kernel's own reads: the query's pool, else the process's, else one of the read's own.
        let pool: Arc<dyn MemoryPool> = io
            .memory_pool()
            .or_else(|| io.runtime_memory().cloned())
            .unwrap_or_else(|| TreePool::new(&MemoryConfig::default()));
        ConsumerHandle::register(pool, "delta changes", None).reservation()
    }

    async fn open(&self, unit: Unit) -> Result<Reading, KrishivError> {
        let rows = match unit {
            Unit::File { version, path } => {
                let table = self.table_at(version).await?;
                let source = scan_source(&table, &self.projection)?;
                let file = table
                    .units()
                    .iter()
                    .find(|u| u.path == path)
                    .ok_or_else(|| {
                        internal(format!("version {version} does not hold the file {path}"))
                    })?;
                let reader = Arc::new(source)
                    .unit_reader(self.engine(), self.reservation(), file)
                    .await?;
                Rows::File(Box::new(reader))
            }
            Unit::Feed { start, end } => {
                let range = ChangeRange::versions(signed(start)?, Some(signed(end)?));
                let name = self.table.inner().name.clone();
                let feed = ChangeFeed::open(self.engine().clone(), range, Some(name)).await?;
                // An end past the table's last version is read up to that version.
                if (feed.start(), feed.end()) != (start, end) {
                    return Err(internal(format!(
                        "the change data feed holds versions {} to {}, not {start} to {end}",
                        feed.start(),
                        feed.end()
                    )));
                }
                Rows::Feed {
                    batches: feed.batches().await?,
                    projection: self.projection.clone(),
                    memory: self.reservation(),
                }
            }
        };
        Ok(Reading {
            rows,
            schema: Arc::clone(&self.schema),
        })
    }
}

impl ChangeSource for DeltaChanges {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filters_exactly(&self) -> bool {
        false
    }

    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, krishiv_exec::Result<Vec<ChangeUnit>>> {
        Box::pin(async move {
            let from = from.map(unsigned).transpose()?;
            let units = self.plan(from, unsigned(to)?).await?;
            units.iter().map(encode).collect()
        })
    }

    fn snapshot_bytes(
        &self,
        to: TableVersion,
    ) -> BoxFuture<'_, krishiv_exec::Result<Option<Vec<u64>>>> {
        Box::pin(async move {
            let table = self.table_at(unsigned(to)?).await?;
            let files = snapshot_files(&table);
            Ok(Some(files.into_iter().map(|file| file.size).collect()))
        })
    }

    fn change_counts(
        &self,
        from: TableVersion,
        to: TableVersion,
    ) -> BoxFuture<'_, krishiv_exec::Result<Option<ChangeCounts>>> {
        Box::pin(async move { self.counts(unsigned(from)?, unsigned(to)?).await })
    }

    fn reader(
        &self,
        unit: ChangeUnit,
    ) -> BoxFuture<'_, krishiv_exec::Result<Box<dyn ChangeReader>>> {
        Box::pin(async move {
            let reading = self.open(decode(&unit)?).await?;
            let reader: Box<dyn ChangeReader> = Box::new(Reader {
                state: State::Idle(Box::new(reading)),
            });
            Ok(reader)
        })
    }
}

/// The files of `table` in the order its snapshot is read, which a refresh that goes on in another process counts on.
fn snapshot_files(table: &DeltaTable) -> Vec<&ScanUnit> {
    let mut files: Vec<_> = table.units().iter().collect();
    files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    files
}

/// Adds the units of `commit` to those of the commits before it. A file's version is its commit's.
fn plan_commit(units: &mut Vec<Unit>, commit: WinningCommit) {
    if !commit.data_change {
        return;
    }
    let version = commit.version;
    let removes = commit.removes.iter().any(|f| f.data_change);
    let mut added = commit.adds.into_iter().filter(|f| f.data_change).peekable();
    // A commit whose only change is a `cdc` action is the feed's to explain, too.
    if !removes && added.peek().is_some() {
        units.extend(added.map(|f| Unit::File {
            version,
            path: f.path,
        }));
        return;
    }
    if let Some(Unit::Feed { end, .. }) = units.last_mut()
        && *end + 1 == version
    {
        *end = version;
        return;
    }
    units.push(Unit::Feed {
        start: version,
        end: version,
    });
}

fn scan_source(
    table: &DeltaTable,
    projection: &[ColumnPath],
) -> Result<DeltaScanSource, KrishivError> {
    table.delta_scan().source(&ScanPushdowns {
        projection: Some(projection.to_vec()),
        ..ScanPushdowns::default()
    })
}

/// Reads one unit. A read is a future that owns what it reads from, kept here until it ends, so a caller
/// that drops its own loses no rows.
struct Reader {
    state: State,
}

enum State {
    Idle(Box<Reading>),
    Busy(BoxFuture<'static, (Box<Reading>, krishiv_exec::Result<Option<Batch>>)>),
    /// The unit ended or failed.
    Done,
}

impl ChangeReader for Reader {
    fn next(&mut self) -> BoxFuture<'_, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            self.state = match std::mem::replace(&mut self.state, State::Done) {
                State::Idle(mut reading) => State::Busy(Box::pin(async move {
                    let read = reading.next().await;
                    (reading, read)
                })),
                other => other,
            };
            let State::Busy(read) = &mut self.state else {
                return Ok(None);
            };
            let (reading, read) = read.await;
            self.state = match read {
                Ok(Some(_)) => State::Idle(reading),
                _ => State::Done,
            };
            read
        })
    }
}

/// An open unit.
struct Reading {
    rows: Rows,
    schema: SchemaRef,
}

enum Rows {
    File(Box<UnitReader>),
    Feed {
        batches: ChangeBatches,
        projection: Vec<ColumnPath>,
        /// Holds the last batch until the next is read.
        memory: Reservation,
    },
}

impl Reading {
    async fn next(&mut self) -> Result<Option<Batch>, KrishivError> {
        match &mut self.rows {
            Rows::File(file) => {
                let Some(batch) = file.next().await? else {
                    return Ok(None);
                };
                Ok(Some(Batch::new(conform(&self.schema, &batch)?)))
            }
            Rows::Feed {
                batches,
                projection,
                memory,
            } => {
                memory.shrink(memory.size());
                let Some(batch) = batches.next_weighted().await? else {
                    return Ok(None);
                };
                memory.try_grow(batch.data().get_array_memory_size())?;
                let data = conform(&self.schema, &project_batch(batch.data(), projection)?)?;
                Ok(Some(Batch::with_weights(data, batch.weights().clone())?))
            }
        }
    }
}

/// `batch`, read from the table at another version, under `schema`. The columns must be the same ones.
fn conform(schema: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
    let from = batch.schema();
    let names = |s: &SchemaRef| {
        s.fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
    };
    if names(&from) != names(schema) {
        return Err(internal(format!(
            "the change has the columns {:?}, the scan {:?}",
            names(&from),
            names(schema)
        )));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| relabel(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| internal(format!("a changed column as the scan's type: {e}")))?;
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| internal(format!("a batch of changes: {e}")))
}

fn encode(unit: &Unit) -> Result<ChangeUnit, KrishivError> {
    let bytes = serde_json::to_vec(unit)
        .map_err(|e| internal(format!("a unit of changes cannot be written: {e}")))?;
    Ok(ChangeUnit {
        version: UNIT_VERSION,
        descriptor: bytes.into(),
    })
}

fn decode(unit: &ChangeUnit) -> Result<Unit, KrishivError> {
    if unit.version != UNIT_VERSION {
        return Err(internal(format!(
            "a unit of Delta changes has version {}, not {UNIT_VERSION}",
            unit.version
        )));
    }
    serde_json::from_slice(&unit.descriptor)
        .map_err(|e| internal(format!("a unit of Delta changes cannot be read: {e}")))
}

fn unsigned(version: TableVersion) -> Result<u64, KrishivError> {
    u64::try_from(version.0)
        .map_err(|_| internal(format!("{} is not a Delta table version", version.0)))
}

fn signed(version: u64) -> Result<i64, KrishivError> {
    i64::try_from(version).map_err(|_| internal(format!("{version} is not a Delta table version")))
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

#[cfg(test)]
mod tests;
