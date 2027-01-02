// SPDX-License-Identifier: Apache-2.0
//! Writes rows to a Hudi table.
//!
//! The library encodes and commits the files, and takes all rows of a commit at once. So the drivers only
//! collect rows, against the query's memory: a write that does not fit fails, it cannot spill. The last
//! driver hands them to one task, which holds the table's lock ([`crate::lock`]) while it opens the table
//! anew, checks what the statement was planned on, and commits once.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use arrow_select::filter::filter_record_batch;
use futures::StreamExt;
use futures::future::BoxFuture;
use hudi_core::error::CoreError;
use hudi_core::index::HoodieKey;
use hudi_core::table::{ReadOptions, Table, UpsertOptions};
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError, PathAlreadyExists};
use krishiv_exec::planner::ROW_WRITE_COLUMN;
use krishiv_exec::{GlobalState, LocalState, ROW_FILE_COLUMN, Sink, SinkStatus, TaskContext};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use crate::address::{KEY, PARTITION, decode};
use crate::error::{from_hudi, internal, unsupported};
use crate::fence::Fence;
use crate::lock::{Cancelled, TableLock, Times};
use crate::target::{META, Place, WriteTasks, fit};
use crate::write_options::Operation;

/// What a row takes: itself, the library's one batch of all rows, and the batch with Hudi's columns.
const COPIES: usize = 3;

/// What a write does to the table.
#[derive(Clone, Debug)]
pub(crate) enum Change {
    /// Adds rows, without looking for their keys.
    Append,
    /// Adds rows, or replaces the ones with the same key.
    Upsert,
    /// Deletes the rows with the keys of the given ones.
    Delete,
    /// Replaces every row; with `combine`, by one new row per key.
    Overwrite { combine: bool },
    /// Replaces the rows of the partitions that the new rows are in.
    OverwritePartitions,
    /// Deletes and replaces rows that a statement read when `instant` was the table's newest one.
    /// A `delete` is a DELETE statement: its rows only go. `adds` is a MERGE that has only clauses for rows
    /// that are not in the table.
    RowLevel {
        instant: Option<String>,
        delete: bool,
        adds: bool,
    },
}

/// The sink of one Hudi write.
pub(crate) struct HudiWrite {
    job: Arc<Job>,
}

/// What a write that makes its table does when another write has made it first.
#[derive(Debug, Clone, Copy)]
pub(crate) enum IfExists {
    /// The write fails: `errorifexists`, and a table made from a query.
    Fail,
    /// The write does nothing: `ignore`.
    Ignore,
}

/// What the commit needs.
pub(crate) struct Job {
    pub(crate) tasks: WriteTasks,
    /// The times of the table's lock.
    pub(crate) times: Times,
    /// Where the table is, or is to be made.
    pub(crate) place: Place,
    pub(crate) change: Change,
    /// Set by a write that is only for a new table.
    pub(crate) if_exists: Option<IfExists>,
    /// The table's columns; Hudi's own, if they are among them, first.
    pub(crate) columns: SchemaRef,
    /// Names this write in the table's lock.
    pub(crate) writer: String,
}

impl HudiWrite {
    pub(crate) fn new(job: Job) -> Self {
        Self { job: Arc::new(job) }
    }
}

impl fmt::Debug for HudiWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HudiWrite")
            .field("table", &self.job.place.name)
            .field("change", &self.job.change)
            .finish_non_exhaustive()
    }
}

/// The rows of a write.
#[derive(Default)]
struct Rows {
    batches: Vec<RecordBatch>,
    /// What the batches take. It stays until the commit is over.
    memory: Vec<Reservation>,
}

struct Global {
    rows: Mutex<Rows>,
}

struct Local {
    batches: Vec<RecordBatch>,
    memory: Reservation,
}

/// What a row-level statement does.
#[derive(Default)]
struct Changes {
    /// New rows and new values of stored ones.
    written: Vec<RecordBatch>,
    /// The rows that go.
    deleted: Vec<HoodieKey>,
    /// For each of `written`, the stored row it gives new values to.
    replaced: Vec<Option<HoodieKey>>,
}

/// Splits the rows of a row-level statement: the table's columns (none in a DELETE), the row's address
/// (NULL for a new row), its position, and in a MERGE whether the row's values are written.
fn changes(batches: &[RecordBatch], adds: bool) -> Result<Changes, KrishivError> {
    let mut out = Changes::default();
    for batch in batches {
        let schema = batch.schema();
        // A MERGE that only inserts can send rows without the column.
        let (columns, addresses) = match schema.index_of(ROW_FILE_COLUMN) {
            Ok(at) => (at, addresses(batch.column(at))?),
            Err(_) if adds => (batch.num_columns(), vec![None; batch.num_rows()]),
            Err(_) => return Err(internal("Hudi rows of a row-level write without addresses")),
        };
        let flags = match batch.column_by_name(ROW_WRITE_COLUMN) {
            Some(flags) => flags
                .as_boolean_opt()
                .ok_or_else(|| internal("a Hudi write flag that is not a boolean"))?
                .iter()
                .map(|flag| flag == Some(true))
                .collect(),
            None => vec![columns > 0; batch.num_rows()],
        };
        for (address, &write) in addresses.into_iter().zip(&flags) {
            match address {
                Some(key) if write => out.replaced.push(Some(key)),
                Some(key) => out.deleted.push(key),
                None if write => out.replaced.push(None),
                None => return Err(internal("a deleted Hudi row without its address")),
            }
        }
        if columns == 0 {
            continue;
        }
        let rows = batch
            .project(&(0..columns).collect::<Vec<_>>())
            .and_then(|rows| filter_record_batch(&rows, &BooleanArray::from(flags)))
            .map_err(|e| internal(format!("the rows of a Hudi row-level write: {e}")))?;
        if rows.num_rows() > 0 {
            out.written.push(rows);
        }
    }
    Ok(out)
}

fn addresses(column: &ArrayRef) -> Result<Vec<Option<HoodieKey>>, KrishivError> {
    let raw: Vec<Option<&[u8]>> = if let Some(raw) = column.as_binary_view_opt() {
        raw.iter().collect()
    } else if let Some(raw) = column.as_binary_opt::<i32>() {
        raw.iter().collect()
    } else {
        return Err(internal("Hudi row addresses that are not binary"));
    };
    raw.into_iter()
        .map(|address| match address {
            Some(address) => decode(address)
                .map(Some)
                .ok_or_else(|| internal("a damaged Hudi row address")),
            None => Ok(None),
        })
        .collect()
}

/// Whether values of the two types are stored alike. Hudi has no integers under 32 bits, and the names of
/// the fields that hold a list's or a map's values mean nothing.
fn alike(a: &DataType, b: &DataType) -> bool {
    use DataType::{Int8, Int16, Int32, List, Map, Struct};
    match (a, b) {
        (Int8 | Int16 | Int32, Int8 | Int16 | Int32) => true,
        (Struct(a), Struct(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| a.name() == b.name() && alike(a.data_type(), b.data_type()))
        }
        (List(a), List(b)) => alike(a.data_type(), b.data_type()),
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|(a, b)| alike(a.data_type(), b.data_type()))
            }
            _ => false,
        },
        _ => a == b,
    }
}

impl Job {
    fn error(&self, error: &CoreError) -> KrishivError {
        from_hudi(error, &self.place.name)
    }

    /// The whole write, under the table's lock. Until it is committed, it stops for a cancelled query.
    pub(crate) async fn commit(
        &self,
        batches: Vec<RecordBatch>,
        cancelled: Cancelled,
    ) -> Result<(), KrishivError> {
        let (lock, fence) = self.lock(cancelled).await?;
        let done = Box::pin(self.locked(fence, batches)).await;
        // The commit counts, not whether the next writer has to wait for the lease.
        let _ = lock.release().await;
        done
    }

    /// Merges the log files of the table into new base files: the instant of the commit and the number of
    /// file groups it rewrote, `None` when no file group has log files.
    pub(crate) async fn compact(&self) -> Result<Option<(String, usize)>, KrishivError> {
        let (lock, fence) = self.lock(Arc::new(|| None)).await?;
        let done = async {
            let mut table = self.place.open_or_create(fence).await?;
            table.compact().await.map_err(|e| self.error(&e))
        }
        .await;
        let _ = lock.release().await;
        let done = done?;
        Ok(done.requested_time.map(|at| (at, done.num_file_groups)))
    }

    async fn lock(&self, cancelled: Cancelled) -> Result<(TableLock, Arc<Fence>), KrishivError> {
        let lock = TableLock::acquire(
            &self.place.ctx,
            &self.place.store,
            &self.place.root,
            &self.writer,
            &self.tasks.handle,
            self.times,
            &cancelled,
        )
        .await?;
        let fence = Fence::new(lock.lease(), cancelled, self.place.root.clone());
        Ok((lock, Arc::new(fence)))
    }

    async fn locked(
        &self,
        fence: Arc<Fence>,
        batches: Vec<RecordBatch>,
    ) -> Result<(), KrishivError> {
        // Asked under the lock: the statement found no table, but another may have made it since.
        if let Some(then) = self.if_exists
            && self.place.exists().await?
        {
            return match then {
                IfExists::Ignore => Ok(()),
                IfExists::Fail => Err(PathAlreadyExists {
                    output_path: self.place.url.to_string(),
                }
                .into()),
            };
        }
        let mut table = self.place.open_or_create(Arc::clone(&fence)).await?;
        fence.check_cancelled()?;
        self.same_columns(&table).await?;
        // A commit without rows still says which columns it has.
        let rows = if batches.is_empty() {
            vec![RecordBatch::new_empty(Arc::clone(&self.columns))]
        } else {
            batches
        };
        let rows = match self.change {
            Change::RowLevel { .. } => rows,
            _ => fit(&rows, &self.columns)?,
        };
        let empty = rows.iter().all(|b| b.num_rows() == 0);
        // Planned as an append for a table without record keys; another write may have made a keyed one.
        let change = match &self.change {
            Change::Append
                if self.place.create.is_some()
                    && crate::target::keyed(&table)
                    && self.place.options.operation_on(true) == Operation::Upsert =>
            {
                &Change::Upsert
            }
            planned => planned,
        };
        let written = match change {
            // Spark makes no commit for an insert without rows.
            Change::Append | Change::Upsert | Change::Delete | Change::OverwritePartitions
                if empty =>
            {
                // Rows that are not there cannot say which partition they would replace.
                if self.place.one_partition {
                    return Err(unsupported(
                        "INSERT OVERWRITE of a partition of a Hudi table with no rows",
                    ));
                }
                return Ok(());
            }
            Change::Append => table.append(rows).await,
            Change::Upsert => Box::pin(table.upsert(rows)).await,
            Change::Delete => Box::pin(table.delete_records(rows)).await,
            Change::Overwrite { combine: true } if !empty => match table.combined(&rows) {
                Ok(rows) => table.overwrite([rows]).await,
                Err(e) => Err(e),
            },
            Change::Overwrite { .. } => table.overwrite(rows).await,
            // A table without partitions is one partition: Spark replaces all of it.
            Change::OverwritePartitions
                if !crate::partitions::partitioned(&table.hudi_options()) =>
            {
                table.overwrite(rows).await
            }
            Change::OverwritePartitions => table.dynamic_partition_overwrite(rows).await,
            Change::RowLevel {
                instant,
                delete,
                adds,
            } => {
                let planned = (instant.as_deref(), *delete, *adds);
                return Box::pin(self.change_rows(&mut table, planned, &rows, &fence)).await;
            }
        };
        written.map(drop).map_err(|e| self.error(&e))
    }

    /// Fails when `table` has other columns than the statement was planned with: the rows would take the
    /// old types and names into files of the new schema.
    async fn same_columns(&self, table: &Table) -> Result<(), KrishivError> {
        let name = &self.place.name;
        let now = crate::table::stored_schema(table, name).await?;
        // Both in the engine's types: a decimal can have another width in the files.
        let planned = crate::table::engine_schema(&self.columns, name)?;
        // The names with their case: `a` and `A` can be two columns.
        let of = |schema: &SchemaRef| -> Vec<_> {
            let plain = crate::target::plain(schema);
            let fields = plain.fields().iter();
            let fields = fields.filter(|f| !META.contains(&f.name().as_str()));
            fields
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect()
        };
        let (now, planned) = (of(&now), of(&planned));
        let same = now.len() == planned.len()
            && now
                .iter()
                .zip(&planned)
                .all(|((name, now), (old, planned))| name == old && alike(now, planned));
        if same {
            return Ok(());
        }
        Err(KrishivConcurrentCommit {
            root: self.place.name.clone(),
            version: newest_instant(table).unwrap_or_default(),
        }
        .into())
    }

    /// How many rows `table` stores under each key of `keys`.
    async fn stored_rows(
        &self,
        table: &Table,
        keys: impl Iterator<Item = &HoodieKey>,
        fence: &Fence,
    ) -> Result<HashMap<HoodieKey, usize>, KrishivError> {
        let mut counts: HashMap<HoodieKey, usize> = keys.map(|key| (key.clone(), 0)).collect();
        let read = ReadOptions::new().with_projection([PARTITION, KEY]);
        let rows = table.read_stream(&read).await;
        let mut rows = rows.map_err(|e| self.error(&e))?;
        while let Some(batch) = rows.next().await {
            fence.check_cancelled()?;
            let batch = batch.map_err(|e| self.error(&e))?;
            let column = |name: &str| {
                let column = batch.column_by_name(name);
                let column = column.and_then(|c| arrow_cast::cast(c, &DataType::Utf8).ok());
                column.ok_or_else(|| internal(format!("a Hudi read without {name}")))
            };
            let (partitions, keys) = (column(PARTITION)?, column(KEY)?);
            let partitions = partitions.as_string::<i32>().iter();
            for (partition, key) in partitions.zip(keys.as_string::<i32>()) {
                let key = HoodieKey {
                    partition_path: partition.unwrap_or_default().to_owned(),
                    record_key: key.unwrap_or_default().to_owned(),
                };
                if let Some(count) = counts.get_mut(&key) {
                    *count += 1;
                }
            }
        }
        Ok(counts)
    }

    /// Refuses the statements that Hudi answers with lost rows, as it finds rows by their key alone: where
    /// several rows have one key (plain inserts do not look), it changes another row than the statement
    /// says, and a new row with a taken key may take the place of a stored one or be dropped.
    ///
    /// `now` has the keys of the written rows. One case stays as in Spark: a MERGE that also updates
    /// gives the values of a new row to the one stored row that has its key.
    async fn one_row_per_key(
        &self,
        table: &Table,
        changes: &Changes,
        now: &[HoodieKey],
        (delete, adds): (bool, bool),
        fence: &Fence,
    ) -> Result<(), KrishivError> {
        let Changes {
            deleted, replaced, ..
        } = changes;
        let stored = self.stored_rows(table, deleted.iter().chain(now), fence);
        let stored = stored.await?;
        let count = |key: &HoodieKey| stored.get(key).copied().unwrap_or(0);
        if delete {
            // With all its rows named, the key goes as a whole.
            let mut named: HashMap<&HoodieKey, usize> = HashMap::new();
            for key in deleted {
                *named.entry(key).or_default() += 1;
            }
            if named.iter().any(|(key, named)| count(key) > *named) {
                return Err(unsupported(
                    "a DELETE of some of the Hudi rows that have the same record key",
                ));
            }
            return Ok(());
        }
        if adds {
            if now.iter().any(|key| count(key) > 0) {
                return Err(unsupported(
                    "a MERGE that inserts a record key that the Hudi table with an ordering column has",
                ));
            }
            return Ok(());
        }
        if deleted.iter().chain(now).any(|key| count(key) > 1) {
            return Err(unsupported(
                "an UPDATE or MERGE of Hudi rows that have the same record key",
            ));
        }
        let changed: HashSet<&HoodieKey> = deleted
            .iter()
            .chain(replaced.iter().filter_map(Option::as_ref))
            .collect();
        let new = replaced.iter().zip(now).filter(|(old, _)| old.is_none());
        if new.into_iter().any(|(_, key)| changed.contains(key)) {
            return Err(unsupported(
                "a MERGE that changes a Hudi row and inserts another with its record key",
            ));
        }
        Ok(())
    }

    async fn change_rows(
        &self,
        table: &mut Table,
        (planned, delete, adds): (Option<&str>, bool, bool),
        rows: &[RecordBatch],
        fence: &Fence,
    ) -> Result<(), KrishivError> {
        let newest = newest_instant(table);
        if newest.as_deref() != planned {
            return Err(KrishivConcurrentCommit {
                root: self.place.name.clone(),
                version: newest.unwrap_or_default(),
            }
            .into());
        }
        if rows.iter().all(|b| b.num_rows() == 0) {
            return Ok(());
        }
        let changes = changes(rows, adds)?;
        let written = fit(&changes.written, &self.columns)?;
        let replaced = &changes.replaced;
        // As Hudi: only an ordering column has the new rows with one key combined.
        let combine = crate::target::ordering_fields(&table.hudi_options()).is_some();
        let mut record_keys = None;
        // The keys of the new values, by row.
        let mut now = Vec::new();
        if !crate::target::keyed(table) {
            // The new values say nothing about the key the row is stored under. A new row gets one that no
            // other writer makes.
            let writer = self.writer.replace(' ', "_");
            let keys = replaced.iter().enumerate().map(|(row, key)| match key {
                Some(key) => key.record_key.clone(),
                None => format!("{writer}_{row}"),
            });
            let keys: Vec<String> = keys.collect();
            let mut rest = keys.iter().cloned();
            for batch in &written {
                let of_batch = rest.by_ref().take(batch.num_rows()).collect();
                now.extend(
                    table
                        .keys_with(batch, of_batch)
                        .map_err(|e| self.error(&e))?,
                );
            }
            record_keys = Some(keys);
        } else if !adds || combine {
            for batch in &written {
                now.extend(table.keys_of(batch).map_err(|e| self.error(&e))?);
            }
        }
        // Hudi in Spark adds a row with the new key and leaves the old one behind, and drops a change of
        // partition.
        let moved =
            |(old, new): (&Option<HoodieKey>, &HoodieKey)| old.as_ref().is_some_and(|k| k != new);
        if replaced.iter().zip(&now).any(moved) {
            return Err(unsupported(
                "a row-level statement that changes the record key or the partition of a Hudi row",
            ));
        }
        // Without an ordering column, new rows are added whatever their keys are, as Spark does.
        if record_keys.is_none() && (!adds || combine) {
            self.one_row_per_key(table, &changes, &now, (delete, adds), fence)
                .await?;
        }
        let deleted = changes.deleted;
        let written = if adds && !(combine && record_keys.is_none()) {
            table.append(written).await
        } else if written.is_empty() {
            if deleted.is_empty() {
                return Ok(());
            }
            Box::pin(table.delete_keys(deleted)).await
        } else {
            let options = UpsertOptions {
                deletes: deleted,
                record_keys,
                ..UpsertOptions::default()
            };
            Box::pin(table.upsert_with(written, options)).await
        };
        written.map(drop).map_err(|e| self.error(&e))
    }
}

/// The newest completed write of `table`.
pub(crate) fn newest_instant(table: &Table) -> Option<String> {
    let commits = &table.get_timeline().completed_commits;
    commits.iter().map(|i| i.timestamp.clone()).max()
}

impl Sink for HudiWrite {
    fn name(&self) -> &'static str {
        "HudiWrite"
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(Global {
            rows: Mutex::default(),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(Local {
            batches: Vec::new(),
            memory: ctx.consumer().reservation(),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _: &GlobalState,
    ) -> krishiv_exec::Result<SinkStatus> {
        let local = local.downcast_mut::<Local>().ok_or_else(wrong_state)?;
        let batch = input.into_parts().0;
        if batch.num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        let bytes = COPIES.saturating_mul(batch.get_array_memory_size());
        if local.memory.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        local.batches.push(batch);
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> krishiv_exec::Result<()> {
        let local = local.downcast::<Local>().map_err(|_| wrong_state())?;
        let Local { batches, memory } = *local;
        let mut rows = rows(global)?;
        rows.batches.extend(batches);
        rows.memory.push(memory);
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        Box::pin(async move {
            ctx.query().check_cancelled()?;
            let Rows { batches, memory } = std::mem::take(&mut *rows(global)?);
            let job = Arc::clone(&self.job);
            let query = Arc::clone(ctx.query());
            let cancelled: Cancelled = Arc::new(move || query.check_cancelled().err());
            // A task of its own, so that a cancelled query cannot stop a commit half way. It stops by
            // itself as long as nothing is committed.
            let commit = Box::pin(async move {
                let done = job.commit(batches, cancelled).await;
                drop(memory);
                done
            });
            self.job.tasks.run("commit", commit).await
        })
    }
}

fn rows(global: &GlobalState) -> Result<std::sync::MutexGuard<'_, Rows>, KrishivError> {
    let global = (global.as_ref() as &dyn std::any::Any)
        .downcast_ref::<Global>()
        .ok_or_else(wrong_state)?;
    Ok(global.rows.lock().unwrap_or_else(PoisonError::into_inner))
}

fn wrong_state() -> KrishivError {
    internal("a Hudi write given the state of another sink")
}
