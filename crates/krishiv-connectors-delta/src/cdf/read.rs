// SPDX-License-Identifier: Apache-2.0
//! The change data feed between two versions, as delta-spark's `table_changes` reads it.
//!
//! [`ChangeFeed::open`] resolves the range's instants ([`super::bounds`]), then checks it against
//! the latest version with delta-spark's classes: a start past the latest version is `DELTA_CDC_START_VERSION_AFTER_LATEST`, an end
//! before the start `DELTA_INVALID_CDC_RANGE`, and an end past the latest version reads up to the
//! latest. The kernel's `TableChanges` then checks that the feed is on over the range; where it
//! is not, the error is `DELTA_MISSING_CHANGE_DATA` naming the first version in the range without
//! it (the kernel checks the range's ends before its middle, so that version is searched here).
//!
//! [`ChangeFeed::batches`] reads the rows through the kernel's change scan over Krishiv's
//! handlers: one kernel pull per batch, each on the log pool.

use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Schema, SchemaRef};
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::table_changes::TableChanges;
use delta_kernel::{EngineData, KernelError, Snapshot, SnapshotRef};
use krishiv_common::error::{
    DeltaCdcStartVersionAfterLatest, DeltaInvalidCdcRange, DeltaLogFileNotFound,
    DeltaMissingChangeData, InternalError, KrishivError,
};

use super::bounds::{ChangeRange, Resolved, Versions, instants_reversed, resolve};

use crate::engine::{DeltaEngine, KrishivEngineData};
use crate::error::from_kernel;
use crate::features::{ReadProtocol, check_read, snapshot_error};
use crate::table::{engine_field, hadoop_path, missing_table_error};

/// The table property that turns the change data feed on (`DELTA_MISSING_CHANGE_DATA`'s `key`).
pub const ENABLE_KEY: &str = "delta.enableChangeDataFeed";

/// The columns the feed adds after the table's own, in order.
pub const CHANGE_COLUMNS: [&str; 3] = ["_change_type", "_commit_version", "_commit_timestamp"];

/// The change data feed of one table over one checked range, ready to scan.
#[derive(Debug, Clone)]
pub struct ChangeFeed {
    engine: DeltaEngine,
    /// `None` for a range that reads nothing (two instants between the same two commits).
    changes: Option<Arc<TableChanges>>,
    name: String,
    start: u64,
    end: u64,
    schema: SchemaRef,
    /// The table's `metaData.id`.
    table_id: Arc<str>,
}

impl ChangeFeed {
    /// Checks `range` on the table at `engine`'s root and prepares its feed. `name` is the table
    /// as errors name it (delta-spark's `tableNameOrPath`); the root's Hadoop form when `None`.
    ///
    /// # Errors
    /// `DELTA_TABLE_NOT_FOUND` / `PATH_NOT_FOUND` for a root without a table; the reader
    /// allow-list's refusals; the instants' errors ([`super::bounds`]);
    /// `DELTA_CDC_START_VERSION_AFTER_LATEST`, `DELTA_INVALID_CDC_RANGE`,
    /// `DELTA_LOG_FILE_NOT_FOUND` for a negative start, `DELTA_MISSING_CHANGE_DATA`; the kernel's
    /// errors otherwise ([`crate::error`]).
    pub async fn open(
        engine: DeltaEngine,
        range: ChangeRange,
        name: Option<String>,
    ) -> Result<Self, KrishivError> {
        let path_based = name.is_none();
        let name = name.unwrap_or_else(|| hadoop_path(engine.table_root()));
        let label = name.clone();
        let opened = engine
            .delta_blocking(move |e| open_on_pool(e, &range, path_based, &label))
            .await??;
        let fields = opened
            .schema
            .fields()
            .map(|f| {
                let field = engine_field(f, &name)?;
                // delta-spark reads the three change columns as nullable.
                Ok(if CHANGE_COLUMNS.contains(&f.name().as_str()) {
                    field.with_nullable(true)
                } else {
                    field
                })
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        Ok(Self {
            engine,
            changes: opened.changes.map(Arc::new),
            name,
            start: opened.start,
            end: opened.end,
            schema: Arc::new(Schema::new(fields)),
            table_id: opened.table_id,
        })
    }

    /// The same feed with its kernel calls bound to the running query's cancellation (a scan's
    /// reads), not the planning token it was opened with.
    #[must_use]
    pub fn for_query(&self, query: &Arc<krishiv_exec::QueryContext>) -> Self {
        Self {
            engine: self.engine.for_query(query),
            ..self.clone()
        }
    }

    /// The feed's columns: the table's at the end version, then [`CHANGE_COLUMNS`].
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// The first version read.
    #[must_use]
    pub fn start(&self) -> u64 {
        self.start
    }

    /// The last version read (the latest when the range's end was past it or open; `start - 1`
    /// for a range that reads nothing).
    #[must_use]
    pub fn end(&self) -> u64 {
        self.end
    }

    /// Which table the feed reads, at [`Self::end`].
    pub(crate) fn identity(&self) -> krishiv_exec::planner::TableIdentity {
        crate::table::identity_of(&self.engine, &self.table_id, self.end)
    }

    /// The table as errors name it.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Starts reading the feed's rows, all of [`Self::schema`]'s columns.
    ///
    /// # Errors
    /// The kernel's errors building the scan; `DELTA_MISSING_CHANGE_DATA` for a version inside
    /// the range without the feed.
    pub async fn batches(&self) -> Result<ChangeBatches, KrishivError> {
        let ctx = ErrorContext {
            name: self.name.clone(),
            start: self.start,
            end: self.end,
        };
        let Some(changes) = self.changes.as_ref().map(Arc::clone) else {
            return Ok(ChangeBatches {
                engine: self.engine.clone(),
                iter: Arc::new(Mutex::new(None)),
                ctx,
                schema: self.schema(),
            });
        };
        let inner = ctx.clone();
        let iter = self
            .engine
            .delta_blocking(move |e| -> Result<KernelIter, KrishivError> {
                let scan = changes
                    .scan_builder()
                    .build()
                    .map_err(|err| inner.map(&err))?;
                let engine: Arc<dyn delta_kernel::Engine> = Arc::new(e.clone());
                let iter = scan.execute(engine).map_err(|err| inner.map(&err))?;
                Ok(Box::new(iter))
            })
            .await??;
        Ok(ChangeBatches {
            engine: self.engine.clone(),
            iter: Arc::new(Mutex::new(Some(iter))),
            ctx,
            schema: self.schema(),
        })
    }
}

type KernelIter = Box<dyn Iterator<Item = Result<Box<dyn EngineData>, KernelError>> + Send>;

/// The rows of a [`ChangeFeed`], batch by batch.
pub struct ChangeBatches {
    engine: DeltaEngine,
    /// `None` once the kernel's iterator ended or failed.
    iter: Arc<Mutex<Option<KernelIter>>>,
    ctx: ErrorContext,
    schema: SchemaRef,
}

impl std::fmt::Debug for ChangeBatches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeBatches")
            .field("table", &self.ctx.name)
            .field("start", &self.ctx.start)
            .field("end", &self.ctx.end)
            .finish_non_exhaustive()
    }
}

impl ChangeBatches {
    /// The next batch, `None` at the end. A batch is relabelled to the feed's schema (the
    /// kernel's change columns are declared non-null; Spark reads them as nullable).
    ///
    /// # Errors
    /// The kernel's errors reading a file or the log; `DELTA_MISSING_CHANGE_DATA` for a version
    /// inside the range without the feed; `OPERATION_CANCELED`.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>, KrishivError> {
        let iter = Arc::clone(&self.iter);
        let ctx = self.ctx.clone();
        let pulled = self
            .engine
            .delta_blocking(move |_| -> Result<Option<RecordBatch>, KrishivError> {
                let mut guard = iter.lock().map_err(|_| {
                    KrishivError::from(InternalError {
                        message: "the change feed's reader was poisoned".to_owned(),
                    })
                })?;
                let Some(it) = guard.as_mut() else {
                    return Ok(None);
                };
                match it.next() {
                    None => {
                        *guard = None;
                        Ok(None)
                    }
                    Some(Err(err)) => {
                        *guard = None;
                        Err(ctx.map(&err))
                    }
                    Some(Ok(data)) => {
                        let batch = KrishivEngineData::from_engine_data(data)
                            .map_err(|err| ctx.map(&err))?
                            .into_batch();
                        Ok(Some(batch))
                    }
                }
            })
            .await??;
        pulled.map(|b| conform(&self.schema, &b)).transpose()
    }
}

/// `batch` in `schema`'s types: the kernel's strings are `Utf8`, the engine's `Utf8View`; its
/// change columns are non-null, Spark's nullable.
fn conform(schema: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
    conform_columns(schema, batch.columns())
}

/// A batch of `columns`, in `schema`'s order, cast to its types.
pub(super) fn conform_columns(
    schema: &SchemaRef,
    columns: &[ArrayRef],
) -> Result<RecordBatch, KrishivError> {
    let fail = |e: arrow_schema::ArrowError| -> KrishivError {
        InternalError {
            message: format!("change feed batch: {e}"),
        }
        .into()
    };
    let columns = schema
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, column)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                arrow_cast::cast(column, field.data_type()).map_err(fail)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(fail)
}

/// What a kernel error during the scan needs to become delta-spark's.
#[derive(Debug, Clone)]
struct ErrorContext {
    name: String,
    start: u64,
    end: u64,
}

impl ErrorContext {
    fn map(&self, err: &KernelError) -> KrishivError {
        match err.without_backtrace() {
            // Log replay goes up the range, so the first version it refuses is the first
            // without the feed.
            KernelError::ChangeDataFeedUnsupported(v) => missing(self.start, self.end, *v),
            _ => from_kernel(err, &self.name),
        }
    }
}

pub(crate) fn missing(start: u64, end: u64, version: u64) -> KrishivError {
    DeltaMissingChangeData {
        start_version: start.to_string(),
        end_version: end.to_string(),
        version: version.to_string(),
        key: ENABLE_KEY.to_owned(),
    }
    .into()
}

/// What [`open_on_pool`] found.
struct Opened {
    changes: Option<TableChanges>,
    /// The feed's columns in the kernel's types (non-null change columns, as the kernel's).
    schema: Arc<StructType>,
    start: u64,
    end: u64,
    /// The latest snapshot's `metaData.id`.
    table_id: Arc<str>,
}

/// The checks and the kernel's `TableChanges`, on the log pool.
fn open_on_pool(
    e: &DeltaEngine,
    range: &ChangeRange,
    path_based: bool,
    label: &str,
) -> Result<Opened, KrishivError> {
    let root = e.table_root().clone();
    let latest = Snapshot::builder_for(root.as_str())
        .with_cancellation_token(e.kernel_cancellation())
        .build(e)
        .map_err(|err| {
            missing_table_error(e, root.as_str(), path_based, label)
                .unwrap_or_else(|| snapshot_error(&err, label))
        })?;
    check_read(label, &ReadProtocol::of(&latest))?;
    let last = latest.version();
    let (start, end) = match resolve(e, &latest, range, label)? {
        Versions::Range(start, end) => (start, end),
        Versions::Empty(start) => return empty(&latest, start, label),
    };
    let after_latest = u64::try_from(start.version).is_ok_and(|s| s > last);
    if after_latest {
        return Err(DeltaCdcStartVersionAfterLatest {
            start: start.version.to_string(),
            latest: last.to_string(),
        }
        .into());
    }
    if let Some(end) = end
        && (instants_reversed(start, Some(end)) || end.version < start.version)
    {
        return Err(DeltaInvalidCdcRange {
            start: start.version.to_string(),
            end: end.version.to_string(),
        }
        .into());
    }
    let Ok(first) = u64::try_from(start.version) else {
        return Err(DeltaLogFileNotFound {
            version: start.version.to_string(),
            checkpoint_version: "-1".to_owned(),
            log_path: format!("{}/_delta_log", hadoop_path(&root)),
        }
        .into());
    };
    let end = end
        .and_then(|Resolved { version, .. }| u64::try_from(version).ok())
        .map_or(last, |end| end.min(last));
    match TableChanges::try_new(root.clone(), e, first, Some(end)) {
        Ok(changes) => Ok(Opened {
            schema: Arc::new(changes.schema().clone()),
            changes: Some(changes),
            start: first,
            end,
            table_id: latest.table_configuration().metadata().id().into(),
        }),
        Err(err) => match err.without_backtrace() {
            KernelError::ChangeDataFeedUnsupported(_) => {
                let off = first_without_feed(e, &latest, first, end)
                    .map_err(|err| from_kernel(&err, label))?;
                Err(missing(first, end, off.unwrap_or(end)))
            }
            // A commit of the range left the log: the class a missing start version has above.
            KernelError::StartVersionNotFound { .. }
            | KernelError::MissingVersion(_)
            | KernelError::EmptyLog => Err(DeltaLogFileNotFound {
                version: first.to_string(),
                checkpoint_version: "-1".to_owned(),
                log_path: format!("{}/_delta_log", hadoop_path(&root)),
            }
            .into()),
            _ => Err(snapshot_error(&err, label)),
        },
    }
}

/// A range that reads nothing: delta-spark's empty relation, the latest schema and the change
/// columns.
fn empty(latest: &Snapshot, start: u64, label: &str) -> Result<Opened, KrishivError> {
    let table = latest.schema();
    let fields = table.fields().cloned().chain([
        StructField::not_null(CHANGE_COLUMNS[0], DataType::STRING),
        StructField::not_null(CHANGE_COLUMNS[1], DataType::LONG),
        StructField::not_null(CHANGE_COLUMNS[2], DataType::TIMESTAMP),
    ]);
    let schema = StructType::try_new(fields).map_err(|err| from_kernel(&err, label))?;
    Ok(Opened {
        changes: None,
        schema: Arc::new(schema),
        start,
        end: start.saturating_sub(1),
        table_id: latest.table_configuration().metadata().id().into(),
    })
}

/// The first version in `start..=end` whose table configuration has the feed off; `None` when
/// every version has it on. Walks the range one commit at a time from the start's snapshot (the
/// error path only).
fn first_without_feed(
    e: &DeltaEngine,
    latest: &SnapshotRef,
    start: u64,
    end: u64,
) -> Result<Option<u64>, KernelError> {
    let on = |s: &Snapshot| s.table_properties().enable_change_data_feed == Some(true);
    let mut snapshot = Snapshot::builder_for(latest.table_root().as_str())
        .with_cancellation_token(e.kernel_cancellation())
        .at_version(start)
        .build(e)?;
    if !on(&snapshot) {
        return Ok(Some(start));
    }
    for v in start + 1..=end {
        snapshot = Snapshot::builder_from(snapshot)
            .with_cancellation_token(e.kernel_cancellation())
            .at_version(v)
            .build(e)?;
        if !on(&snapshot) {
            return Ok(Some(v));
        }
    }
    Ok(None)
}
