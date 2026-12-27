// SPDX-License-Identifier: Apache-2.0
//! Krishiv's own checkpoint writer (B8, design §5), for the tables whose protocol the kernel's
//! writer refuses.
//!
//! It writes one classic checkpoint, `<version>.checkpoint.parquet`: the log is replayed from the
//! newest action to the oldest, [`reconcile`] says which actions stay, and the rows go to the
//! file as they are read. The file appears under its name only when it is complete, and
//! `_last_checkpoint` is written after it. A writer that stops in between leaves a log that reads
//! as before; what it staged on a local disk goes with a later checkpoint, an unfinished multipart
//! upload with the bucket's lifecycle rule.
//!
//! On a local disk the file is renamed without an fsync before it, as for every file the engine
//! writes: the store has no such call. A power failure right after the rename can leave a damaged
//! checkpoint, which the design wants excluded.
//!
//! No log file is removed here.

mod reconcile;
mod schema;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StructArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType as ArrowType, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use arrow_select::filter::filter_record_batch;
use arrow_select::zip::zip;
use bytes::Bytes;
use chrono::Utc;
use delta_kernel::expressions::MapToStructOptions;
use delta_kernel::schema::{DataType, SchemaRef};
use delta_kernel::{KernelError, KernelResult, Snapshot};
use krishiv_io::io::Upload;
use krishiv_memory::ConsumerHandle;
use object_store::path::Path;

use self::reconcile::{Expiry, Reconciler, action, child};
use self::schema::AddColumns;
use super::now_ms;
use crate::engine::DeltaEngine;
use crate::engine::columnar::{format, format_options};
use crate::engine::data::KrishivEngineData;
use crate::engine::eval::json::{parse_json, to_json};
use crate::engine::eval::partition::map_to_struct;
use crate::engine::eval::types::{conform, select_by_name};
use crate::engine::eval::{Ctx, arrow_err};
use crate::engine::schema::to_arrow_schema;
use crate::error::to_kernel;

/// `delta.deletedFileRetentionDuration` when the table does not set it.
const TOMBSTONE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The age from which a staged checkpoint is no running writer's: far past the time budget of a
/// checkpoint.
const STAGING_AGE_MS: i64 = 24 * 60 * 60 * 1000;

const LAST_CHECKPOINT: &str = "_last_checkpoint";

/// What was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Written {
    /// The rows of the file, one for each action.
    pub(super) actions: u64,
    pub(super) adds: u64,
    pub(super) bytes: u64,
}

/// Writes the checkpoint of `snapshot` and points `_last_checkpoint` at it, unless the log
/// already has a checkpoint of that version (`None`). Runs on the log pool.
///
/// # Errors
/// A failed read or write, the memory budget, or the engine's cancellation. The log then has no
/// new checkpoint, or a complete one `_last_checkpoint` does not name yet.
pub(super) fn write(engine: &DeltaEngine, snapshot: &Snapshot) -> KernelResult<Option<Written>> {
    let version = snapshot.version();
    if snapshot.log_segment().checkpoint_version == Some(version) {
        return Ok(None);
    }
    let file = write_file(engine, snapshot)?;
    write_hint(engine, version, &file)?;
    sweep(engine)?;
    Ok(Some(file))
}

/// The path of `name` in the table's `_delta_log`.
fn log_path(engine: &DeltaEngine, name: &str) -> KernelResult<Path> {
    let url = engine
        .table_root()
        .join("_delta_log/")
        .and_then(|u| u.join(name))
        .map_err(|e| KernelError::generic(e.to_string()))?;
    engine.root().confine(&url).map_err(to_kernel)
}

fn expiry(snapshot: &Snapshot) -> Expiry {
    let now = now_ms();
    let before = |d: Duration| now.saturating_sub(i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    let props = snapshot.table_properties();
    Expiry {
        tombstones: before(
            props
                .deleted_file_retention_duration
                .unwrap_or(TOMBSTONE_RETENTION),
        ),
        transactions: props.set_transaction_retention_duration.map(before),
    }
}

/// Writes the checkpoint file. An error drops the upload, which removes what was staged.
fn write_file(engine: &DeltaEngine, snapshot: &Snapshot) -> KernelResult<Written> {
    let columns = AddColumns::of(snapshot, engine)?;
    let read = columns.read_schema()?;
    let rows = Rows {
        ctx: Ctx {
            limits: *engine.limits(),
        },
        file: Arc::new(to_arrow_schema(columns.file_schema()?.as_ref())?),
        read_arrow: Arc::new(to_arrow_schema(&read)?),
        read: Arc::clone(&read),
        columns,
    };
    let pool = engine
        .io()
        .memory_pool()
        .or_else(|| engine.io().runtime_memory().cloned());
    let budget = pool.map(|p| ConsumerHandle::register(p, "delta checkpoint", None).reservation());
    let mut reconciler = Reconciler::new(expiry(snapshot), budget);

    let name = format!("{:020}.checkpoint.parquet", snapshot.version());
    let path = log_path(engine, &name)?;
    let shared = engine.shared();
    let mut upload = engine
        .io()
        .upload(engine.store(), path)
        .map_err(to_kernel)?;
    let format = format().map_err(to_kernel)?;
    let options = format_options().map_err(to_kernel)?;
    let mut encoder = shared.block_on(async {
        format
            .writer(engine.io(), Arc::clone(&rows.file), &options)
            .await
            .map_err(|e| e.into_error(&name))
    })?;
    let send = |upload: &mut Upload, bytes: Bytes| {
        shared.block_on_to_completion(async { upload.write(bytes).await })
    };
    let failed = |e: krishiv_io::FormatError| to_kernel(e.into_error(&name));

    for batch in snapshot.log_segment().read_actions(engine, read)? {
        engine.check_cancelled()?;
        let batch = batch?;
        let log = batch.is_log_batch;
        let actions =
            rows.read(&KrishivEngineData::from_engine_data(batch.actions)?.into_batch())?;
        let keep = reconciler.keep(&actions, log)?;
        if keep.true_count() == 0 {
            continue;
        }
        let kept = filter_record_batch(&actions, &keep).map_err(arrow_err)?;
        encoder.write(&rows.write(&kept)?).map_err(failed)?;
        while let Some(bytes) = encoder.take_bytes() {
            send(&mut upload, bytes)?;
        }
    }
    if !reconciler.complete() {
        return Err(KernelError::generic(format!(
            "the log up to version {} has no protocol or no metadata",
            snapshot.version()
        )));
    }
    while let Some(bytes) = encoder.take_bytes() {
        send(&mut upload, bytes)?;
    }
    let tail = encoder.finish().map_err(failed)?.tail;
    send(&mut upload, tail)?;
    let bytes = shared.block_on_to_completion(upload.finish())?;
    Ok(Written {
        actions: reconciler.actions,
        adds: reconciler.adds,
        bytes,
    })
}

/// Writes `_last_checkpoint` for the file of `version`, unless it names a newer checkpoint. It
/// has no `checksum`: the field is optional, and a reader checks one only when it is there.
fn write_hint(engine: &DeltaEngine, version: u64, file: &Written) -> KernelResult<()> {
    let path = log_path(engine, LAST_CHECKPOINT)?;
    let hint = serde_json::json!({
        "version": version,
        "size": file.actions,
        "sizeInBytes": file.bytes,
        "numOfAddFiles": file.adds,
    });
    let shared = engine.shared();
    let (io, store) = (engine.io(), engine.store());
    let now = shared.block_on(io.get_object(store, &path))?;
    // A put dropped on cancellation may still land, so it runs to completion.
    shared.block_on_to_completion(async {
        // A hint that does not read is replaced: readers ignore it as well.
        let newer = now
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .and_then(|v| v.get("version")?.as_u64())
            .is_some_and(|v| v > version);
        if newer {
            return Ok(());
        }
        io.put_object(store, &path, Bytes::from(hint.to_string()))
            .await
    })
}

/// Removes what checkpoint writers that died left staged in the log directory.
fn sweep(engine: &DeltaEngine) -> KernelResult<()> {
    let dir = log_path(engine, "")?;
    let before = now_ms() - STAGING_AGE_MS;
    let clean = engine.shared().block_on(async {
        Ok(engine
            .io()
            .sweep_staging(engine.store(), &dir, move |name, at| {
                at.with_timezone(&Utc).timestamp_millis() < before && is_staged_checkpoint(name)
            })
            .await)
    })?;
    if !clean {
        tracing::debug!(
            table = %engine.table_root(),
            "staging files of old Delta checkpoints could not all be removed"
        );
    }
    Ok(())
}

/// Whether `name` is what a local store calls a classic checkpoint, or the hint, that it is still
/// writing.
fn is_staged_checkpoint(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let Some((base, n)) = name.rsplit_once('#') else {
        return false;
    };
    digits(n)
        && (base == LAST_CHECKPOINT
            || base
                .strip_suffix(".checkpoint.parquet")
                .is_some_and(|v| v.len() == 20 && digits(v)))
}

/// Turns batches of the log into rows of the file.
struct Rows {
    ctx: Ctx,
    columns: AddColumns,
    read: SchemaRef,
    read_arrow: ArrowSchemaRef,
    file: ArrowSchemaRef,
}

impl Rows {
    /// `batch` with exactly the columns and types of the read schema.
    fn read(&self, batch: &RecordBatch) -> KernelResult<RecordBatch> {
        let expected = DataType::from(self.read.as_ref().clone());
        let picked = select_by_name(Arc::new(StructArray::from(batch.clone())), &expected)?;
        let target = ArrowType::Struct(self.read_arrow.fields().clone());
        let array = conform(&picked, &target)?;
        batch_of(&self.read_arrow, array.as_struct())
    }

    /// The rows of the file for `batch`, whose rows are all kept.
    fn write(&self, batch: &RecordBatch) -> KernelResult<RecordBatch> {
        let columns = self
            .file
            .fields()
            .iter()
            .map(|f| {
                let from = action(batch, f.name())?;
                let ArrowType::Struct(fields) = f.data_type() else {
                    return Err(KernelError::generic("an action column is not a struct"));
                };
                let columns = fields
                    .iter()
                    .map(|c| {
                        let column = match c.name().as_str() {
                            "dataChange" => no_data_change(from),
                            "stats" => self.stats(from)?,
                            "stats_parsed" => self.stats_parsed(from)?,
                            "partitionValues_parsed" => self.partitions(from)?,
                            name => Arc::clone(child(from, name)?),
                        };
                        conform(&column, c.data_type())
                    })
                    .collect::<KernelResult<Vec<_>>>()?;
                let out = StructArray::try_new(fields.clone(), columns, from.nulls().cloned())
                    .map_err(arrow_err)?;
                Ok(Arc::new(out) as ArrayRef)
            })
            .collect::<KernelResult<Vec<_>>>()?;
        RecordBatch::try_new(Arc::clone(&self.file), columns).map_err(arrow_err)
    }

    /// The JSON statistics of `add`, from the typed ones where a row has only those.
    fn stats(&self, add: &StructArray) -> KernelResult<ArrayRef> {
        let json = child(add, "stats")?;
        let parsed = child(add, "stats_parsed")?;
        coalesce(json, parsed, || to_json(parsed))
    }

    /// The typed statistics of `add`, from the JSON ones where a row has only those.
    fn stats_parsed(&self, add: &StructArray) -> KernelResult<ArrayRef> {
        let parsed = child(add, "stats_parsed")?;
        let json = child(add, "stats")?;
        coalesce(parsed, json, || {
            conform(&self.parse_stats(json)?, parsed.data_type())
        })
    }

    /// `ParseJson` gives NULL for every row of a batch with one text that does not parse. That
    /// text's own row alone is to be NULL, so such a batch is parsed again in halves.
    fn parse_stats(&self, json: &ArrayRef) -> KernelResult<ArrayRef> {
        let out = parse_json(&self.ctx, json, &self.columns.stats)?;
        let lost = json.null_count() < json.len() && out.null_count() == out.len();
        if !lost || json.len() <= 1 {
            return Ok(out);
        }
        let half = json.len() / 2;
        let a = self.parse_stats(&json.slice(0, half))?;
        let b = self.parse_stats(&json.slice(half, json.len() - half))?;
        arrow_select::concat::concat(&[a.as_ref(), b.as_ref()]).map_err(arrow_err)
    }

    /// The typed partition values of `add`.
    fn partitions(&self, add: &StructArray) -> KernelResult<ArrayRef> {
        let parsed = child(add, "partitionValues_parsed")?;
        let values = child(add, "partitionValues")?;
        let Some(schema) = &self.columns.partitions else {
            return Ok(Arc::clone(parsed));
        };
        coalesce(parsed, values, || {
            let made = map_to_struct(values, schema, &MapToStructOptions::default())?;
            conform(&made, parsed.data_type())
        })
    }
}

fn batch_of(schema: &Arc<ArrowSchema>, rows: &StructArray) -> KernelResult<RecordBatch> {
    RecordBatch::try_new(Arc::clone(schema), rows.columns().to_vec()).map_err(arrow_err)
}

/// `false` for every action: nothing in a checkpoint changes data.
fn no_data_change(action: &StructArray) -> ArrayRef {
    let nulls = action.nulls().cloned();
    Arc::new(BooleanArray::new(
        BooleanBuffer::new_unset(action.len()),
        nulls,
    ))
}

/// `first`, and where it is NULL and `source` is not, the value `make` derives from `source`.
fn coalesce(
    first: &ArrayRef,
    source: &ArrayRef,
    make: impl FnOnce() -> KernelResult<ArrayRef>,
) -> KernelResult<ArrayRef> {
    let derive: BooleanArray = (0..first.len())
        .map(|i| Some(first.is_null(i) && source.is_valid(i)))
        .collect();
    if derive.true_count() == 0 {
        return Ok(Arc::clone(first));
    }
    zip(&derive, &make()?, first).map_err(arrow_err)
}
