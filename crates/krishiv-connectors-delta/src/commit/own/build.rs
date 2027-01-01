// SPDX-License-Identifier: Apache-2.0
//! The actions of a commit file, built by Krishiv (design note `0.4-delta-own-commit` §2).
//!
//! One batch per kind of action, in the kernel's order: `commitInfo`, `protocol`, `metaData`,
//! `add`, `txn`, `remove`, the `remove` and `add` pairs of files with a new deletion vector, then
//! `cdc`. Each batch has one struct column named after its action, the shape
//! [`crate::engine::json::encode`] writes as one JSON line per row.
//!
//! The kernel's own refusals are kept here, because no kernel transaction checks these commits:
//! removes on an append-only table, a change-data-feed commit that adds and removes files without
//! change files, deletion vectors where they are off, two `txn` actions of one application.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StructArray};
use arrow_schema::{ArrowError, DataType as ArrowType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::actions::{LOG_METADATA_SCHEMA, LOG_PROTOCOL_SCHEMA, get_commit_schema};
use delta_kernel::expressions::{MapData, Scalar, StructData};
use delta_kernel::schema::{DataType, MapType, StructField, StructType};
use delta_kernel::table_features::TableFeature;
use delta_kernel::{Engine, FilteredEngineData, KernelError, KernelResult, Snapshot};
use krishiv_common::error::{DeltaCannotModifyAppendOnly, KrishivError};
use serde_json::Value;

use crate::commit::actions::{self, Injected, OnIct, Restore};
use crate::commit::committer::{cube_columns, flag, parse};
use crate::commit::fence::FenceTxn;
use crate::commit::run::Prepared;
use crate::commit::{
    StagedRemoves, WRITE_ID_TAG, idempotency_app_id, ingest_app_id, with_record_counts,
};
use crate::engine::KrishivEngineData;
use crate::engine::eval::create_many;
use crate::engine::eval::expr::extract_column;
use crate::engine::eval::json::to_json;
use crate::error::from_kernel;
use crate::optimize::plan::Cube;

/// What a commit's actions need besides the snapshot and the prepared commit.
#[derive(Debug, Clone)]
pub(in crate::commit) struct Stamp {
    /// The attempt's time, in milliseconds since the epoch.
    pub(in crate::commit) now_ms: i64,
    /// The snapshot's in-commit timestamp: set exactly when the table has them enabled.
    pub(in crate::commit) previous_ict: Option<i64>,
    /// The modification time of the snapshot's commit file, in milliseconds since the epoch:
    /// read only by a commit that turns in-commit timestamps on. `None`: that file is gone.
    pub(in crate::commit) previous_file_ms: Option<i64>,
    /// `commitInfo.txnId`: one per attempt that builds new bytes.
    pub(in crate::commit) txn_id: String,
}

/// The property with the first version that has an in-commit timestamp.
const ICT_VERSION_KEY: &str = "delta.inCommitTimestampEnablementVersion";
/// The property with that version's in-commit timestamp.
const ICT_TIMESTAMP_KEY: &str = "delta.inCommitTimestampEnablementTimestamp";

/// The actions of `p` committed on `snapshot`, in the commit file's order. The commit's version is
/// the one after `snapshot`'s.
///
/// `engine` only parses Krishiv's own actions with its JSON handler; nothing is read or written.
///
/// # Errors
/// The refusals of [`actions::prepare`]; `DELTA_CANNOT_MODIFY_APPEND_ONLY`; an internal error for
/// a staging the statements never make (see the module).
pub(in crate::commit) fn build(
    engine: &dyn Engine,
    snapshot: &Snapshot,
    p: &Prepared,
    stamp: &Stamp,
) -> Result<Vec<RecordBatch>, KrishivError> {
    let table = p.staged.table.as_str();
    let mut injected = actions::prepare(snapshot, &p.staged, OnIct::Enable)?;
    let removes_rows = !p.staged.removes.is_empty() || !p.staged.dv_descriptors.is_empty();
    if removes_rows
        && p.staged.operation.data_change()
        && snapshot.table_properties().append_only == Some(true)
    {
        return Err(DeltaCannotModifyAppendOnly {
            table_name: table.to_owned(),
            config: "delta.appendOnly".to_owned(),
        }
        .into());
    }
    let ict = in_commit_timestamp(stamp, &injected);
    check(snapshot, p, &injected)
        .and_then(|()| mark_enablement(snapshot, &mut injected, ict))
        .and_then(|()| all_actions(engine, p, stamp, ict, &injected))
        .map_err(|e| from_kernel(&e, table))
}

/// The commit's in-commit timestamp, for a table that has them or gets them in this commit: the
/// attempt's time, and always later than the version before. When this commit turns them on, that
/// version's time is its file's, as readers take it for versions before the enablement.
fn in_commit_timestamp(stamp: &Stamp, injected: &Injected) -> Option<i64> {
    let previous = if injected.enables_ict {
        stamp.previous_file_ms
    } else {
        Some(stamp.previous_ict?)
    };
    let after = previous.map_or(stamp.now_ms, |ms| ms.saturating_add(1));
    Some(stamp.now_ms.max(after))
}

/// Writes the version and time of the enablement into the metadata of a commit that turns
/// in-commit timestamps on, over any the table kept from an earlier enablement. Readers search
/// the versions before it by file time and the others by in-commit timestamp. Each attempt does
/// this for its own version.
fn mark_enablement(
    snapshot: &Snapshot,
    injected: &mut Injected,
    ict: Option<i64>,
) -> KernelResult<()> {
    if !injected.enables_ict {
        return Ok(());
    }
    let configuration = injected
        .metadata
        .as_mut()
        .and_then(|m| m.pointer_mut("/metaData/configuration"))
        .and_then(Value::as_object_mut);
    let (Some(configuration), Some(ict)) = (configuration, ict) else {
        return Err(internal(
            "in-commit timestamps turned on without a metaData that says so",
        ));
    };
    let version = snapshot.version().saturating_add(1);
    configuration.insert(ICT_VERSION_KEY.to_owned(), version.to_string().into());
    configuration.insert(ICT_TIMESTAMP_KEY.to_owned(), ict.to_string().into());
    Ok(())
}

/// The refusals that only a caller's bug reaches.
fn check(snapshot: &Snapshot, p: &Prepared, injected: &Injected) -> KernelResult<()> {
    let staged = &p.staged;
    if !staged.actions.schema_ops.is_empty() {
        return Err(internal(
            "kernel schema operations are committed by the kernel's transaction",
        ));
    }
    let removes_rows = !staged.removes.is_empty() || !staged.dv_descriptors.is_empty();
    let properties = snapshot.table_properties();
    if removes_rows
        && (!staged.adds.is_empty()
            || (staged.actions.restore.as_ref()).is_some_and(Restore::has_files))
        && injected.cdc.is_empty()
        && staged.operation.data_change()
        && properties.enable_change_data_feed == Some(true)
    {
        return Err(internal(
            "a commit that adds and removes files of a change-data-feed table has no change files",
        ));
    }
    if !staged.dv_descriptors.is_empty()
        && !(snapshot
            .table_configuration()
            .is_feature_supported(&TableFeature::DeletionVectors)
            && properties.enable_deletion_vectors == Some(true))
    {
        return Err(internal("deletion vectors are not enabled on the table"));
    }
    Ok(())
}

fn all_actions(
    engine: &dyn Engine,
    p: &Prepared,
    stamp: &Stamp,
    ict: Option<i64>,
    injected: &Injected,
) -> KernelResult<Vec<RecordBatch>> {
    let staged = &p.staged;
    let data_change = staged.operation.data_change();
    let mut out = vec![commit_info(p, stamp, ict, injected)?];
    if let Some(protocol) = &injected.protocol {
        let schema = LOG_PROTOCOL_SCHEMA.clone();
        out.push(parsed(parse(engine, &[protocol], schema))?);
    }
    if let Some(metadata) = &injected.metadata {
        let schema = LOG_METADATA_SCHEMA.clone();
        out.push(parsed(parse(engine, &[metadata], schema))?);
    }
    for adds in &staged.adds {
        out.push(add(adds, data_change, &injected.cubes)?);
    }
    for adds in staged.actions.restore.iter().flat_map(|r| &r.adds) {
        out.push(add_again(&selected(adds)?, data_change)?);
    }
    out.extend(txns(p, stamp)?);
    for r in &staged.removes {
        // As on the kernel's path: a removed file keeps only its record count.
        let rows = with_record_counts(&selected(r)?).map_err(|e| internal(e.to_string()))?;
        out.push(remove(&rows, data_change, stamp)?);
    }
    out.extend(vector_updates(p, data_change, stamp)?);
    if !injected.cdc.is_empty() {
        let lines: Vec<&Value> = injected.cdc.iter().collect();
        let schema = get_commit_schema().project(&["cdc"])?;
        out.push(parsed(parse(engine, &lines, schema))?);
    }
    Ok(out)
}

fn internal(message: impl Into<String>) -> KernelError {
    KernelError::internal_error(format!("a Delta commit: {}", message.into()))
}

fn arrow(e: &ArrowError) -> KernelError {
    internal(e.to_string())
}

/// The batch of actions [`parse`] made (it selects every row).
fn parsed(data: KernelResult<FilteredEngineData>) -> KernelResult<RecordBatch> {
    let (data, _) = data?.into_parts();
    Ok(KrishivEngineData::from_engine_data(data)?.into_batch())
}

/// The fields of one action, in the order they are written.
#[derive(Default)]
struct Fields {
    fields: Vec<Field>,
    columns: Vec<ArrayRef>,
}

impl Fields {
    fn push(&mut self, name: &str, column: ArrayRef) {
        self.fields
            .push(Field::new(name, column.data_type().clone(), true));
        self.columns.push(column);
    }

    /// The batch of these fields as the action `name`.
    fn action(self, name: &str) -> KernelResult<RecordBatch> {
        let row =
            StructArray::try_new(self.fields.into(), self.columns, None).map_err(|e| arrow(&e))?;
        wrap(name, row)
    }
}

/// `rows` as the single column `name`.
fn wrap(name: &str, rows: StructArray) -> KernelResult<RecordBatch> {
    let field = Field::new(name, rows.data_type().clone(), false);
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(rows)])
        .map_err(|e| arrow(&e))
}

/// The column at `path` of `batch`.
fn column(batch: &RecordBatch, path: &[&str]) -> KernelResult<ArrayRef> {
    let path: Vec<String> = path.iter().map(|&s| s.to_owned()).collect();
    extract_column(batch, &path)
}

/// `value` in each of `rows` rows.
fn all(value: bool, rows: usize) -> ArrayRef {
    Arc::new(BooleanArray::from(vec![value; rows]))
}

/// A string to string map scalar.
fn map(entries: impl IntoIterator<Item = (String, Option<String>)>) -> KernelResult<Scalar> {
    let entries = entries.into_iter().map(|(k, v)| {
        let v = v.map_or(Scalar::Null(DataType::STRING), Scalar::String);
        (Scalar::String(k), v)
    });
    Ok(Scalar::Map(MapData::try_new(string_map(), entries)?))
}

fn string_map() -> MapType {
    MapType::new(DataType::STRING, DataType::STRING, true)
}

/// `commitInfo.operationParameters` and its type: a map of strings, or a struct when a parameter
/// is one Delta writes as a JSON boolean ([`flag`]).
fn parameters(entries: &[(String, Option<String>)]) -> KernelResult<(DataType, Scalar)> {
    if !entries.iter().any(|(k, v)| flag(k, v.as_deref()).is_some()) {
        return Ok((string_map().into(), map(entries.iter().cloned())?));
    }
    let (fields, values): (Vec<_>, Vec<_>) = entries
        .iter()
        .map(|(k, v)| match (flag(k, v.as_deref()), v) {
            (Some(flag), _) => (
                StructField::nullable(k, DataType::BOOLEAN),
                Scalar::Boolean(flag),
            ),
            (None, Some(v)) => (
                StructField::nullable(k, DataType::STRING),
                Scalar::String(v.clone()),
            ),
            (None, None) => (
                StructField::nullable(k, DataType::STRING),
                Scalar::Null(DataType::STRING),
            ),
        })
        .unzip();
    let data_type = DataType::try_struct_type(fields.clone())?;
    Ok((
        data_type,
        Scalar::Struct(StructData::try_new(fields, values)?),
    ))
}

/// The `commitInfo` action. `inCommitTimestamp` is its first field when the table has in-commit
/// timestamps, as the protocol asks. `kernelVersion` is left out: the kernel builds nothing here.
fn commit_info(
    p: &Prepared,
    stamp: &Stamp,
    ict: Option<i64>,
    injected: &Injected,
) -> KernelResult<RecordBatch> {
    let staged = &p.staged;
    let mut fields = Vec::new();
    let mut row = Vec::new();
    let mut put = |name: &str, data_type: DataType, value: Scalar| {
        fields.push(StructField::nullable(name, data_type));
        row.push(value);
    };
    let text = |s: &str| Scalar::String(s.to_owned());

    if let Some(ict) = ict {
        put("inCommitTimestamp", DataType::LONG, Scalar::Long(ict));
    }
    put("timestamp", DataType::LONG, Scalar::Long(stamp.now_ms));
    let operation = staged.operation.kernel();
    put("operation", DataType::STRING, text(operation.as_str()));
    let (parameters_type, parameters) = parameters(&staged.operation_parameters)?;
    put("operationParameters", parameters_type, parameters);
    if !staged.operation_metrics.is_empty() {
        let metrics = map(staged.operation_metrics.iter().cloned())?;
        put("operationMetrics", string_map().into(), metrics);
    }
    let read_version = i64::try_from(p.read_version)
        .map_err(|_| internal("the read version does not fit a long"))?;
    put("readVersion", DataType::LONG, Scalar::Long(read_version));
    let isolation = text(staged.operation.isolation_level());
    put("isolationLevel", DataType::STRING, isolation);
    let blind = Scalar::Boolean(is_blind_append(p, injected));
    put("isBlindAppend", DataType::BOOLEAN, blind);
    put("engineInfo", DataType::STRING, text(&p.engine_info));
    put("txnId", DataType::STRING, text(&stamp.txn_id));
    let sink_tags = staged.sink.iter().flat_map(|s| s.tags.iter().cloned());
    let tags = std::iter::once((WRITE_ID_TAG.to_owned(), staged.write_id.clone()))
        .chain(sink_tags)
        .map(|(k, v)| (k, Some(v)));
    put("tags", string_map().into(), map(tags)?);
    if let Some(m) = &staged.user_metadata {
        put("userMetadata", DataType::STRING, text(m));
    }

    let rows = create_many(&StructType::new_unchecked(fields), &[row])?;
    wrap("commitInfo", rows.into())
}

/// `commitInfo.isBlindAppend` as delta-spark writes it: the commit reads nothing of the table and
/// removes no row. A streaming sink's append and a metadata-only commit are blind appends
/// (`own-commit/OWN-COMMIT-blind.json`), unlike in [`Prepared::blind_append`], which the conflict
/// checker reads.
fn is_blind_append(p: &Prepared, injected: &Injected) -> bool {
    let staged = &p.staged;
    staged.removes.is_empty()
        && staged.dv_descriptors.is_empty()
        && injected.cdc.is_empty()
        && !staged.read_set.reads_table()
}

/// The `add` actions of files the write path made, those of liquid clustering with their `cubes`.
fn add(
    files: &RecordBatch,
    data_change: bool,
    cubes: &HashMap<String, Cube>,
) -> KernelResult<RecordBatch> {
    let mut f = Fields::default();
    for name in ["path", "partitionValues", "size", "modificationTime"] {
        let c = column(files, &[name])?;
        if c.null_count() > 0 {
            return Err(internal(format!("an added file without `{name}`")));
        }
        f.push(name, c);
    }
    f.push("dataChange", all(data_change, files.num_rows()));
    f.push("stats", to_json(&column(files, &["stats"])?)?);
    if !cubes.is_empty() {
        let paths = utf8(&column(files, &["path"])?)?;
        for (name, column) in cube_columns(paths.as_string::<i32>(), cubes)? {
            f.push(name, column);
        }
    }
    f.action("add")
}

/// The `add` actions of the scan rows `rows`, files an earlier version of the table held, as they
/// were there.
fn add_again(rows: &RecordBatch, data_change: bool) -> KernelResult<RecordBatch> {
    let mut f = Fields::default();
    let constant = |name| column(rows, &["fileConstantValues", name]);
    for (name, values) in [
        ("path", column(rows, &["path"])?),
        ("partitionValues", constant("partitionValues")?),
        ("size", column(rows, &["size"])?),
        ("modificationTime", column(rows, &["modificationTime"])?),
    ] {
        if values.null_count() > 0 {
            return Err(internal(format!("a restored file without `{name}`")));
        }
        f.push(name, values);
    }
    f.push("dataChange", all(data_change, rows.num_rows()));
    f.push("stats", stats(rows)?);
    f.push("tags", constant("tags")?);
    f.push("deletionVector", column(rows, &["deletionVector"])?);
    for name in ["baseRowId", "defaultRowCommitVersion", "clusteringProvider"] {
        f.push(name, constant(name)?);
    }
    f.action("add")
}

/// The `txn` actions, in the kernel path's order: the idempotency key's, the push-ingest marks',
/// the streaming sink's, its writer's, then its fence's.
fn txns(p: &Prepared, stamp: &Stamp) -> KernelResult<Option<RecordBatch>> {
    let key = p.staged.idempotency_key.as_deref();
    let ids: Vec<(String, i64)> = key
        .map(|k| (idempotency_app_id(k), 1))
        .into_iter()
        .chain(
            p.staged
                .ingest_marks
                .iter()
                .map(|m| (ingest_app_id(m.stream()), m.offset())),
        )
        .chain(p.staged.sink.iter().flat_map(|s| {
            let writer = s.writer.as_ref().map(|w| (w.app_id(), w.stamp()));
            let fence = s.fence.iter().flat_map(FenceTxn::txns).cloned();
            std::iter::once((s.app_id.clone(), s.version))
                .chain(writer)
                .chain(fence)
        }))
        .collect();
    if ids.is_empty() {
        return Ok(None);
    }
    let mut seen = HashSet::new();
    if let Some((app, _)) = ids.iter().find(|(app, _)| !seen.insert(app.as_str())) {
        return Err(internal(format!("two `txn` actions of `{app}`")));
    }
    let schema = StructType::new_unchecked([
        StructField::not_null("appId", DataType::STRING),
        StructField::not_null("version", DataType::LONG),
        StructField::nullable("lastUpdated", DataType::LONG),
    ]);
    let rows: Vec<Vec<Scalar>> = ids
        .into_iter()
        .map(|(app, version)| {
            vec![
                Scalar::String(app),
                Scalar::Long(version),
                Scalar::Long(stamp.now_ms),
            ]
        })
        .collect();
    wrap("txn", create_many(&schema, &rows)?.into()).map(Some)
}

/// The selected rows of `r`; rows past the end of the selection are selected, as in the kernel.
fn selected(r: &StagedRemoves) -> KernelResult<RecordBatch> {
    let rows = r.scan_rows.num_rows();
    if r.selection.len() > rows {
        return Err(internal("a selection longer than its scan rows"));
    }
    let mut selection = r.selection.clone();
    selection.resize(rows, true);
    filter_record_batch(&r.scan_rows, &BooleanArray::from(selection)).map_err(|e| arrow(&e))
}

/// The stats text of scan rows: the log's, else the parsed stats of a checkpoint as JSON.
fn stats(rows: &RecordBatch) -> KernelResult<ArrayRef> {
    let text = utf8(&column(rows, &["stats"])?)?;
    if rows.schema().column_with_name("stats_parsed").is_none() || text.null_count() == 0 {
        return Ok(text);
    }
    let from_parsed = utf8(&to_json(&column(rows, &["stats_parsed"])?)?)?;
    let has_text = arrow_arith::boolean::is_not_null(&text).map_err(|e| arrow(&e))?;
    arrow_select::zip::zip(&has_text, &text, &from_parsed).map_err(|e| arrow(&e))
}

fn utf8(a: &ArrayRef) -> KernelResult<ArrayRef> {
    arrow_cast::cast(a, &ArrowType::Utf8).map_err(|e| arrow(&e))
}

/// The `remove` actions of the scan rows `rows`.
fn remove(rows: &RecordBatch, data_change: bool, stamp: &Stamp) -> KernelResult<RecordBatch> {
    let n = rows.num_rows();
    let path = column(rows, &["path"])?;
    if path.null_count() > 0 {
        return Err(internal("a removed row that is no file"));
    }
    let size = column(rows, &["size"])?;
    let values = column(rows, &["fileConstantValues", "partitionValues"])?;
    let extended: BooleanArray = (0..n)
        .map(|i| Some(size.is_valid(i) && values.is_valid(i)))
        .collect();

    let mut f = Fields::default();
    f.push("path", path);
    let deleted = Int64Array::from(vec![stamp.now_ms; n]);
    f.push("deletionTimestamp", Arc::new(deleted));
    f.push("dataChange", all(data_change, n));
    f.push("extendedFileMetadata", Arc::new(extended));
    f.push("partitionValues", values);
    f.push("size", size);
    f.push("stats", stats(rows)?);
    f.push("tags", column(rows, &["fileConstantValues", "tags"])?);
    f.push("deletionVector", column(rows, &["deletionVector"])?);
    for name in ["baseRowId", "defaultRowCommitVersion"] {
        f.push(name, column(rows, &["fileConstantValues", name])?);
    }
    f.action("remove")
}

/// The files that get a new deletion vector: a `remove` of each with its old vector, then an
/// `add` of each with the new one and stats whose bounds are no longer tight.
fn vector_updates(
    p: &Prepared,
    data_change: bool,
    stamp: &Stamp,
) -> KernelResult<Vec<RecordBatch>> {
    let vectors = &p.staged.dv_descriptors;
    if vectors.is_empty() {
        return Ok(Vec::new());
    }
    let mut removes = Vec::new();
    let mut adds = Vec::new();
    let mut matched = 0;
    for r in &p.staged.dv_updates {
        let rows = selected(r)?;
        let paths = utf8(&column(&rows, &["path"])?)?;
        let updated: BooleanArray = paths
            .as_string::<i32>()
            .iter()
            .map(|path| Some(path.is_some_and(|path| vectors.contains_key(path))))
            .collect();
        let rows = filter_record_batch(&rows, &updated).map_err(|e| arrow(&e))?;
        if rows.num_rows() == 0 {
            continue;
        }
        matched += rows.num_rows();
        removes.push(remove(&rows, data_change, stamp)?);
        adds.push(add_with_vector(&rows, vectors, data_change)?);
    }
    if matched != vectors.len() {
        return Err(internal(format!(
            "{} deletion vectors for {matched} files",
            vectors.len()
        )));
    }
    removes.append(&mut adds);
    Ok(removes)
}

/// The `add` actions of the scan rows `rows` with their new deletion vectors.
fn add_with_vector(
    rows: &RecordBatch,
    vectors: &HashMap<String, DeletionVectorDescriptor>,
    data_change: bool,
) -> KernelResult<RecordBatch> {
    let paths = utf8(&column(rows, &["path"])?)?;
    let texts = stats(rows)?;
    let vector_fields = [
        StructField::not_null("storageType", DataType::STRING),
        StructField::not_null("pathOrInlineDv", DataType::STRING),
        StructField::nullable("offset", DataType::INTEGER),
        StructField::not_null("sizeInBytes", DataType::INTEGER),
        StructField::not_null("cardinality", DataType::LONG),
    ];
    let mut replaced = Vec::with_capacity(rows.num_rows());
    let files = paths.as_string::<i32>().iter();
    for (path, text) in files.zip(texts.as_string::<i32>().iter()) {
        let path = path.unwrap_or_default();
        let v = vectors
            .get(path)
            .ok_or_else(|| internal(format!("no deletion vector for `{path}`")))?;
        let vector = StructData::try_new(
            vector_fields.to_vec(),
            vec![
                Scalar::String(v.storage_type.to_string()),
                Scalar::String(v.path_or_inline_dv.clone()),
                v.offset
                    .map_or(Scalar::Null(DataType::INTEGER), Scalar::Integer),
                Scalar::Integer(v.size_in_bytes),
                Scalar::Long(v.cardinality),
            ],
        )?;
        let text = wide_bounds(path, text)?;
        replaced.push(vec![Scalar::Struct(vector), Scalar::String(text)]);
    }
    let schema = StructType::new_unchecked([
        StructField::not_null("deletionVector", DataType::try_struct_type(vector_fields)?),
        StructField::not_null("stats", DataType::STRING),
    ]);
    let replaced = create_many(&schema, &replaced)?;

    let mut f = Fields::default();
    f.push("path", column(rows, &["path"])?);
    let values = column(rows, &["fileConstantValues", "partitionValues"])?;
    f.push("partitionValues", values);
    f.push("size", column(rows, &["size"])?);
    f.push("modificationTime", column(rows, &["modificationTime"])?);
    f.push("dataChange", all(data_change, rows.num_rows()));
    f.push("stats", column(&replaced, &["stats"])?);
    f.push("tags", column(rows, &["fileConstantValues", "tags"])?);
    f.push("deletionVector", column(&replaced, &["deletionVector"])?);
    for name in ["baseRowId", "defaultRowCommitVersion", "clusteringProvider"] {
        f.push(name, column(rows, &["fileConstantValues", name])?);
    }
    f.action("add")
}

/// The stats `text` of the file `path` with `tightBounds` false: rows of the file are deleted, so
/// its bounds may be of rows that are gone. A deletion vector needs `numRecords`.
fn wide_bounds(path: &str, text: Option<&str>) -> KernelResult<String> {
    let bad = |what: &str| {
        KernelError::generic(format!("a deletion vector for {path}, whose stats {what}"))
    };
    let text = text.ok_or_else(|| bad("are missing"))?;
    let mut parsed: Value = serde_json::from_str(text).map_err(|_| bad("are not JSON"))?;
    let object = parsed
        .as_object_mut()
        .ok_or_else(|| bad("are not a JSON object"))?;
    if object.get("numRecords").and_then(Value::as_u64).is_none() {
        return Err(bad("have no `numRecords`"));
    }
    if object.get("tightBounds") == Some(&Value::Bool(false)) {
        return Ok(text.to_owned());
    }
    object.insert("tightBounds".to_owned(), Value::Bool(false));
    Ok(parsed.to_string())
}
