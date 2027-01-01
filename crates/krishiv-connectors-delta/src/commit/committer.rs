// SPDX-License-Identifier: Apache-2.0
//! The committer that writes Krishiv's own actions into a kernel transaction's commit file
//! (design note `0.4-delta-actions` §2.1, §3.2).
//!
//! It implements the kernel's public [`Committer`] trait the way `FileSystemCommitter` does (one
//! `put_if_absent` of the published commit file; an existing file is a conflict) and writes, in
//! order: the kernel's `commitInfo` (always its first batch, §2.2), the injected `protocol`, the
//! injected `metaData`, the rest of the kernel's actions, then the injected `cdc` actions. An
//! iterator whose first batch is not `commitInfo` is an internal error with nothing written.
//!
//! The injected actions were checked by [`super::actions::prepare`] before the attempt. They are
//! parsed into action batches with the engine's JSON handler against the kernel's own log
//! schemas, so the file holds exactly what a reader expects.
//!
//! The kernel writes neither the `tags` nor the `clusteringProvider` of an `add`, so the committer
//! puts those of liquid clustering on the kernel's own `add` batches ([`Injected::cubes`]).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use delta_kernel::actions::{LOG_METADATA_SCHEMA, LOG_PROTOCOL_SCHEMA, get_commit_schema};
use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator,
};
use serde_json::Value;

use super::actions::Injected;
use crate::engine::KrishivEngineData;
use crate::engine::eval::arrow_err;
use crate::optimize::files::{CUBE_COLUMNS_TAG, CUBE_ID_TAG, LIQUID};
use crate::optimize::plan::Cube;

/// A kernel committer that adds [`Injected`] actions to the commit file (see the module).
#[derive(Debug, Clone)]
pub(crate) struct KrishivCommitter {
    injected: Injected,
    /// The commit only rearranges files (`OPTIMIZE`, `REORG`).
    rearranges: bool,
}

impl KrishivCommitter {
    /// A committer writing `injected` beside the kernel's actions; with `rearranges` the
    /// commitInfo says that the commit is no blind append.
    pub(crate) fn new(injected: Injected, rearranges: bool) -> Self {
        Self {
            injected,
            rearranges,
        }
    }
}

/// A committer that notes when the kernel hands it the commit: an error of a transaction whose
/// committer was never called comes before the put.
pub(super) struct Marked {
    inner: Box<dyn Committer>,
    called: Arc<AtomicBool>,
}

impl Marked {
    /// `inner`, setting `called` when its commit starts.
    pub(super) fn new(inner: Box<dyn Committer>, called: Arc<AtomicBool>) -> Self {
        Self { inner, called }
    }
}

impl Committer for Marked {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.called.store(true, Ordering::Release);
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// The action an action batch carries: its single top-level column's name.
fn action_name(data: &FilteredEngineData) -> KernelResult<String> {
    let batch = KrishivEngineData::batch_of(data.data())?;
    Ok(batch
        .schema()
        .fields()
        .first()
        .map(|f| f.name().clone())
        .unwrap_or_default())
}

/// `lines` parsed into one action batch against `schema`.
pub(super) fn parse(
    engine: &dyn Engine,
    lines: &[&Value],
    schema: SchemaRef,
) -> KernelResult<FilteredEngineData> {
    let texts = lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| KernelError::generic(format!("an injected Delta action: {e}")))?;
    let strings = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "json",
            ArrowType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(texts))],
    )
    .map_err(|e| KernelError::generic(format!("an injected Delta action: {e}")))?;
    let parsed = engine
        .json_handler()
        .parse_json(Box::new(KrishivEngineData::new(strings)), schema)?;
    Ok(FilteredEngineData::with_all_rows_selected(parsed))
}

/// The `tags` and `clusteringProvider` columns of the added files `paths`: null for a file
/// without a cube.
pub(super) fn cube_columns(
    paths: &StringArray,
    cubes: &HashMap<String, Cube>,
) -> KernelResult<[(&'static str, ArrayRef); 2]> {
    let mut tags = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    let mut providers = StringBuilder::new();
    for path in paths {
        let cube = path.and_then(|p| cubes.get(p));
        if let Some(cube) = cube {
            let columns = serde_json::to_string(&cube.columns)
                .map_err(|e| KernelError::generic(format!("a cube's columns: {e}")))?;
            tags.keys().append_value(CUBE_ID_TAG);
            tags.values().append_value(&cube.id);
            tags.keys().append_value(CUBE_COLUMNS_TAG);
            tags.values().append_value(columns);
        }
        tags.append(cube.is_some()).map_err(arrow_err)?;
        providers.append_option(cube.map(|_| LIQUID));
    }
    Ok([
        ("tags", Arc::new(tags.finish())),
        ("clusteringProvider", Arc::new(providers.finish())),
    ])
}

/// `data` with the cubes of its added files as their `tags` and `clusteringProvider`; anything
/// but a batch of `add` actions is returned as it is.
fn with_cubes(
    data: FilteredEngineData,
    cubes: &HashMap<String, Cube>,
) -> KernelResult<FilteredEngineData> {
    if action_name(&data)? != "add" {
        return Ok(data);
    }
    let broken = |what: &str| KernelError::internal_error(format!("the kernel's add batch {what}"));
    let batch = KrishivEngineData::batch_of(data.data())?;
    let adds = batch
        .column(0)
        .as_struct_opt()
        .ok_or_else(|| broken("is not a struct"))?;
    let paths = adds
        .column_by_name("path")
        .and_then(|c| c.as_string_opt::<i32>())
        .ok_or_else(|| broken("has no path"))?;
    if adds.column_by_name("tags").is_some() || adds.column_by_name("clusteringProvider").is_some()
    {
        return Err(broken("already has tags or a clusteringProvider"));
    }
    let (mut fields, mut columns, nulls) = (
        adds.fields().iter().cloned().collect::<Vec<_>>(),
        adds.columns().to_vec(),
        adds.nulls().cloned(),
    );
    for (name, column) in cube_columns(paths, cubes)? {
        fields.push(Arc::new(Field::new(name, column.data_type().clone(), true)));
        columns.push(column);
    }
    let adds = StructArray::try_new(fields.into(), columns, nulls).map_err(arrow_err)?;
    let schema = Schema::new(vec![Field::new("add", adds.data_type().clone(), true)]);
    let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(adds)]).map_err(arrow_err)?;
    FilteredEngineData::try_new(
        Box::new(KrishivEngineData::new(batch)),
        data.selection_vector().to_vec(),
    )
}

/// The operation parameters Delta writes as JSON booleans: the kernel's are strings only.
const FLAG_PARAMETERS: [&str; 3] = ["auto", "isFull", "applyPurge"];

/// The value of the operation parameter `key` when it is one of [`FLAG_PARAMETERS`].
pub(super) fn flag(key: &str, value: Option<&str>) -> Option<bool> {
    value
        .filter(|_| FLAG_PARAMETERS.contains(&key))
        .and_then(|v| v.parse().ok())
}

/// The `commitInfo` batch with `operationParameters` as a struct whose [`FLAG_PARAMETERS`] are
/// booleans, so the log holds `"auto":false` as delta-spark's does; a commit without such a
/// parameter is returned as it is.
fn with_flags(data: FilteredEngineData) -> KernelResult<FilteredEngineData> {
    let batch = KrishivEngineData::batch_of(data.data())?;
    let Some(info) = batch.column(0).as_struct_opt() else {
        return Ok(data);
    };
    let Some((at, parameters)) = info
        .fields()
        .iter()
        .position(|f| f.name() == "operationParameters")
        .and_then(|at| Some((at, info.column(at).as_map_opt()?)))
    else {
        return Ok(data);
    };
    if parameters.len() != 1 || parameters.is_null(0) {
        return Ok(data);
    }
    let entries = parameters.value(0);
    let (Some(keys), Some(values)) = (
        entries.column(0).as_string_opt::<i32>(),
        entries.column(1).as_string_opt::<i32>(),
    ) else {
        return Ok(data);
    };
    if !keys.iter().flatten().any(|k| FLAG_PARAMETERS.contains(&k)) {
        return Ok(data);
    }
    let mut typed_fields = Vec::with_capacity(keys.len());
    let mut typed: Vec<ArrayRef> = Vec::with_capacity(keys.len());
    for (key, value) in keys.iter().zip(values) {
        let key = key.ok_or_else(|| KernelError::internal_error("a parameter without a name"))?;
        let column: ArrayRef = match flag(key, value) {
            Some(flag) => Arc::new(BooleanArray::from(vec![flag])),
            None => Arc::new(StringArray::from(vec![value])),
        };
        typed_fields.push(Field::new(key, column.data_type().clone(), true));
        typed.push(column);
    }
    let typed = StructArray::try_new(typed_fields.into(), typed, None).map_err(arrow_err)?;
    with_info_column(&data, info, at, Arc::new(typed))
}

/// The `commitInfo` batch with `isBlindAppend: false`, as delta-spark writes it for a commit
/// that rearranges files; the kernel leaves it null for every commit that is not a blind append.
fn not_blind(data: &FilteredEngineData) -> KernelResult<FilteredEngineData> {
    let broken = || KernelError::internal_error("a commitInfo action without isBlindAppend");
    let batch = KrishivEngineData::batch_of(data.data())?;
    let info = batch.column(0).as_struct_opt().ok_or_else(broken)?;
    let at = info
        .fields()
        .iter()
        .position(|f| f.name() == "isBlindAppend")
        .ok_or_else(broken)?;
    let column = Arc::new(BooleanArray::from(vec![false; info.len()]));
    with_info_column(data, info, at, column)
}

/// The `commitInfo` batch `data`, whose action is `info`, with the field at `at` replaced by
/// `column`.
fn with_info_column(
    data: &FilteredEngineData,
    info: &StructArray,
    at: usize,
    column: ArrayRef,
) -> KernelResult<FilteredEngineData> {
    let mut fields = info.fields().iter().cloned().collect::<Vec<_>>();
    let mut columns = info.columns().to_vec();
    if let (Some(field), Some(old)) = (fields.get_mut(at), columns.get_mut(at)) {
        *field = Arc::new(Field::new(field.name(), column.data_type().clone(), true));
        *old = column;
    }
    let info =
        StructArray::try_new(fields.into(), columns, info.nulls().cloned()).map_err(arrow_err)?;
    let schema = Schema::new(vec![Field::new(
        "commitInfo",
        info.data_type().clone(),
        true,
    )]);
    let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(info)]).map_err(arrow_err)?;
    FilteredEngineData::try_new(
        Box::new(KrishivEngineData::new(batch)),
        data.selection_vector().to_vec(),
    )
}

impl Committer for KrishivCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let mut actions = actions;
        let first = actions
            .next()
            .transpose()?
            .ok_or_else(|| KernelError::internal_error("a Delta commit without actions"))?;
        if action_name(&first)? != "commitInfo" {
            return Err(KernelError::internal_error(
                "the kernel's first commit batch is not commitInfo: Krishiv's actions are not injected",
            ));
        }
        let first = if self.rearranges {
            not_blind(&first)?
        } else {
            first
        };
        let injected = &self.injected;
        let mut head = vec![with_flags(first)?];
        if let Some(p) = &injected.protocol {
            head.push(parse(engine, &[p], LOG_PROTOCOL_SCHEMA.clone())?);
        }
        if let Some(m) = &injected.metadata {
            head.push(parse(engine, &[m], LOG_METADATA_SCHEMA.clone())?);
        }
        let mut tail = Vec::new();
        if !injected.cdc.is_empty() {
            let schema = get_commit_schema().project(&["cdc"])?;
            tail.push(parse(
                engine,
                &injected.cdc.iter().collect::<Vec<_>>(),
                schema,
            )?);
        }
        let all = head
            .into_iter()
            .map(Ok)
            .chain(actions.map(|data| {
                let data = data?;
                if injected.cubes.is_empty() {
                    return Ok(data);
                }
                with_cubes(data, &injected.cubes)
            }))
            .chain(tail.into_iter().map(Ok));
        let path = commit_metadata.published_commit_path()?;
        match engine
            .json_handler()
            .write_json_file(&path, Box::new(all), false)
        {
            Ok(size) => Ok(CommitResponse::Committed {
                file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), size),
            }),
            Err(KernelError::FileAlreadyExists(_)) => Ok(CommitResponse::Conflict {
                version: commit_metadata.version(),
            }),
            Err(e) => Err(e),
        }
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        if publish_metadata.commits_to_publish().is_empty() {
            Ok(())
        } else {
            Err(KernelError::generic(
                "Krishiv's Delta committer does not publish catalog commits",
            ))
        }
    }
}
