// SPDX-License-Identifier: Apache-2.0
//! The commit of a replace (`CREATE OR REPLACE TABLE`, `REPLACE TABLE`, with or without a query):
//! one commit `readVersion + 1` holding the new table's metaData, its files and a remove of every
//! file of the snapshot the statement read, as delta-spark writes it.
//!
//! delta_kernel 0.30.1 cannot replace a table's metadata (its update builder only evolves a
//! schema additively), so a replace is built from two kernel transactions:
//! - a **create** of the new table, built through [`ReplaceBuild`] (which shows the kernel an
//!   empty `_delta_log/`), so its write context, physical names, field ids and metaData (a new
//!   table id) are the new table's; it commits through [`ReplaceCommitter`];
//! - an **update** of the read snapshot that removes all its files, committed through
//!   [`Capture`], which writes nothing and keeps the actions: its commitInfo (with `readVersion`,
//!   the in-commit timestamp and the operation's parameters and metrics) and its removes.
//!
//! [`ReplaceCommitter`] then writes the update's commitInfo (operation renamed), the protocol only
//! when the new table needs more than the read snapshot's ([`ProtocolSummary::union`]: never a
//! downgrade), the create's metaData and adds, and the update's removes, put-if-absent at
//! `readVersion + 1`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType as ArrowType, Field, Fields};
use bytes::Bytes;
use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::{
    CancellationTokenRef, Engine, EvaluationHandler, FileMeta, FileSlice, FilteredEngineData,
    JsonHandler, KernelError, KernelResult, KernelResultIterator, KernelResultIteratorStatic,
    ParquetHandler, StorageHandler,
};
use url::Url;

use crate::clustering;
use crate::engine::{DeltaEngine, KrishivEngineData};

/// An Arrow error as the kernel's.
#[expect(clippy::needless_pass_by_value, reason = "used as a map_err function")]
fn arrow(e: arrow_schema::ArrowError) -> KernelError {
    KernelError::generic(format!("a replace's action batch: {e}"))
}

/// The `_delta_log/` URL of the table at `root`.
pub(super) fn log_url(root: &Url) -> KernelResult<Url> {
    Ok(root.join("_delta_log/")?)
}

/// The commit file of `version` under the table at `root`.
pub(super) fn commit_url(root: &Url, version: u64) -> KernelResult<Url> {
    Ok(log_url(root)?.join(&format!("{version:020}.json"))?)
}

/// The action an action batch carries: its single top-level column's name.
pub(super) fn action_name(data: &FilteredEngineData) -> KernelResult<String> {
    let batch = KrishivEngineData::batch_of(data.data())?;
    Ok(batch
        .schema()
        .fields()
        .first()
        .map(|f| f.name().clone())
        .unwrap_or_default())
}

/// The actions an update transaction on the read snapshot would commit; it writes nothing.
#[derive(Default, Clone)]
pub(crate) struct Capture {
    caught: Arc<Mutex<Vec<FilteredEngineData>>>,
}

impl Capture {
    /// The committer to give the update transaction; [`Self::take`] gives its actions after
    /// its `commit`.
    pub(crate) fn committer(&self) -> Box<dyn Committer> {
        Box::new(self.clone())
    }

    /// The commitInfo and removes the update transaction committed.
    ///
    /// # Errors
    /// The kernel's, or an internal error without a commitInfo.
    pub(crate) fn take(&self) -> KernelResult<Captured> {
        let caught =
            std::mem::take(&mut *self.caught.lock().unwrap_or_else(PoisonError::into_inner));
        let mut commit_info = None;
        let mut removes = Vec::new();
        for data in caught {
            match action_name(&data)?.as_str() {
                "commitInfo" => commit_info = Some(data),
                "remove" => removes.push(data),
                other => {
                    return Err(KernelError::internal_error(format!(
                        "a replace's remove transaction committed a {other} action"
                    )));
                }
            }
        }
        let commit_info = commit_info.ok_or_else(|| {
            KernelError::internal_error("a replace's remove transaction had no commitInfo")
        })?;
        Ok(Captured {
            commit_info,
            removes,
        })
    }
}

impl std::fmt::Debug for Capture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Capture").finish_non_exhaustive()
    }
}

impl Committer for Capture {
    fn commit(
        &self,
        _engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let actions = actions.collect::<KernelResult<Vec<_>>>()?;
        self.caught
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(actions);
        // Nothing is written: the kernel sees a conflict and builds no post-commit snapshot.
        Ok(CommitResponse::Conflict {
            version: commit_metadata.version(),
        })
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

impl std::fmt::Debug for Captured {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Captured")
            .field("removes", &self.removes.len())
            .finish_non_exhaustive()
    }
}

/// What [`Capture`] kept.
pub(crate) struct Captured {
    commit_info: FilteredEngineData,
    removes: Vec<FilteredEngineData>,
}

/// What a replace commits beside the create's actions, set once the files are written.
pub(crate) struct ReplaceParts {
    /// The update's commitInfo with the replace's operation name.
    pub(crate) commit_info: RecordBatch,
    /// The update's removes.
    pub(crate) removes: Vec<FilteredEngineData>,
}

impl std::fmt::Debug for ReplaceParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplaceParts")
            .field("removes", &self.removes.len())
            .finish_non_exhaustive()
    }
}

/// The `metaData` action `data` with its `description` set to `description` (kept when
/// `None`) and the properties `stored` added to its `configuration`: the kernel's create writes
/// no description, where delta-spark writes the table's comment, and refuses those properties
/// ([`crate::properties`]).
///
/// # Errors
/// A `metaData` batch without a `description` string or a `configuration` map column.
fn with_table_metadata(
    data: FilteredEngineData,
    description: Option<&str>,
    stored: &BTreeMap<String, String>,
) -> KernelResult<FilteredEngineData> {
    let data = if stored.is_empty() {
        data
    } else {
        let batch = KrishivEngineData::batch_of(data.data())?;
        let batch = crate::properties::with_stored(batch, stored)?;
        FilteredEngineData::with_all_rows_selected(Box::new(KrishivEngineData::new(batch)))
    };
    let Some(text) = description else {
        return Ok(data);
    };
    let text = Arc::new(StringArray::from(vec![text])) as ArrayRef;
    with_fields(&data, vec![("description", text)])
}

/// What the metaData of an `overwriteSchema` commit keeps of the table's: delta-spark's
/// `updateMetadata` copies the read metadata, where a replace starts a new table.
#[derive(Debug, Clone)]
pub(crate) struct KeptMetadata {
    pub(crate) id: String,
    pub(crate) name: Option<String>,
    pub(crate) created_time: Option<i64>,
}

impl KeptMetadata {
    /// The `metaData` action `data` with these fields.
    fn applied(&self, data: &FilteredEngineData) -> KernelResult<FilteredEngineData> {
        with_fields(
            data,
            vec![
                (
                    "id",
                    Arc::new(StringArray::from(vec![self.id.as_str()])) as ArrayRef,
                ),
                (
                    "name",
                    Arc::new(StringArray::from(vec![self.name.as_deref()])) as ArrayRef,
                ),
                (
                    "createdTime",
                    Arc::new(Int64Array::from(vec![self.created_time])) as ArrayRef,
                ),
            ],
        )
    }
}

/// The one-row `metaData` action `data` with the named fields set to `values`.
fn with_fields(
    data: &FilteredEngineData,
    values: Vec<(&str, ArrayRef)>,
) -> KernelResult<FilteredEngineData> {
    let bad = || KernelError::internal_error("a metaData action without an expected column");
    let batch = KrishivEngineData::batch_of(data.data())?;
    let meta = batch.column(0).as_struct_opt().ok_or_else(bad)?;
    let (fields, mut columns, nulls) = meta.clone().into_parts();
    for (name, value) in values {
        let at = fields
            .iter()
            .position(|f| f.name() == name)
            .ok_or_else(bad)?;
        columns[at] = value;
    }
    let meta = StructArray::try_new(fields, columns, nulls).map_err(arrow)?;
    let batch = RecordBatch::from(
        StructArray::try_new(
            batch.schema().fields().clone(),
            vec![Arc::new(meta) as ArrayRef],
            None,
        )
        .map_err(arrow)?,
    );
    Ok(FilteredEngineData::with_all_rows_selected(Box::new(
        KrishivEngineData::new(batch),
    )))
}

/// The `protocol` action `data` of a create as delta-spark writes it
/// ([`crate::commit::protocol::for_new_table`]) when the table also supports
/// `allowColumnDefaults` or is clustered; `data` as it is otherwise.
fn new_table_protocol(
    data: FilteredEngineData,
    column_defaults: bool,
    clustered: bool,
) -> KernelResult<FilteredEngineData> {
    if !column_defaults && !clustered {
        return Ok(data);
    }
    let add: &[&str] = if column_defaults {
        &["allowColumnDefaults"]
    } else {
        &[]
    };
    let batch = KrishivEngineData::batch_of(data.data())?;
    let protocol = ProtocolSummary::of_batch(batch)?.for_new_table(add)?;
    Ok(FilteredEngineData::with_all_rows_selected(Box::new(
        KrishivEngineData::new(protocol.to_batch(batch)?),
    )))
}

/// The clustering `domainMetadata` action `data` of a create with the `domainName` delta-spark
/// writes in its configuration, which the kernel's create leaves out; any other domain as it is.
fn with_domain_name(data: FilteredEngineData) -> KernelResult<FilteredEngineData> {
    let bad = || KernelError::internal_error("a domainMetadata action that is not a struct batch");
    let arrow = |e: arrow_schema::ArrowError| {
        KernelError::internal_error(format!("a clustering domain action: {e}"))
    };
    let batch = KrishivEngineData::batch_of(data.data())?;
    let action = batch.column(0).as_struct_opt().ok_or_else(bad)?;
    let text = |name: &str| -> KernelResult<String> {
        let column = action.column_by_name(name).ok_or_else(bad)?;
        let column = arrow_cast::cast(column, &ArrowType::Utf8).map_err(arrow)?;
        Ok(column.as_string::<i32>().value(0).to_owned())
    };
    if text("domain")? != clustering::DOMAIN {
        return Ok(data);
    }
    let mut configuration: serde_json::Value = serde_json::from_str(&text("configuration")?)
        .map_err(|e| KernelError::internal_error(format!("a clustering domain: {e}")))?;
    configuration["domainName"] = clustering::DOMAIN.into();
    let at = action
        .fields()
        .iter()
        .position(|f| f.name() == "configuration")
        .ok_or_else(bad)?;
    let mut columns = action.columns().to_vec();
    columns[at] = arrow_cast::cast(
        &StringArray::from(vec![configuration.to_string()]),
        columns[at].data_type(),
    )
    .map_err(arrow)?;
    let action = StructArray::try_new(action.fields().clone(), columns, action.nulls().cloned())
        .map_err(arrow)?;
    let batch = RecordBatch::try_new(batch.schema(), vec![Arc::new(action)]).map_err(arrow)?;
    Ok(FilteredEngineData::with_all_rows_selected(Box::new(
        KrishivEngineData::new(batch),
    )))
}

/// The kernel's file-system committer of a new table's version 0, with what the kernel's create
/// cannot write: the table's comment as the `description` of the `metaData`, the properties it
/// refuses in its `configuration`, the
/// `allowColumnDefaults` writer feature in the `protocol` (the kernel's create accepts no
/// `delta.feature.allowColumnDefaults`), and for a clustered table delta-spark's `protocol` and
/// the `domainName` in its clustering domain.
#[derive(Debug)]
pub(crate) struct DescribedCommitter {
    inner: delta_kernel::committer::FileSystemCommitter,
    description: Option<String>,
    stored: BTreeMap<String, String>,
    column_defaults: bool,
    clustered: bool,
}

impl DescribedCommitter {
    /// The committer of a create whose table has the comment `description`, the properties
    /// `stored` beside the kernel's and, with `column_defaults`, the `allowColumnDefaults`
    /// feature; `clustered` when the create has `CLUSTER BY` columns.
    pub(crate) fn new(
        description: Option<String>,
        stored: BTreeMap<String, String>,
        column_defaults: bool,
        clustered: bool,
    ) -> Self {
        Self {
            inner: delta_kernel::committer::FileSystemCommitter::new(),
            description,
            stored,
            column_defaults,
            clustered,
        }
    }
}

impl Committer for DescribedCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let description = self.description.clone();
        let stored = self.stored.clone();
        let column_defaults = self.column_defaults;
        let clustered = self.clustered;
        let actions = actions.map(move |data| {
            let data = data?;
            match action_name(&data)?.as_str() {
                "metaData" => with_table_metadata(data, description.as_deref(), &stored),
                "protocol" => new_table_protocol(data, column_defaults, clustered),
                "domainMetadata" => with_domain_name(data),
                _ => Ok(data),
            }
        });
        self.inner
            .commit(engine, Box::new(actions), commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// The one-row `domainMetadata` action of a table that is no longer clustered.
fn unclustered() -> KernelResult<RecordBatch> {
    let configuration = clustering::configuration(std::iter::empty());
    let fields = Fields::from(vec![
        Field::new("domain", ArrowType::Utf8, false),
        Field::new("configuration", ArrowType::Utf8, false),
        Field::new("removed", ArrowType::Boolean, false),
    ]);
    let action = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(vec![clustering::DOMAIN])) as ArrayRef,
            Arc::new(StringArray::from(vec![configuration])),
            Arc::new(BooleanArray::from(vec![false])),
        ],
        None,
    )
    .map_err(arrow)?;
    let field = Field::new("domainMetadata", ArrowType::Struct(fields), false);
    RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![field])),
        vec![Arc::new(action)],
    )
    .map_err(arrow)
}

/// The state [`ReplaceCommitter`] shares with the write that built it.
#[derive(Debug)]
pub(crate) struct ReplaceState {
    root: Url,
    read_version: u64,
    read_protocol: ProtocolSummary,
    description: Option<String>,
    /// The new table's properties the kernel's create refuses ([`crate::properties`]).
    stored: BTreeMap<String, String>,
    /// The new table supports `allowColumnDefaults` (the kernel's create cannot say so).
    column_defaults: bool,
    /// Set for an `overwriteSchema` commit: the table stays the same table.
    kept: Option<KeptMetadata>,
    /// The old table is liquid clustered and the new one is not: the commit empties the
    /// `delta.clustering` domain.
    unclusters: bool,
    parts: Mutex<Option<ReplaceParts>>,
    landed: AtomicBool,
}

impl ReplaceState {
    /// The state of a replace of the table at `root` read at `read_version` with
    /// `read_protocol`; with `column_defaults` the new table supports `allowColumnDefaults`,
    /// with `unclusters` the commit empties the old table's clustering domain; `kept` is what
    /// the metaData keeps of the read table's.
    #[expect(
        clippy::too_many_arguments,
        reason = "what the replace read and what the new table keeps, each passed once"
    )]
    pub(crate) fn new(
        root: Url,
        read_version: u64,
        read_protocol: ProtocolSummary,
        description: Option<String>,
        stored: BTreeMap<String, String>,
        column_defaults: bool,
        kept: Option<KeptMetadata>,
        unclusters: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            read_version,
            read_protocol,
            description,
            stored,
            column_defaults,
            kept,
            unclusters,
            parts: Mutex::new(None),
            landed: AtomicBool::new(false),
        })
    }

    /// The version the replace commits.
    #[must_use]
    pub(crate) fn version(&self) -> u64 {
        self.read_version + 1
    }

    /// The version the statement read.
    #[must_use]
    pub(crate) fn read_version(&self) -> u64 {
        self.read_version
    }

    /// Sets the actions the commit adds to the create's, from the update's `captured`
    /// actions with the commitInfo's operation set to `operation`.
    ///
    /// # Errors
    /// A commitInfo that is not a one-row struct batch.
    pub(crate) fn set_parts(&self, captured: Captured, operation: &str) -> KernelResult<()> {
        let info = KrishivEngineData::batch_of(captured.commit_info.data())?;
        let commit_info = rename_operation(info, operation)?;
        *self.parts.lock().unwrap_or_else(PoisonError::into_inner) = Some(ReplaceParts {
            commit_info,
            removes: captured.removes,
        });
        Ok(())
    }

    /// Whether the commit file was written: the kernel's post-commit step fails after a
    /// replace (it builds a version-0 snapshot for a create), which does not undo it.
    #[must_use]
    pub(crate) fn landed(&self) -> bool {
        self.landed.load(Ordering::Acquire)
    }
}

/// `batch` (one `commitInfo` struct column) with its `operation` field set to `operation`.
fn rename_operation(batch: &RecordBatch, operation: &str) -> KernelResult<RecordBatch> {
    let bad = || KernelError::internal_error("a replace's commitInfo is not a struct batch");
    if batch.num_columns() != 1 || batch.num_rows() != 1 {
        return Err(bad());
    }
    let info = batch.column(0).as_struct_opt().ok_or_else(bad)?;
    let (fields, mut columns, nulls) = info.clone().into_parts();
    let at = fields
        .iter()
        .position(|f| f.name() == "operation")
        .ok_or_else(bad)?;
    columns[at] = Arc::new(StringArray::from(vec![operation])) as ArrayRef;
    let fields = Fields::from(
        fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                if i == at {
                    Arc::new(Field::new("operation", ArrowType::Utf8, true))
                } else {
                    Arc::clone(f)
                }
            })
            .collect::<Vec<_>>(),
    );
    let info = StructArray::try_new(fields, columns, nulls).map_err(arrow)?;
    Ok(RecordBatch::from(
        StructArray::try_new(
            batch.schema().fields().clone(),
            vec![Arc::new(info) as ArrayRef],
            None,
        )
        .map_err(arrow)?,
    ))
}

/// The committer of a replace's create transaction (see the module).
#[derive(Debug)]
pub(crate) struct ReplaceCommitter(pub(crate) Arc<ReplaceState>);

impl Committer for ReplaceCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let state = &self.0;
        let parts = state
            .parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                KernelError::internal_error("a replace committed without its removes")
            })?;
        let mut out = vec![FilteredEngineData::with_all_rows_selected(Box::new(
            KrishivEngineData::new(parts.commit_info),
        ))];
        for data in actions {
            let data = data?;
            match action_name(&data)?.as_str() {
                // The update's commitInfo replaces the create's (no readVersion, `CREATE TABLE`).
                "commitInfo" => {}
                "protocol" => {
                    let batch = KrishivEngineData::batch_of(data.data())?;
                    let mut new = ProtocolSummary::of_batch(batch)?;
                    if state.column_defaults {
                        new = new.for_new_table(&["allowColumnDefaults"])?;
                    }
                    if let Some(union) = state.read_protocol.union(&new) {
                        out.push(FilteredEngineData::with_all_rows_selected(Box::new(
                            KrishivEngineData::new(union.to_batch(batch)?),
                        )));
                    }
                }
                "metaData" => {
                    let data =
                        with_table_metadata(data, state.description.as_deref(), &state.stored)?;
                    out.push(match &state.kept {
                        Some(kept) => kept.applied(&data)?,
                        None => data,
                    });
                }
                "domainMetadata" => out.push(with_domain_name(data)?),
                _ => out.push(data),
            }
        }
        if state.unclusters {
            out.push(FilteredEngineData::with_all_rows_selected(Box::new(
                KrishivEngineData::new(unclustered()?),
            )));
        }
        out.extend(parts.removes);
        let path = commit_url(&state.root, state.version())?;
        match engine
            .json_handler()
            .write_json_file(&path, Box::new(out.into_iter().map(Ok)), false)
        {
            Ok(size) => {
                state.landed.store(true, Ordering::Release);
                Ok(CommitResponse::Committed {
                    file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), size),
                })
            }
            Err(KernelError::FileAlreadyExists(_)) => Ok(CommitResponse::Conflict {
                version: state.version(),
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
                "a Delta replace does not publish catalog commits",
            ))
        }
    }
}

/// A protocol's versions and its effective features: the listed ones of a table-features
/// protocol, and the ones a legacy version implies (`PROTOCOL.md`, "Table Features").
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProtocolSummary {
    reader: i32,
    writer: i32,
    reader_features: BTreeSet<String>,
    writer_features: BTreeSet<String>,
}

/// The features a legacy writer version implies.
fn legacy_writer(version: i32) -> impl Iterator<Item = &'static str> {
    [
        (2, "appendOnly"),
        (2, "invariants"),
        (3, "checkConstraints"),
        (4, "changeDataFeed"),
        (4, "generatedColumns"),
        (5, "columnMapping"),
        (6, "identityColumns"),
    ]
    .into_iter()
    .filter(move |(v, _)| version >= *v)
    .map(|(_, f)| f)
}

impl ProtocolSummary {
    /// The protocol `(reader, writer)` with the listed features (`None`: legacy).
    pub(crate) fn new(
        reader: i32,
        writer: i32,
        reader_features: Option<Vec<String>>,
        writer_features: Option<Vec<String>>,
    ) -> Self {
        let reader_features = match reader_features {
            Some(f) if reader >= 3 => f.into_iter().collect(),
            _ if reader >= 2 => BTreeSet::from(["columnMapping".to_owned()]),
            _ => BTreeSet::new(),
        };
        let writer_features = match writer_features {
            Some(f) if writer >= 7 => f.into_iter().collect(),
            _ => legacy_writer(writer).map(str::to_owned).collect(),
        };
        Self {
            reader,
            writer,
            reader_features,
            writer_features,
        }
    }

    /// The protocol of `snapshot`.
    pub(crate) fn of_snapshot(snapshot: &delta_kernel::Snapshot) -> Self {
        let p = snapshot.table_configuration().protocol();
        let names = |f: Option<&[delta_kernel::table_features::TableFeature]>| {
            f.map(|f| f.iter().map(ToString::to_string).collect())
        };
        Self::new(
            p.min_reader_version(),
            p.min_writer_version(),
            names(p.reader_features()),
            names(p.writer_features()),
        )
    }

    /// This protocol (a new table's) with the features `add` supported too, in delta-spark's
    /// shape ([`crate::commit::protocol::for_new_table`]).
    ///
    /// # Errors
    /// A feature Krishiv cannot add to a protocol (an internal error).
    fn for_new_table(&self, add: &[&str]) -> KernelResult<Self> {
        let p = crate::commit::protocol::Protocol {
            reader: self.reader,
            writer: self.writer,
            reader_features: self.reader_features.clone(),
            writer_features: self.writer_features.clone(),
        };
        let out =
            crate::commit::protocol::for_new_table(&p, add).map_err(KernelError::internal_error)?;
        Ok(Self {
            reader: out.reader,
            writer: out.writer,
            reader_features: out.reader_features,
            writer_features: out.writer_features,
        })
    }

    /// The protocol in a `protocol` action batch.
    fn of_batch(batch: &RecordBatch) -> KernelResult<Self> {
        let bad = || KernelError::internal_error("a protocol action that is not a struct batch");
        let p = batch.column(0).as_struct_opt().ok_or_else(bad)?;
        let int = |name: &str| -> KernelResult<i32> {
            let c = p.column_by_name(name).ok_or_else(bad)?;
            let c = c.as_primitive_opt::<Int32Type>().ok_or_else(bad)?;
            Ok(if c.is_valid(0) { c.value(0) } else { 1 })
        };
        let list = |name: &str| -> KernelResult<Option<Vec<String>>> {
            let Some(c) = p.column_by_name(name) else {
                return Ok(None);
            };
            if c.is_null(0) {
                return Ok(None);
            }
            let l = c.as_list_opt::<i32>().ok_or_else(bad)?.value(0);
            let s = l.as_string_opt::<i32>().ok_or_else(bad)?;
            Ok(Some(s.iter().flatten().map(str::to_owned).collect()))
        };
        Ok(Self::new(
            int("minReaderVersion")?,
            int("minWriterVersion")?,
            list("readerFeatures")?,
            list("writerFeatures")?,
        ))
    }

    /// Whether every feature of `other` is one of this protocol's.
    fn covers(&self, other: &Self) -> bool {
        other.reader_features.is_subset(&self.reader_features)
            && other.writer_features.is_subset(&self.writer_features)
    }

    /// The protocol a replace writes when the read table has this one and the new table needs
    /// `new`: `None` when this one covers `new` (delta-spark writes no protocol then), else the
    /// union (the higher versions, every feature of both): a replace never drops a feature.
    pub(crate) fn union(&self, new: &Self) -> Option<Self> {
        if self.covers(new) {
            return None;
        }
        let reader = self.reader.max(new.reader);
        let writer = self.writer.max(new.writer);
        let mut reader_features: BTreeSet<String> = self
            .reader_features
            .union(&new.reader_features)
            .cloned()
            .collect();
        let mut writer_features: BTreeSet<String> = self
            .writer_features
            .union(&new.writer_features)
            .cloned()
            .collect();
        // A reader feature is a writer feature too.
        writer_features.extend(reader_features.iter().cloned());
        if reader < 3 {
            reader_features.clear();
        }
        Some(Self {
            reader,
            writer,
            reader_features,
            writer_features,
        })
    }

    /// The protocol as an action batch shaped as `like` (the create's protocol action).
    fn to_batch(&self, like: &RecordBatch) -> KernelResult<RecordBatch> {
        let bad = || KernelError::internal_error("a protocol action that is not a struct batch");
        let p = like.column(0).as_struct_opt().ok_or_else(bad)?;
        let list =
            |features: &BTreeSet<String>, listed: bool, name: &str| -> KernelResult<ArrayRef> {
                let field = p
                    .fields()
                    .find(name)
                    .map(|(_, f)| Arc::clone(f))
                    .ok_or_else(bad)?;
                let item = match field.data_type() {
                    ArrowType::List(item) => Arc::clone(item),
                    _ => return Err(bad()),
                };
                let mut b = ListBuilder::new(StringBuilder::new()).with_field(item);
                if listed {
                    for f in features {
                        b.values().append_value(f);
                    }
                    b.append(true);
                } else {
                    b.append_null();
                }
                Ok(Arc::new(b.finish()))
            };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![self.reader])),
            Arc::new(Int32Array::from(vec![self.writer])),
            list(&self.reader_features, self.reader >= 3, "readerFeatures")?,
            list(&self.writer_features, self.writer >= 7, "writerFeatures")?,
        ];
        let names = [
            "minReaderVersion",
            "minWriterVersion",
            "readerFeatures",
            "writerFeatures",
        ];
        let fields: Vec<_> = names
            .iter()
            .map(|n| {
                p.fields()
                    .find(n)
                    .map(|(_, f)| Arc::clone(f))
                    .ok_or_else(bad)
            })
            .collect::<KernelResult<_>>()?;
        let inner = StructArray::try_new(Fields::from(fields), columns, None).map_err(arrow)?;
        Ok(RecordBatch::from(
            StructArray::try_new(
                like.schema().fields().clone(),
                vec![Arc::new(inner) as ArrayRef],
                None,
            )
            .map_err(arrow)?,
        ))
    }
}

/// The engine a replace's create transaction is built with: the table's own engine, except
/// that listing `_delta_log/` finds nothing, so the kernel's create builder (which refuses a
/// table that exists) accepts it. Used only for `build`; the commit goes through the real
/// engine.
pub(crate) struct ReplaceBuild {
    engine: DeltaEngine,
    storage: Arc<dyn StorageHandler>,
}

impl ReplaceBuild {
    /// The build engine over `engine`.
    ///
    /// # Errors
    /// A table root that has no `_delta_log/` child URL.
    pub(crate) fn new(engine: &DeltaEngine) -> KernelResult<Self> {
        let log = log_url(engine.table_root())?;
        Ok(Self {
            engine: engine.clone(),
            storage: Arc::new(EmptyLog {
                inner: engine.storage(),
                log,
            }),
        })
    }
}

impl Engine for ReplaceBuild {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.engine.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        Arc::clone(&self.storage)
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.engine.json_handler()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.engine.parquet_handler()
    }
}

/// A storage handler whose listing of one directory (the log) is empty.
struct EmptyLog<S> {
    inner: Arc<S>,
    log: Url,
}

impl<S: StorageHandler> StorageHandler for EmptyLog<S> {
    fn list_from(&self, path: &Url) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        self.list_from_with_cancellation(path, None)
    }

    fn list_from_with_cancellation(
        &self,
        path: &Url,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<FileMeta>> {
        if path.as_str().starts_with(self.log.as_str()) {
            return Ok(Box::new(std::iter::empty()));
        }
        self.inner
            .list_from_with_cancellation(path, cancellation_token)
    }

    fn read_files(&self, files: Vec<FileSlice>) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        self.inner.read_files(files)
    }

    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<KernelResultIteratorStatic<Bytes>> {
        self.inner
            .read_files_with_cancellation(files, cancellation_token)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.inner.head(path)
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Option<Vec<String>> {
        Some(v.iter().map(|x| (*x).to_owned()).collect())
    }

    #[test]
    fn a_legacy_table_covers_an_empty_table_features_protocol() {
        let read = ProtocolSummary::new(1, 2, None, None);
        let new = ProtocolSummary::new(3, 7, s(&[]), s(&[]));
        assert_eq!(read.union(&new), None);
        let new = ProtocolSummary::new(1, 7, None, s(&["appendOnly", "invariants"]));
        assert_eq!(read.union(&new), None);
    }

    #[test]
    fn a_new_feature_upgrades_to_the_union() {
        let read = ProtocolSummary::new(1, 2, None, None);
        let new = ProtocolSummary::new(3, 7, s(&["deletionVectors"]), s(&["deletionVectors"]));
        let u = read.union(&new).expect("an upgrade");
        assert_eq!((u.reader, u.writer), (3, 7));
        assert_eq!(
            u.writer_features,
            ["appendOnly", "deletionVectors", "invariants"]
                .into_iter()
                .map(str::to_owned)
                .collect()
        );
        assert_eq!(u.reader_features.len(), 1);
    }

    #[test]
    fn a_replace_never_drops_a_feature() {
        let read = ProtocolSummary::new(3, 7, s(&["deletionVectors"]), s(&["deletionVectors"]));
        let new = ProtocolSummary::new(1, 4, None, None);
        let u = read.union(&new).expect("legacy 4 adds features");
        assert!(u.writer_features.contains("deletionVectors"));
        assert!(u.writer_features.contains("changeDataFeed"));
        assert!(u.reader_features.contains("deletionVectors"));
    }

    #[test]
    fn a_legacy_reader_two_without_reader_features_is_not_listed() {
        let read = ProtocolSummary::new(1, 2, None, None);
        let new = ProtocolSummary::new(1, 5, None, None);
        let u = read.union(&new).expect("column mapping writer");
        assert_eq!(u.reader, 1);
        assert!(u.reader_features.is_empty());
    }
}
