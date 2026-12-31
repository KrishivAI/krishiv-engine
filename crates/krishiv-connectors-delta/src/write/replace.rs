// SPDX-License-Identifier: Apache-2.0
//! The replace of a Delta table (`CREATE OR REPLACE TABLE`, `REPLACE TABLE`, with or without a
//! query; DataFrameWriterV2 `replace`/`createOrReplace`): its plan and its commit, built on
//! [`crate::commit::replace`]. One commit at `readVersion + 1`, as delta-spark 4.4.1 writes it
//! (Spark 4.2.0 run, 2026-12-03): the new table's metaData (a new id; schema,
//! partitioning and properties from the statement only), its files, a remove of every file of
//! the snapshot the statement read, no protocol unless the new table needs more.
//!
//! A DataFrame overwrite with `overwriteSchema` is the same commit under the operation `WRITE`
//! ([`ReplaceKind::OverwriteSchema`]): its metaData keeps the table's id, name, comment,
//! properties and creation time (`SCHEMA-EVOLUTION.json` `overwrite_schema`).

use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::FilteredEngineData;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::create_table::CreateTableTransaction;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};

use super::files::FileLimits;
use super::sink::{Failure, NewTable, Planned, create_builder, ready};
use crate::clustering;
use crate::commit::replace::{
    Capture, KeptMetadata, ProtocolSummary, ReplaceBuild, ReplaceCommitter, ReplaceState,
};
use crate::commit::{StagedRemoves, WRITE_ID_TAG, kernel_refuses, winner, with_record_counts};
use crate::engine::{DeltaEngine, KrishivEngineData};
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_create, check_write, table_operation};
use crate::table::DeltaTable;

/// Which write replaces the table.
#[derive(Debug, Clone, Copy)]
pub(super) enum ReplaceKind {
    /// `CREATE OR REPLACE TABLE`, `REPLACE TABLE`.
    Statement {
        /// `CREATE OR REPLACE` (else `REPLACE`).
        or_create: bool,
        /// A managed table (`operationParameters.isManaged`).
        managed: bool,
    },
    /// An overwrite with `overwriteSchema`: the same table with another schema and partitioning.
    OverwriteSchema {
        /// `mergeSchema` was given too (`operationParameters.canMergeSchema`).
        merge_schema: bool,
    },
}

/// A replace: the table the statement makes and the one it read.
#[derive(Debug)]
pub(super) struct Replace {
    pub(super) new: Arc<NewTable>,
    pub(super) old: DeltaTable,
    pub(super) kind: ReplaceKind,
}

impl Replace {
    /// delta-spark's operation name: `CREATE OR REPLACE TABLE` or `REPLACE TABLE`, with
    /// ` AS SELECT` when the statement has a query; `WRITE` for `overwriteSchema`.
    pub(super) fn operation(&self, query: bool) -> String {
        let head = match self.kind {
            ReplaceKind::OverwriteSchema { .. } => return "WRITE".to_owned(),
            ReplaceKind::Statement {
                or_create: true, ..
            } => "CREATE OR REPLACE TABLE",
            ReplaceKind::Statement { .. } => "REPLACE TABLE",
        };
        if query {
            format!("{head} AS SELECT")
        } else {
            head.to_owned()
        }
    }

    /// The metadata an `overwriteSchema` commit keeps; `None` for a statement.
    ///
    /// # Errors
    /// `DELTA_CANNOT_MODIFY_APPEND_ONLY`; `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a table
    /// whose kept properties the new schema would have to follow (column mapping, CHECK
    /// constraints) or whose removes need change files.
    fn kept(&self) -> Result<Option<KeptMetadata>, KrishivError> {
        if matches!(self.kind, ReplaceKind::Statement { .. }) {
            return Ok(None);
        }
        super::sink::append_only_refusal(&self.old)?;
        let snapshot = self.old.snapshot();
        let config = snapshot.table_configuration();
        let read = config.metadata();
        let clustered = config
            .protocol()
            .writer_features()
            .is_some_and(|f| f.iter().any(|f| f.to_string() == "clustering"));
        let what = if clustered {
            Some("liquid clustering")
        } else if config.column_mapping_mode() != ColumnMappingMode::None {
            Some("column mapping")
        } else if snapshot.table_properties().enable_change_data_feed == Some(true) {
            Some("change data feed enabled")
        } else if read
            .configuration()
            .keys()
            .any(|k| k.starts_with("delta.constraints."))
        {
            Some("CHECK constraints")
        } else {
            None
        };
        if let Some(what) = what {
            return Err(UnsupportedFeatureTableOperation {
                table_name: self.new.name.clone(),
                operation: format!("overwriteSchema on a Delta table with {what}"),
            }
            .into());
        }
        Ok(Some(KeptMetadata {
            id: read.id().to_owned(),
            name: read.name().map(str::to_owned),
            created_time: read.created_time(),
        }))
    }
}

/// The plan of a replace: the new table's create transaction, built as if the log were empty
/// and committed through [`ReplaceCommitter`]. The read snapshot must be writable and the new
/// table creatable; in-commit timestamps on either are refused by name. When `readVersion + 1`
/// already carries this write's id, a retried task finds [`Planned::Landed`].
pub(super) fn plan_replace(
    e: &DeltaEngine,
    rep: &Replace,
    write_id: &str,
    key: Option<&str>,
    user_metadata: Option<&str>,
    files: FileLimits,
) -> Result<Planned, KrishivError> {
    let new = &rep.new;
    let name = new.name.as_str();
    check_create(name, &new.properties, &new.schema)?;
    let snapshot = rep.old.snapshot();
    let protocol = WriteProtocol::of(snapshot);
    check_write(name, &protocol)?;
    // A replace still commits through the kernel.
    if kernel_refuses(&protocol.read, protocol.min_writer_version) {
        return Err(table_operation(name, "REPLACE TABLE"));
    }
    // A replace never drops a feature: the read table's `allowColumnDefaults` stays supported.
    let column_defaults = new.column_defaults
        || WriteProtocol::of(snapshot)
            .read
            .writer_features
            .is_some_and(|f| f.iter().any(|f| f == "allowColumnDefaults"));
    super::sink::check_defaults(new, column_defaults)?;
    let clustered = WriteProtocol::of(snapshot)
        .read
        .writer_features
        .is_some_and(|f| f.iter().any(|f| f == "clustering"));
    if clustered && !new.partition_columns.is_empty() {
        return Err(UnsupportedFeatureTableOperation {
            table_name: name.to_owned(),
            operation: format!(
                "{} with PARTITIONED BY on a liquid-clustered Delta table",
                rep.operation(false)
            ),
        }
        .into());
    }
    let ict = snapshot.table_properties().enable_in_commit_timestamps == Some(true)
        || new
            .properties
            .get("delta.enableInCommitTimestamps")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if ict {
        return Err(UnsupportedFeatureTableOperation {
            table_name: name.to_owned(),
            operation: format!(
                "{} on a Delta table with in-commit timestamps",
                rep.operation(false)
            ),
        }
        .into());
    }
    let kept = rep.kept()?;
    let kernel = |err: &delta_kernel::KernelError| from_kernel(err, name);
    // A replace without the clause leaves the old table's domain behind: it says so itself.
    let unclusters = new.cluster_by.is_empty()
        && clustering::read(e, snapshot)
            .map_err(|err| kernel(&err))?
            .is_some_and(|c| !c.is_empty());
    let state = ReplaceState::new(
        e.table_root().clone(),
        snapshot.version(),
        ProtocolSummary::of_snapshot(snapshot),
        new.description.clone(),
        crate::properties::stored(&new.properties),
        column_defaults,
        kept,
        unclusters,
    );
    if landed_at(e, state.version(), write_id, name)? {
        return Ok(Planned::Landed);
    }
    let build = ReplaceBuild::new(e).map_err(|err| kernel(&err))?;
    let txn = create_builder(new, write_id, user_metadata)?
        .build(&build, Box::new(ReplaceCommitter(Arc::clone(&state))))
        .map_err(|err| kernel(&err))?;
    let txn = match key {
        Some(k) => txn.with_transaction_id(crate::commit::idempotency_app_id(k), 1),
        None => txn,
    };
    ready(txn, new, files, Some(state))
}

/// Whether the commit at `version` carries `write_id`.
fn landed_at(
    e: &DeltaEngine,
    version: u64,
    write_id: &str,
    name: &str,
) -> Result<bool, KrishivError> {
    Ok(winner::read_from(e, version, 1, name)?
        .first()
        .is_some_and(|w| w.version == version && w.tag(WRITE_ID_TAG) == Some(write_id)))
}

/// What a replace wrote: its add rows and, for a statement with a query, its file count, rows
/// and bytes (`None`: no query, delta-spark's metrics are empty).
pub(super) struct ReplaceWritten {
    pub(super) adds: Vec<RecordBatch>,
    pub(super) counts: Option<(u64, u64, u64)>,
}

/// Commits a replace on the log pool: the read snapshot's removes and commitInfo are captured
/// from an update transaction (never written), then the create transaction commits them with
/// its own actions at `readVersion + 1`. The kernel's post-commit step fails for a create past
/// version 0, so a written commit file ([`ReplaceState::landed`]) is success whatever the
/// kernel answers; a lost race or a failure reads the version for this write's id first.
pub(super) fn commit_replace(
    e: &DeltaEngine,
    rep: &Replace,
    state: &ReplaceState,
    mut txn: Box<CreateTableTransaction>,
    written: ReplaceWritten,
    write_id: &str,
    user_metadata: Option<&str>,
) -> Result<(), Failure> {
    let name = rep.new.name.as_str();
    let kernel = |err: &delta_kernel::KernelError| from_kernel(err, name);
    let not_committed = Failure::NotCommitted;
    let snapshot = rep.old.snapshot();
    let partitions = rep.old.partition_columns();
    let (removes, removed_files, removed_bytes) =
        super::sink::select_removes(e, snapshot, name, &partitions, None, None)
            .map_err(not_committed)?;
    let query = written.counts.is_some();
    let mut builder = Arc::clone(snapshot)
        .update_table(
            UpdateTableOperation::Write,
            format!("krishiv {}", env!("CARGO_PKG_VERSION")),
            true,
        )
        .with_commit_info(
            Box::new(KrishivEngineData::new(
                crate::commit::commit_info(name, write_id, state.read_version(), user_metadata)
                    .map_err(not_committed)?,
            )),
            crate::commit::commit_info_schema(user_metadata.is_some()),
        )
        .with_operation_parameters(parameters(rep).map_err(not_committed)?);
    if let Some((files, rows, bytes)) = written.counts {
        builder = builder.with_operation_metrics(vec![
            ("numFiles".to_owned(), Some(files.to_string())),
            (
                "numRemovedFiles".to_owned(),
                Some(removed_files.to_string()),
            ),
            (
                "numRemovedBytes".to_owned(),
                Some(removed_bytes.to_string()),
            ),
            ("numOutputRows".to_owned(), Some(rows.to_string())),
            ("numOutputBytes".to_owned(), Some(bytes.to_string())),
        ]);
    }
    let capture = Capture::default();
    let mut update = builder
        .build(e, capture.committer())
        .map_err(|err| not_committed(kernel(&err)))?;
    for r in &removes {
        let rows = FilteredEngineData::try_new(
            Box::new(KrishivEngineData::new(
                with_record_counts(&r.scan_rows).map_err(not_committed)?,
            )),
            r.selection.clone(),
        )
        .map_err(|err| not_committed(kernel(&err)))?;
        update.remove_files(rows);
    }
    match update.commit(e) {
        // `Capture` writes nothing and answers a conflict.
        Ok(CommitResult::Conflicted(_)) => {}
        Ok(_) => {
            return Err(not_committed(super::sink::internal(
                "a replace's captured update committed",
            )));
        }
        Err(err) => return Err(not_committed(kernel(&err))),
    }
    let captured = capture.take().map_err(|err| not_committed(kernel(&err)))?;
    state
        .set_parts(captured, &rep.operation(query))
        .map_err(|err| not_committed(kernel(&err)))?;
    for add in written.adds {
        txn.add_files(Box::new(KrishivEngineData::new(add)));
    }
    let out = match (*txn).commit(e) {
        Ok(CommitResult::Committed(_)) => return Ok(()),
        Ok(CommitResult::Conflicted(_)) => None,
        Ok(CommitResult::Retryable(r)) => Some(kernel(&r.error)),
        Err(err) => Some(kernel(&err)),
    };
    if state.landed() {
        return Ok(());
    }
    lost(e, rep, state, &removes, write_id, out)
}

/// The outcome of a replace whose commit file this process did not see written: `failed` is
/// the commit's error, `None` for a lost race.
fn lost(
    e: &DeltaEngine,
    rep: &Replace,
    state: &ReplaceState,
    removes: &[StagedRemoves],
    write_id: &str,
    failed: Option<KrishivError>,
) -> Result<(), Failure> {
    let name = rep.new.name.as_str();
    let Some(failed) = failed else {
        return match crate::commit::replace_lost(
            e,
            rep.old.snapshot(),
            name,
            write_id,
            removes,
            state.version(),
        ) {
            Ok(None) => Ok(()),
            Ok(Some(conflict)) => Err(Failure::NotCommitted(conflict)),
            // The winners could not be read: this write's commit may be among them.
            Err(err) => Err(Failure::Unknown(err)),
        };
    };
    match landed_at(e, state.version(), write_id, name) {
        Ok(true) => Ok(()),
        Ok(false) => Err(Failure::NotCommitted(failed)),
        // The version could not be read: the outcome is unknown; the commit's error is kept.
        Err(_) => Err(Failure::Unknown(failed)),
    }
}

/// delta-spark's `operationParameters` of a replace: `partitionBy`, `clusterBy`,
/// `description` (null: Krishiv's statements carry none to the table), `isManaged`,
/// `properties` (the statement's, as a JSON object). For `overwriteSchema`, those of the overwrite.
fn parameters(rep: &Replace) -> Result<Vec<(String, Option<String>)>, KrishivError> {
    let json = |v: serde_json::Result<String>| {
        v.map_err(|err| super::sink::internal(&format!("a replace's parameters: {err}")))
    };
    let partition_by = (
        "partitionBy".to_owned(),
        Some(json(serde_json::to_string(&rep.new.partition_columns))?),
    );
    let managed = match rep.kind {
        ReplaceKind::Statement { managed, .. } => managed,
        ReplaceKind::OverwriteSchema { merge_schema } => {
            let yes = || Some("true".to_owned());
            let mut out = vec![
                ("mode".to_owned(), Some("Overwrite".to_owned())),
                partition_by,
                ("canOverwriteSchema".to_owned(), yes()),
            ];
            if merge_schema {
                out.push(("canMergeSchema".to_owned(), yes()));
            }
            return Ok(out);
        }
    };
    let cluster_by: Vec<String> = rep.new.cluster_by.iter().map(|c| c.join(".")).collect();
    Ok(vec![
        partition_by,
        (
            "clusterBy".to_owned(),
            Some(clustering::cluster_by(&cluster_by)),
        ),
        ("description".to_owned(), None),
        ("isManaged".to_owned(), Some(managed.to_string())),
        (
            "properties".to_owned(),
            Some(json(serde_json::to_string(&rep.new.properties))?),
        ),
    ])
}
