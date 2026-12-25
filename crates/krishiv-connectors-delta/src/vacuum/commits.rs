// SPDX-License-Identifier: Apache-2.0
//! VACUUM's two commits (`design/0.4-delta-D1.md` §3.1 item 12, §3.2 "Commits"): `VACUUM START`
//! before the deletes and `VACUUM END` after, each with no actions, and the rule that says
//! whether a run makes them (`spark.databricks.delta.vacuum.logging.enabled`, else by store).

use std::collections::HashMap;

use url::Url;

use crate::commit::{CommitOperation, ReadSet, StagedCommit};

/// Whether a VACUUM of the table at `root` commits `VACUUM START`/`END`: `logging` when the
/// conf is set, else delta-spark's `shouldLogVacuum` by the Hadoop scheme the store has there
/// (`file`, `gs`, `abfs`, `abfss`; Krishiv's `az` is the `abfss` store; `s3`/`s3a` and the
/// in-memory store make none).
#[must_use]
pub fn logs_vacuum(logging: Option<bool>, root: &Url) -> bool {
    logging.unwrap_or_else(|| matches!(root.scheme(), "file" | "gs" | "abfs" | "abfss" | "az"))
}

/// What `VACUUM START` records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartInfo {
    /// `spark.databricks.delta.retentionDurationCheck.enabled`.
    pub retention_check: bool,
    /// The table's `delta.deletedFileRetentionDuration`, in milliseconds.
    pub default_retention_ms: i64,
    /// The `RETAIN` value used, in milliseconds (absent when none was given or it was ignored).
    pub specified_retention_ms: Option<i64>,
    /// The size of the delete set (directories included).
    pub files_to_delete: u64,
    /// The bytes of the delete set's files.
    pub size_to_delete: u64,
}

/// The `VACUUM START` commit of the run `run_id` on `table`.
#[must_use]
pub fn start(table: &str, run_id: &str, info: &StartInfo) -> StagedCommit {
    let mut parameters = vec![
        (
            "retentionCheckEnabled".to_owned(),
            Some(info.retention_check.to_string()),
        ),
        (
            "defaultRetentionMillis".to_owned(),
            Some(info.default_retention_ms.to_string()),
        ),
    ];
    if let Some(ms) = info.specified_retention_ms {
        parameters.push(("specifiedRetentionMillis".to_owned(), Some(ms.to_string())));
    }
    let metrics = vec![
        (
            "numFilesToDelete".to_owned(),
            Some(info.files_to_delete.to_string()),
        ),
        (
            "sizeOfDataToDelete".to_owned(),
            Some(info.size_to_delete.to_string()),
        ),
    ];
    marker(
        table,
        format!("{run_id}-start"),
        CommitOperation::VacuumStart,
        parameters,
        metrics,
    )
}

/// The `VACUUM END` commit of the run `run_id` on `table`: `COMPLETED` with
/// `(numDeletedFiles, numVacuumedDirectories)`, or `FAILED` with no metrics for `None`.
#[must_use]
pub fn end(table: &str, run_id: &str, done: Option<(u64, u64)>) -> StagedCommit {
    let (status, metrics) = match done {
        Some((deleted, dirs)) => (
            "COMPLETED",
            vec![
                ("numDeletedFiles".to_owned(), Some(deleted.to_string())),
                ("numVacuumedDirectories".to_owned(), Some(dirs.to_string())),
            ],
        ),
        None => ("FAILED", Vec::new()),
    };
    let parameters = vec![("status".to_owned(), Some(status.to_owned()))];
    marker(
        table,
        format!("{run_id}-end"),
        CommitOperation::VacuumEnd,
        parameters,
        metrics,
    )
}

/// A commit with no actions and no read of the table (so it never conflicts).
fn marker(
    table: &str,
    write_id: String,
    operation: CommitOperation,
    operation_parameters: Vec<(String, Option<String>)>,
    operation_metrics: Vec<(String, Option<String>)>,
) -> StagedCommit {
    StagedCommit {
        table: table.to_owned(),
        write_id,
        idempotency_key: None,
        ingest_marks: krishiv_exec::planner::IngestMarks::default(),
        operation,
        operation_parameters,
        operation_metrics,
        adds: Vec::new(),
        removes: Vec::new(),
        dv_updates: Vec::new(),
        dv_descriptors: HashMap::new(),
        read_set: ReadSet::default(),
        actions: crate::commit::actions::TableActions::default(),
        user_metadata: None,
        position: None,
        sink: None,
    }
}
