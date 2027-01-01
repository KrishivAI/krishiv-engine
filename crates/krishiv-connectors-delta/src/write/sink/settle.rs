// SPDX-License-Identifier: Apache-2.0
//! The two halves of an append's or an overwrite's commit: [`DeltaWriteSink::message`], what one task wrote, and
//! [`DeltaWriteSink::settle`], the one commit of a statement's messages.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{MapArray, RecordBatch};
use delta_kernel::expressions::{Expression as KExpr, Predicate as Pred, PredicateRef, Scalar};
use delta_kernel::schema::DataType;
use delta_kernel::snapshot::SnapshotRef;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::IngestMarks;
use object_store::path::Path;

use super::{DeltaWriteSink, Failure, Mode, internal, select_removes};
use crate::commit::actions::SchemaOp;
use crate::commit::prepared::{CommitKey, Pairs, PreparedCommit};
use crate::commit::{CommitOperation, ReadSet, StagedCommit, StagedRemoves};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::table::{DeltaTable, partition_scalar};
use crate::write::committer::DeltaCommitter;
use crate::write::files::Written;
use crate::write::outcome::{self, FileCounts};

fn pair(name: &str, value: impl Into<String>) -> (String, Option<String>) {
    (name.to_owned(), Some(value.into()))
}

impl DeltaWriteSink {
    /// What one task wrote, for [`Self::settle`]. It reads and writes nothing in the log: the files the statement
    /// removes and what it read are the driver's to add.
    pub(in crate::write) fn message(
        &self,
        table: &DeltaTable,
        written: Written,
    ) -> Result<PreparedCommit, KrishivError> {
        let mode = if self.mode.removes() {
            "Overwrite"
        } else {
            "Append"
        };
        let mut parameters = vec![pair("mode", mode), pair("partitionBy", "[]")];
        match &self.mode {
            Mode::Dynamic => parameters.push(pair("isDynamicPartitionOverwrite", "true")),
            Mode::Filter(_, text) => parameters.push(pair("predicate", text.as_str())),
            _ => {}
        }
        if self.options.merge_schema {
            parameters.push(pair("canMergeSchema", "true"));
        }
        let staged = StagedCommit {
            table: table.name().to_owned(),
            write_id: self.write_id.clone(),
            idempotency_key: self.idempotency_key.clone(),
            // The statement's, not a task's: `settle` gives them to the commit.
            ingest_marks: IngestMarks::default(),
            operation: CommitOperation::Write,
            operation_parameters: parameters,
            operation_metrics: vec![
                pair("numFiles", written.files.to_string()),
                pair("numOutputRows", written.rows.to_string()),
                pair("numOutputBytes", written.bytes.to_string()),
            ],
            adds: written.adds,
            removes: Vec::new(),
            dv_updates: Vec::new(),
            dv_descriptors: HashMap::new(),
            read_set: ReadSet::default(),
            user_metadata: self.options.user_metadata.clone(),
            sink: None,
            actions: crate::commit::actions::TableActions::default(),
        };
        let (_, _, part) = PreparedCommit::split(staged, table.snapshot(), written.paths)?;
        Ok(part)
    }

    /// Commits a statement's `messages` as one version on the snapshot it read, with the files an overwrite removes.
    /// `release` lets the writers go and names any other files of the statement: it runs right before the commit,
    /// and from there the files stay (the commit may land). Returns whether the statement's commit was
    /// already in the log: under its idempotency key, or by its write id (an earlier attempt's commit, or this
    /// one's when the answer to its put was lost).
    ///
    /// On [`Failure::NotCommitted`] nothing was committed and the messages' files are still there.
    pub(in crate::write) async fn settle(
        &self,
        engine: &DeltaEngine,
        table: &DeltaTable,
        messages: Vec<PreparedCommit>,
        release: impl FnOnce() -> Vec<Path> + Send,
    ) -> Result<bool, Failure> {
        let all = PreparedCommit::join(messages).map_err(Failure::NotCommitted)?;
        // An append or a dynamic overwrite that wrote no file commits nothing: delta-spark 4.4.1
        // writes no version for them (an empty `INSERT INTO`, one reading its own target, a
        // DataFrame append, a dynamic `INSERT OVERWRITE`; probe
        // `ops/reports/2026-11-18-o2-empty-append.md` in krishiv-internal), and the kernel refuses
        // a blind append without files. A truncate or `replaceWhere` still commits its removes.
        // An append that adds a column still commits its metadata (delta-spark 4.4.1 writes one
        // version with `metaData` and no `add`).
        let adds_column = matches!(self.mode, Mode::Append)
            && self.options.evolution.as_ref().is_some_and(|e| {
                e.ops
                    .iter()
                    .any(|op| matches!(op, SchemaOp::AddColumn(_) | SchemaOp::AddColumnAt { .. }))
            });
        if matches!(self.mode, Mode::Append | Mode::Dynamic)
            && all.adds().is_empty()
            && !adds_column
        {
            release();
            if !self.ingest_marks.is_empty() {
                // A caller that took this for a commit would move its stream past rows that a
                // resuming client then sends again.
                return Err(Failure::NotCommitted(internal(
                    "a push-ingest write without rows has no commit to hold its mark",
                )));
            }
            self.outcome
                .set(outcome::skipped(table.snapshot().version()));
            return Ok(false);
        }
        let name = table.name().to_owned();
        let snapshot = Arc::clone(table.snapshot());
        let partitions = table.partition_columns();
        let mut read_set = ReadSet::default();
        // The files to remove: none, all (`Some(None)`), or those of a predicate.
        let predicate: Option<Option<PredicateRef>> = match &self.mode {
            Mode::RowLevel(_) | Mode::Stage(..) => {
                return Err(Failure::NotCommitted(internal(
                    "a write whose commit is made elsewhere",
                )));
            }
            Mode::Append => {
                read_set.whole_table = self.reads_target;
                None
            }
            // Truncate and dynamic overwrite remove what they find anywhere in the table.
            Mode::Truncate => {
                read_set.whole_table = true;
                Some(None)
            }
            Mode::Dynamic => {
                read_set.whole_table = true;
                let written = written_partitions(&snapshot, &name, &partitions, all.adds())
                    .map_err(Failure::NotCommitted)?;
                Some(Some(Arc::new(written)))
            }
            Mode::Filter(pred, _) => {
                read_set.predicates.push(Arc::clone(pred));
                read_set.whole_table = self.reads_target;
                Some(Some(Arc::clone(pred)))
            }
        };
        let added = all.adds().iter().map(RecordBatch::num_rows).sum();
        let mut removed = 0;
        let mut part = match predicate {
            None => all,
            Some(predicate) => {
                let (removes, files, bytes) = engine
                    .delta_blocking(move |e| {
                        scan_removes(e, &snapshot, &name, &partitions, predicate)
                    })
                    .await
                    .and_then(|r| r)
                    .map_err(Failure::NotCommitted)?;
                removed = files;
                let mut metrics: Pairs = vec![
                    pair("numRemovedFiles", files.to_string()),
                    pair("numRemovedBytes", bytes.to_string()),
                ];
                if matches!(self.mode, Mode::Filter(..)) {
                    // delta-spark's `replaceWhere` metrics (`tests/fixtures/delta-4.4.1/WRITES.json`):
                    // a partition filter copies no rows and writes no change files.
                    metrics.push(pair("numCopiedRows", "0"));
                    metrics.push(pair("numAddedChangeFiles", "0"));
                }
                all.with_removes(removes, metrics)
            }
        };
        let key = CommitKey::Batch {
            write_id: self.write_id.clone(),
            user_key: self.idempotency_key.clone(),
        };
        part.files.extend(release());
        // The committer deletes the files that no commit can hold.
        let ops = self.options.evolution.as_ref().map(|e| e.ops.clone());
        let committed = DeltaCommitter::new(engine, table.name(), table.snapshot(), self.limits)
            .commit_evolving(
                key,
                vec![part],
                read_set,
                ops.unwrap_or_default(),
                self.ingest_marks.clone(),
            )
            .await
            .map_err(|f| Failure::Unknown(f.error))?
            .committed;
        self.outcome.set(outcome::committed(
            &committed,
            FileCounts::new(added, removed),
        ));
        Ok(committed.deduplicated || committed.found_by_landed_check)
    }
}

/// `OR` over the partitions of the `add` rows of `AND` over the partition columns of `col <=> value`.
fn written_partitions(
    snapshot: &SnapshotRef,
    name: &str,
    partitions: &[String],
    adds: &[RecordBatch],
) -> Result<Pred, KrishivError> {
    let schema = snapshot.schema();
    let mapping = snapshot.table_configuration().column_mapping_mode();
    let columns = partitions
        .iter()
        .map(|p| {
            let field = schema
                .field(p)
                .ok_or_else(|| internal("a partition column that is not in the table's schema"))?;
            Ok((p.as_str(), field.physical_name(mapping), field.data_type()))
        })
        .collect::<Result<Vec<(&str, &str, &DataType)>, KrishivError>>()?;
    let mut seen: HashSet<Vec<Option<String>>> = HashSet::new();
    let mut any = Vec::new();
    for batch in adds {
        let values = batch
            .column_by_name("partitionValues")
            .and_then(|c| c.as_any().downcast_ref::<MapArray>())
            .ok_or_else(|| internal("add rows without partition values"))?;
        for row in 0..batch.num_rows() {
            let mut raw = crate::commit::map_row(values, row)?;
            // Delta's rule: an absent or an empty value is NULL.
            let key: Vec<Option<String>> = columns
                .iter()
                .map(|(_, physical, _)| raw.remove(*physical).flatten().filter(|v| !v.is_empty()))
                .collect();
            if seen.contains(&key) {
                continue;
            }
            let mut all = Vec::with_capacity(columns.len());
            for ((logical, _, data_type), value) in columns.iter().zip(&key) {
                let value: Scalar = partition_scalar(value.as_ref(), data_type)
                    .map_err(|err| from_kernel(&err, name))?;
                all.push(Pred::not(Pred::distinct(
                    KExpr::column([*logical]),
                    KExpr::literal(value),
                )));
            }
            any.push(Pred::and_from(all));
            seen.insert(key);
        }
    }
    Ok(Pred::or_from(any))
}

/// The live files an overwrite removes, as scan rows, with their count and bytes: every file
/// for a truncate (`None`), else the files whose partition values satisfy `predicate`.
///
/// The kernel's scan selects a superset (a skipping filter it cannot build keeps every file),
/// so each selected file's partition values are checked again exactly, as delta-spark filters
/// its candidates (`WriteIntoDelta.scala:397-418`, `txn.filterFiles`): only TRUE removes. A
/// partition value that does not parse or a predicate that does not evaluate refuses the
/// overwrite rather than removing too much.
fn scan_removes(
    e: &DeltaEngine,
    snapshot: &SnapshotRef,
    name: &str,
    partitions: &[String],
    predicate: Option<PredicateRef>,
) -> Result<(Vec<StagedRemoves>, u64, u64), KrishivError> {
    let exact = predicate.clone();
    select_removes(e, snapshot, name, partitions, predicate, exact.as_ref())
}
