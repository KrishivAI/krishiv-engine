// SPDX-License-Identifier: Apache-2.0
//! The incremental MERGE of the MV table on Delta (design `0.4-M3-lake-mvs.md` §2.2-§2.4,
//! §3.2 step 4): one attempt of krishiv-exec's [`MvSink::apply_delta`] on the head `check`
//! read.
//!
//! 1. **Positions.** The table at the head is read with row ids (`DeltaScan` with
//!    `_krishiv_row_file` / `_krishiv_row_index`, deletion vectors applied), the identity
//!    columns only (the key's, or every column of a bag MV), files in path order and rows in
//!    file order, each column cast to the change's type and encoded by the change's
//!    [`KeyEncoder`](krishiv_exec::mv_table::KeyEncoder) (stored bytes: null-safe, floats by
//!    bit pattern). A retraction takes the first live row it equals that no earlier retraction
//!    took, so a bag MV's `(r, -w)` deletes the first `w` copies in (path, position) order.
//!    Fewer matches than retractions, or (keyed) a pure insert whose key the table holds, is
//!    `KRISHIV_MV_TABLE_STATE_MISMATCH`. Reading stops once every retraction has its row and no
//!    pure insert is left to probe. A file whose statistics leave out every row looked for is not
//!    read (`locate.rs`, §2.3's pruning rule).
//! 2. **Deletes.** The positions are marked as a merge-on-read `MERGE` marks them
//!    (`write/dv.rs`: [`Marks`], then [`dv::write`]: a fully replaced file removed whole, the
//!    others given a new vector in one `deletion_vector_<uuid>.bin`). A table that lost the
//!    deletion vectors feature (an accepted external `ALTER`, §3.1) is refused by name: the
//!    copy-on-write fallback is not built.
//! 3. **Inserts.** Written as data files under the head's metadata, as the append's, in the order
//!    of the identity columns when memory allows, so the next change can skip most of them.
//! 4. **Commit.** Operation `MERGE` staged by `write/dml.rs` `stage` with delta-spark's 22
//!    `operationMetrics` (`write/merge.rs`): the change read as the MERGE `t USING Δ ON
//!    <identity>` making it (Krishiv's mapping, design §2.4 and Q3: a keyed key with a
//!    retraction and an insert is one updated row, a retraction alone a matched delete, an
//!    insert alone an insert; `numSourceRows` = the keys the change names, a bag's copies),
//!    the vector counts as `DESCRIBE HISTORY` shows them; `operationParameters` name the
//!    identity as the `ON` condition and the clauses the change used. The `txn` mark and tags
//!    as the append's. The commit loop reads the whole table (`run.rs` widens a read set of
//!    files with no predicate), so a compaction of any file after the head is a lost race:
//!    the attempt's files are deleted and the next attempt resolves again on the new head.
//!
//! Outcomes: landed → `Committed`; a winner holding the mark at the epoch or above → `NoOp`
//! (the written files deleted); a conflict the commit loop cannot rebase over → `LostRace`,
//! the attempt's data and vector files deleted (the next attempt resolves again on the new
//! head); any other failure before the commit deletes them; after the commit started they stay.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef};
use krishiv_common::config::Config;
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivUnsupportedFeature, UnableToAcquireMemory,
};
use krishiv_exec::mv_table::{DeltaAttempt, MvCommit, MvDelta, SinkCommit, TableVersion};
use krishiv_exec::{ExecConfig, QueryContext, QueryId, ScanPushdowns, WorkloadClass};
use krishiv_io::ColumnPath;
use krishiv_memory::{ConsumerHandle, Reservation};
use object_store::path::Path;
use serde_json::{Value, json};

use super::locate::{self, Probes};
use super::sink::{is_conflict, refuse_other_table, sink_txn};
use super::{DeltaMvTable, MvWriter, delta, internal};
use crate::commit::commit;
use crate::engine::DeltaEngine;
use crate::features::{WriteProtocol, check_write};
use crate::table::{DeltaTable, OpenOptions};
use crate::write::dml::{RowLevelPlan, stage};
use crate::write::dv::{self, Marks};
use crate::write::files::{Plan, Written, delete_files, file_uuid};
use crate::write::merge::MergeInfo;

impl DeltaMvTable {
    /// Writes `change`'s inserts in the order of its identity (`locate::sorted`), or as they are
    /// when the pool refuses the writer beside the sorted copy: the order is for speed only, and a
    /// change whose batches fit one by one must not fail because of it.
    async fn write_inserts(
        &self,
        w: &MvWriter,
        plan: &Plan,
        table: &DeltaTable,
        change: &MvDelta,
    ) -> Result<Written, KrishivError> {
        {
            // A consumer of its own: a grant is rounded up, and dropping the consumer gives all
            // of it back.
            let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV sort", None);
            let mut copy = consumer.reservation();
            if let Some(rows) = locate::sorted(table, change, &mut copy) {
                let rows = std::slice::from_ref(&rows);
                match Self::write_rows(&self.engine, w, plan, rows).await {
                    Err(e) if e.error_class() == ErrorClass::UnableToAcquireMemory => {}
                    done => return done,
                }
            }
        }
        Self::write_rows(&self.engine, w, plan, change.inserts()).await
    }

    pub(super) async fn run_apply(
        &self,
        commit_of: &MvCommit,
        table_id: &str,
        head: TableVersion,
        change: &MvDelta,
    ) -> Result<DeltaAttempt, KrishivError> {
        let w = self.writer()?;
        let TableVersion::Delta { version } = head else {
            return Err(internal(format!(
                "the MV MERGE into the Delta table {} was given {head:?}",
                self.label()
            )));
        };
        let started = Instant::now();
        let txn = sink_txn(commit_of)?;
        let table = DeltaTable::open_with(
            self.engine.clone(),
            OpenOptions {
                version: Some(version),
                ..OpenOptions::default()
            },
            &Config::default(),
        )
        .await?;
        let snapshot = Arc::clone(table.snapshot());
        if let Err(e) = refuse_other_table(&snapshot, table_id) {
            return Ok(DeltaAttempt::LostRace(e));
        }
        check_write(table.name(), &WriteProtocol::of(&snapshot))?;
        let deletes = change.retractions().iter().any(|b| b.num_rows() > 0);
        if deletes && !table.dv_writable() {
            return Err(KrishivUnsupportedFeature {
                feature: "an incremental MV refresh that deletes rows of a Delta table without \
                          deletion vectors (the copy-on-write fallback)"
                    .to_owned(),
            }
            .into());
        }
        let consumer = ConsumerHandle::register(Arc::clone(&w.pool), "delta MV MERGE", None);
        let mut memory = consumer.reservation();
        // The positions `resolve` finds are held on a reservation of their own, so a delta too
        // large for the pool fails with `UnableToAcquireMemory`.
        let mut held = consumer.reservation();
        let marked = self
            .resolve(&table, change, &consumer, &mut memory, &mut held)
            .await?;
        let scan_ms = millis(started.elapsed());

        let mut marks = Marks::new(consumer.reservation());
        let list: Vec<(String, Vec<u64>)> = marked.into_iter().collect();
        let marks_failed = marks.mark(list);
        // The marks hold their own reservation now: the positions' bytes go back.
        held.shrink(held.size());
        if let Some(bytes) = marks_failed {
            return Err(UnableToAcquireMemory {
                requested_bytes: bytes.to_string(),
                received_bytes: "0".to_owned(),
            }
            .into());
        }
        let written = if change.inserts().iter().any(|b| b.num_rows() > 0) {
            let plan = self.plan_on(&self.engine, &snapshot).await?;
            self.write_inserts(w, &plan, &table, change).await?
        } else {
            Written::default()
        };
        let dv_files: Arc<Mutex<Vec<Path>>> = Arc::new(Mutex::new(Vec::new()));
        let mut guard = FileGuard {
            engine: self.engine.clone(),
            paths: written.paths.clone(),
            dv_files: Arc::clone(&dv_files),
            armed: true,
        };
        let write_id = file_uuid();
        let query = QueryContext::new(
            QueryId(0),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            Arc::clone(&w.pool),
        );
        let staged = async {
            let dvs = dv::write(
                &self.engine,
                &table,
                vec![marks],
                &dv_files,
                &write_id,
                &query,
            )
            .await?;
            let info = merge_info(change)?;
            let plan = RowLevelPlan::mv_merge(info, scan_ms);
            stage(
                &self.engine,
                started,
                &table,
                &plan,
                written,
                &write_id,
                &query,
                Some(dvs),
            )
            .await
            .map_err(crate::write::sink::Failure::into_error)?
            .ok_or_else(|| internal("an MV MERGE that changes nothing".to_owned()))
        }
        .await;
        let mut staged = match staged {
            Ok(s) => s,
            Err(e) => {
                guard.delete_now().await;
                return Err(e);
            }
        };
        staged.sink = Some(txn.clone());
        let files = guard.take();
        match commit(&self.engine, snapshot, staged, w.retry).await {
            Ok(done) if done.deduplicated => {
                delete_files(&self.engine, &files).await;
                let marked = self
                    .marked_version(&txn.app_id, txn.version, done.version)
                    .await;
                Ok(DeltaAttempt::Done(SinkCommit::NoOp {
                    version: delta(marked),
                }))
            }
            Ok(done) => Ok(DeltaAttempt::Done(SinkCommit::Committed {
                version: delta(done.version),
            })),
            Err(e) if is_conflict(&e) => {
                delete_files(&self.engine, &files).await;
                Ok(DeltaAttempt::LostRace(e))
            }
            // The outcome may be a landed commit: the files stay.
            Err(e) => Err(e),
        }
    }

    /// The positions `change`'s retractions take at `table`'s version, by file (see the
    /// module docs). `held` holds them; what is needed only to find them is given back here.
    pub(super) async fn resolve(
        &self,
        table: &DeltaTable,
        change: &MvDelta,
        consumer: &Arc<ConsumerHandle>,
        memory: &mut Reservation,
        held: &mut Reservation,
    ) -> Result<HashMap<String, Vec<u64>>, KrishivError> {
        /// What a map entry costs beyond its key's bytes (the key's `Vec` header, the value and
        /// the table's slot).
        const ENTRY_OVERHEAD: usize = 64;
        let enc = change.encoder()?;
        // The key maps, and the literals the files' pages are tested for.
        let mut looked_for = consumer.reservation();
        let mut wanted: HashMap<Vec<u8>, u64> = HashMap::new();
        let mut remaining = 0_u64;
        for b in change.retractions() {
            for k in enc.encode_batch(b)? {
                if !wanted.contains_key(&k) {
                    looked_for
                        .try_grow(k.len() + ENTRY_OVERHEAD)
                        .map_err(KrishivError::from)?;
                }
                *wanted.entry(k).or_default() += 1;
                remaining += 1;
            }
        }
        let mut fresh: HashMap<Vec<u8>, ()> = HashMap::new();
        for b in change.fresh() {
            for k in enc.encode_batch(b)? {
                if !fresh.contains_key(&k) {
                    looked_for
                        .try_grow(k.len() + ENTRY_OVERHEAD)
                        .map_err(KrishivError::from)?;
                }
                fresh.insert(k, ());
            }
        }
        let mut marked: HashMap<String, Vec<u64>> = HashMap::new();
        if remaining == 0 && fresh.is_empty() {
            return Ok(marked);
        }
        let schema = change.schema();
        let identity = enc.columns().to_vec();
        // A global aggregate has no identity column: read any one column for the row ids.
        let read: Vec<usize> = if identity.is_empty() {
            vec![0]
        } else {
            identity.clone()
        };
        let projection = read
            .iter()
            .map(|i| ColumnPath::new(schema.field(*i).name()))
            .collect();
        let mut source = table.row_level_scan(None)?.source(&ScanPushdowns {
            projection: Some(projection),
            row_id: true,
            ..ScanPushdowns::default()
        })?;
        let types: Vec<_> = identity
            .iter()
            .map(|i| schema.field(*i).data_type().clone())
            .collect();
        let mut units: Vec<_> = table.units().to_vec();
        units.sort_by(|a, b| a.path.cmp(&b.path));
        let mut probing = consumer.reservation();
        if let Some(probes) = Probes::of(table, change, &mut probing)? {
            source = source.pages_of(probes.predicate(&mut looked_for));
            // One file is read whatever its bounds say.
            if units.len() > 1 {
                let snapshot = Arc::clone(table.snapshot());
                let skipped = probes.skipped(&self.engine, snapshot, self.label()).await?;
                units.retain(|u| !skipped.contains(&u.path));
            }
        }
        drop(probing);
        let mut fresh_hits = 0_u64;
        for unit in &units {
            if remaining == 0 && fresh.is_empty() {
                break;
            }
            let mut rows: Vec<u64> = Vec::new();
            source
                .read_unit(&self.engine, memory, unit, |batch| {
                    let n = batch.num_rows();
                    let columns = (0..identity.len())
                        .map(|i| {
                            let c = batch.column(i);
                            if c.data_type() == &types[i] {
                                Ok(Arc::clone(c))
                            } else {
                                arrow_cast::cast(c, &types[i]).map_err(|e| {
                                    internal(format!(
                                        "an MV table column as the change's type: {e}"
                                    ))
                                })
                            }
                        })
                        .collect::<Result<Vec<ArrayRef>, KrishivError>>()?;
                    let keys = enc.encode(&columns, n)?;
                    let positions = batch
                        .columns()
                        .last()
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .ok_or_else(|| internal("an MV table row without its row index".into()))?;
                    for (i, k) in keys.iter().enumerate() {
                        match wanted.get_mut(k) {
                            Some(left) if *left > 0 => {
                                *left -= 1;
                                remaining -= 1;
                                let p = (!positions.is_null(i))
                                    .then(|| u64::try_from(positions.value(i)).ok())
                                    .flatten()
                                    .ok_or_else(|| {
                                        internal("an MV table row without its row index".into())
                                    })?;
                                rows.push(p);
                            }
                            _ => {
                                if fresh.contains_key(k) {
                                    fresh_hits += 1;
                                }
                            }
                        }
                    }
                    Ok(())
                })
                .await?;
            // A unit's positions are grown in one step: the unit is read already, and a vector
            // the pool cannot hold is refused before it is kept.
            held.try_grow(rows.len() * std::mem::size_of::<u64>())
                .map_err(KrishivError::from)?;
            if !rows.is_empty() {
                marked.insert(unit.path.clone(), rows);
            }
        }
        if fresh_hits > 0 {
            return Err(change.mismatch(
                fresh_hits,
                "an insert of a key the table already holds, without a retraction of that key",
            ));
        }
        if remaining > 0 {
            return Err(
                change.mismatch(remaining, "retractions without a matching row in the table")
            );
        }
        Ok(marked)
    }
}

/// The MERGE `t USING Δ ON <identity>` that makes `change`: its counts, clauses and `ON`
/// condition (see the module docs).
fn merge_info(change: &MvDelta) -> Result<MergeInfo, KrishivError> {
    let c = change.counts();
    let counts = json!({
        "source_rows": c.source_rows,
        "matched_updated": c.updated,
        "matched_deleted": c.deleted,
        "inserted": c.inserted,
    });
    let mut clauses: Vec<Value> = Vec::new();
    if c.deleted > 0 {
        clauses.push(json!({"kind": "matched", "action": "delete"}));
    }
    if c.updated > 0 {
        clauses.push(json!({"kind": "matched", "action": "update"}));
    }
    if c.inserted > 0 {
        clauses.push(json!({"kind": "notMatched", "action": "insert"}));
    }
    let schema = change.schema();
    let on: Vec<String> = change
        .identity()
        .iter()
        .map(|i| {
            let n = schema.field(*i).name();
            format!("t.{n} <=> s.{n}")
        })
        .collect();
    let on = if on.is_empty() {
        "true".to_owned()
    } else {
        on.join(" AND ")
    };
    MergeInfo::parse(&counts.to_string(), &Value::Array(clauses).to_string(), &on)
}

fn millis(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

impl DeltaMvTable {
    /// [`MvSink::apply_delta`](krishiv_exec::mv_table::MvSink::apply_delta), boxed.
    pub(super) fn apply_boxed<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        head: TableVersion,
        change: &'a MvDelta,
    ) -> futures::future::BoxFuture<'a, krishiv_exec::Result<DeltaAttempt>> {
        use futures::FutureExt as _;
        self.run_apply(commit, table_id, head, change).boxed()
    }
}

/// The files one attempt wrote before its commit starts: deleted in the background when the
/// attempt's future is dropped (a cancelled query), unless `take` disarmed it at the commit.
pub(super) struct FileGuard {
    pub(super) engine: DeltaEngine,
    pub(super) paths: Vec<Path>,
    pub(super) dv_files: Arc<Mutex<Vec<Path>>>,
    pub(super) armed: bool,
}

impl FileGuard {
    fn all(&self) -> Vec<Path> {
        let mut files = self.paths.clone();
        files.extend(
            self.dv_files
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .cloned(),
        );
        files
    }

    /// Deletes the files now (the attempt failed before its commit).
    pub(super) async fn delete_now(&mut self) {
        let files = self.all();
        delete_files(&self.engine, &files).await;
        self.armed = false;
    }

    /// Hands the files to the commit, whose outcome may be a landed commit: no cleanup on drop.
    pub(super) fn take(&mut self) -> Vec<Path> {
        self.armed = false;
        self.all()
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let files = self.all();
        let engine = self.engine.clone();
        // The statement is not ended while its files are being deleted.
        let in_flight = self.engine.in_flight();
        drop(self.engine.handle().spawn(async move {
            let _in_flight = in_flight;
            delete_files(&engine, &files).await;
        }));
    }
}
