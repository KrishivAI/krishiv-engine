// SPDX-License-Identifier: Apache-2.0
//! What the coordinator of a refresh asks for: [`RefreshIo`], a local run ([`LocalIo`]) whose manifest and commit are
//! those of an exactly-once sink. The manifest lists the staged transactions no table commit holds yet, so a refresh
//! that crashed after it can still commit them, and one that must not touch the table yet leaves them there.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_types::stream::{
    EpochId, QueryId, SinkId, SourceId, SourceOffset, SourceSplit, TaskId, WatermarkId,
};

use crate::ack::BarrierAck;
use crate::coordinator::facts::EpochFacts;
use crate::coordinator::io::{
    BatchSinkHook, CheckpointWriter, CoordinatorEvent, CoordinatorIo, Offsets,
};
use crate::coordinator::store::{CheckpointStore, PutOutcome};
use crate::data_loss::{SourceGap, SourceLoss};
use crate::delta_scan::Position;
use crate::ivm_state::internal;
use crate::late_rows::LateRowsAlert;
use crate::local::LocalIo;
use crate::manifest::{Manifest, SinkGroup, SinkManifest};
use crate::propagate::StatefulOpId;
use crate::sink::{PreparedTxn, StreamCommit, StreamSink, TxnPayload};
use crate::source::{ReadLimit, ReadUnit};
use crate::task::SourceControl;

/// The run of a refresh, as its coordinator sees it.
pub(super) struct RefreshIo {
    /// The tasks, the sources and the checkpoint.
    pub(super) inner: LocalIo,
    pub(super) query_id: QueryId,
    pub(super) sink: Arc<dyn StreamSink>,
    pub(super) sink_id: SinkId,
    /// Leave the transactions in the manifest and close no group.
    pub(super) hold: bool,
    /// The epoch the run went on from.
    pub(super) restored: Option<EpochId>,
    /// The source each source task reads.
    pub(super) task_sources: BTreeMap<TaskId, SourceId>,
    pub(super) state: Mutex<SinkState>,
}

/// The sink's side of the run.
#[derive(Debug, Default)]
pub(super) struct SinkState {
    /// The sink's entry of the next manifest: what no table commit holds yet.
    entry: SinkManifest,
    /// The rows read, by source.
    rows: BTreeMap<SourceId, u64>,
    /// The newest manifest stands inside the first snapshot of a table, so what is held is not yet the view.
    part: bool,
    /// The late retractions the run's epochs dropped.
    late_dropped: u64,
}

impl SinkState {
    /// From the restored manifest's entry, without what a table commit whose marker is written already holds.
    pub(super) fn restored(entry: Option<&SinkManifest>, committed: Option<EpochId>) -> Self {
        let mut entry = entry.cloned().unwrap_or_default();
        if let Some(committed) = committed {
            entry.groups.retain(|group| group.c > committed);
            entry.open.retain(|txn| txn.epoch > committed);
        }
        Self {
            entry,
            rows: BTreeMap::new(),
            part: false,
            late_dropped: 0,
        }
    }

    /// Whether the held transactions are all the view ever wrote: no table commit is known, given the newest
    /// `committed` epoch a marker names.
    pub(super) fn never_committed(&self, committed: Option<EpochId>) -> bool {
        committed.is_none() && self.entry.committed_through.is_none()
    }

    /// Whether a group was closed whose table commit is not known to be done.
    pub(super) fn has_group(&self) -> bool {
        !self.entry.groups.is_empty()
    }
}

impl RefreshIo {
    fn state(&self) -> MutexGuard<'_, SinkState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The transactions no table commit holds yet, oldest first.
    pub(super) fn held(&self) -> Vec<PreparedTxn> {
        let state = self.state();
        let groups = state.entry.groups.iter().flat_map(|group| &group.txns);
        groups.chain(&state.entry.open).cloned().collect()
    }

    /// The newest epoch the sink's own mark is known to hold.
    pub(super) fn committed_through(&self) -> Option<EpochId> {
        self.state().entry.committed_through
    }

    /// The rows read from `source` in this run.
    pub(super) fn rows_read(&self, source: SourceId) -> u64 {
        self.state().rows.get(&source).copied().unwrap_or_default()
    }

    /// Whether the newest epoch ended inside the first snapshot of a table.
    pub(super) fn is_part(&self) -> bool {
        self.state().part
    }

    /// The late retractions dropped in this run.
    pub(super) fn late_dropped(&self) -> u64 {
        self.state().late_dropped
    }

    async fn commit_group(&self, c: EpochId) -> Result<()> {
        let (committed_through, txns) = {
            let state = self.state();
            let groups = state.entry.groups.iter().filter(|group| group.c <= c);
            let open = state.entry.open.iter().filter(|txn| txn.epoch <= c);
            let txns: Vec<PreparedTxn> =
                (groups.flat_map(|group| &group.txns).chain(open).cloned()).collect();
            (state.entry.committed_through, txns)
        };
        let recovered = self.restored.is_some_and(|restored| c <= restored);
        let key = StreamCommit {
            query_id: self.query_id,
            sink_id: self.sink_id.clone(),
            c,
            committed_through,
            recovered,
            recovered_set_has_files: recovered && txns.iter().any(|txn| txn.has_file_actions),
        };
        let outcome = self.sink.commit(key, txns).await?;
        let mut state = self.state();
        state.entry.groups.retain(|group| group.c > c);
        state.entry.open.retain(|txn| txn.epoch > c);
        if outcome.advances_mark() {
            state.entry.committed_through = Some(c);
        }
        Ok(())
    }
}

/// Whether `offsets` stand inside the first snapshot of a table.
pub(super) fn is_part(offsets: &Offsets) -> Result<bool> {
    for offset in offsets.values() {
        if Position::of(offset)?.is_part() {
            return Ok(true);
        }
    }
    Ok(false)
}

impl CheckpointWriter for RefreshIo {
    fn manifest(
        &self,
        epoch: EpochId,
        acks: &[&BarrierAck],
        ended_splits: &BTreeSet<SourceSplit>,
    ) -> Result<Manifest> {
        // The local run refuses staged transactions, which it would lose; they are added here.
        let stripped: Vec<BarrierAck> = (acks.iter())
            .map(|ack| BarrierAck {
                prepared: Vec::new(),
                ..(*ack).clone()
            })
            .collect();
        let stripped: Vec<&BarrierAck> = stripped.iter().collect();
        let mut manifest = self
            .inner
            .writer()
            .manifest(epoch, &stripped, ended_splits)?;
        let mut new = Vec::new();
        // The carried ack of an ended task repeats the transactions of its own epoch.
        for txn in acks.iter().flat_map(|ack| &ack.prepared) {
            if txn.epoch != epoch || txn.payload == TxnPayload::None {
                continue;
            }
            if txn.sink_id != self.sink_id {
                return Err(internal(format!(
                    "a task of a refresh staged rows for another sink, {}",
                    txn.sink_id.as_str()
                )));
            }
            new.push(txn.clone());
        }
        let part = is_part(&manifest.source_offsets)?;
        let mut state = self.state();
        state.part = part;
        for ack in acks.iter().filter(|ack| ack.epoch == epoch) {
            if let Some(source) = self.task_sources.get(&ack.task) {
                let rows = state.rows.entry(*source).or_default();
                *rows = rows.saturating_add(ack.rows_in);
            }
        }
        state.entry.open.append(&mut new);
        // A closed group is what a refresh after a crash commits first, so a part of a snapshot closes none.
        if !self.hold && !part {
            let txns = std::mem::take(&mut state.entry.open);
            state.entry.groups.push(SinkGroup { c: epoch, txns });
        }
        manifest.sinks = BTreeMap::from([(self.sink_id.clone(), state.entry.clone())]);
        Ok(manifest)
    }

    fn commit(&self, epoch: EpochId) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.commit_group(epoch))
    }
}

impl CoordinatorIo for RefreshIo {
    fn send(&self, task: TaskId, msg: SourceControl) -> BoxFuture<'_, Result<()>> {
        self.inner.send(task, msg)
    }

    fn next_event(&self) -> BoxFuture<'_, CoordinatorEvent> {
        self.inner.next_event()
    }

    fn initial_offset<'a>(
        &'a self,
        split: &'a SourceSplit,
        at_start: bool,
    ) -> BoxFuture<'a, Result<SourceOffset>> {
        self.inner.initial_offset(split, at_start)
    }

    fn latest_offset<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets>> {
        self.inner.latest_offset(source, start, limit)
    }

    fn supports_available_now(&self, source: SourceId) -> bool {
        self.inner.supports_available_now(source)
    }

    fn prepare_available_now<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets>> {
        self.inner.prepare_available_now(source, start)
    }

    fn latest_offset_until<'a>(
        &'a self,
        source: SourceId,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets>> {
        self.inner.latest_offset_until(source, start, limit, until)
    }

    fn splits(&self, source: SourceId) -> BoxFuture<'_, Result<Vec<SourceSplit>>> {
        self.inner.splits(source)
    }

    fn read_units<'a>(
        &'a self,
        split: &'a SourceSplit,
        from: &'a SourceOffset,
        to: Option<&'a SourceOffset>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>>> {
        self.inner.read_units(split, from, to)
    }

    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<(SourceSplit, ReadUnit)>>> {
        self.inner.read_epoch_units(ranges)
    }

    fn combine_positions(
        &self,
        split: &SourceSplit,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        self.inner.combine_positions(split, units)
    }

    fn source_committed<'a>(
        &'a self,
        source: SourceId,
        epoch: EpochId,
        offsets: &'a Offsets,
    ) -> BoxFuture<'a, Result<()>> {
        self.inner.source_committed(source, epoch, offsets)
    }

    fn committed_is_destructive(&self, source: SourceId) -> bool {
        self.inner.committed_is_destructive(source)
    }

    fn batch_sink(&self) -> Option<&dyn BatchSinkHook> {
        self.inner.batch_sink()
    }

    fn writer(&self) -> &dyn CheckpointWriter {
        self
    }

    fn head(&self, source: SourceId, cut: &Offsets) -> Option<Offsets> {
        self.inner.head(source, cut)
    }

    fn reached(&self, split: &SourceSplit, at: &SourceOffset, head: &SourceOffset) -> bool {
        self.inner.reached(split, at, head)
    }

    fn epoch_facts(&self, epoch: EpochId, facts: &EpochFacts) {
        self.inner.epoch_facts(epoch, facts);
    }

    fn late_rows(&self, alert: &LateRowsAlert, totals: &BTreeMap<StatefulOpId, u64>) {
        {
            let mut state = self.state();
            state.late_dropped = state.late_dropped.saturating_add(alert.total);
        }
        self.inner.late_rows(alert, totals);
    }

    fn future_rows(
        &self,
        epoch: EpochId,
        rows: &BTreeMap<WatermarkId, u64>,
        totals: &BTreeMap<WatermarkId, u64>,
    ) {
        self.inner.future_rows(epoch, rows, totals);
    }

    fn bad_records(&self, epoch: EpochId, records: u64, total: u64) {
        self.inner.bad_records(epoch, records, total);
    }

    fn take_gaps(&self, source: SourceId) -> Vec<SourceGap> {
        self.inner.take_gaps(source)
    }

    fn source_gaps(
        &self,
        epoch: EpochId,
        gaps: &[SourceGap],
        totals: &BTreeMap<SourceSplit, SourceLoss>,
    ) {
        self.inner.source_gaps(epoch, gaps, totals);
    }

    fn data_time(&self, data_time_us: Option<i64>) {
        self.inner.data_time(data_time_us);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        self.inner.sleep(duration)
    }
}

impl CheckpointStore for RefreshIo {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome>> {
        self.inner.put_if_absent(path, bytes)
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        self.inner.read(path)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        self.inner.list(prefix)
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        self.inner.delete(path)
    }
}
