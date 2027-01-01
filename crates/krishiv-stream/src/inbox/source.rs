// SPDX-License-Identifier: Apache-2.0
//! The inbox as a [`StreamSource`]: each lane is a split, its offset is the next `seq` to read, and
//! each segment is one read unit.
//!
//! The splits are the lanes of the current receivers and every lane that exists, so a lane whose
//! receiver was taken away is still read to its end. A lane always starts at segment 0: there is
//! no `latest`, which would skip messages that were confirmed before the first epoch.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::Result;
use krishiv_memory::Clock;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use super::lane::{LaneOwner, LaneWriter};
use super::receive::{InboxLane, InboxLimits};
use super::segment::{Segment, decode_segment};
use super::state::InboxState;
use super::{InboxPaths, parse_lane_name, parse_segment_name};
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;

/// What an inbox source is made of.
#[derive(Debug, Clone)]
pub struct Inbox {
    /// The source's id in the query.
    pub id: SourceId,
    /// The rows' schema.
    pub schema: SchemaRef,
    /// The query's checkpoint.
    pub root: CheckpointRoot,
    /// The restore generation (S0 §5.1): new for every start and every in-run retry.
    pub generation: u32,
    /// The coordinator generation's writer id.
    pub writer: WriterId,
    /// The number of receivers (`receivers`), one lane each.
    pub receivers: u32,
    /// When a lane writes, waits and rolls.
    pub limits: InboxLimits,
    /// The executor's clock.
    pub clock: Arc<dyn Clock>,
    /// The broker forgets a message without a confirmation (MQTT `QoS` 0, core NATS).
    pub may_lose: bool,
    /// The broker sends a message again after a lost confirmation.
    pub may_duplicate: bool,
}

impl Inbox {
    /// Takes over the receivers' lanes and gives the source and one [`InboxLane`] per receiver.
    /// `offsets` are the source's offsets in the manifest the query starts from; empty for a new
    /// query.
    ///
    /// # Errors
    /// The data-loss error when a lane misses segments the manifest counts on; an error when a
    /// newer generation owns a lane, or `receivers` is 0; the store's error.
    pub async fn open(
        self,
        offsets: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<(InboxSource, Vec<InboxLane>)> {
        if self.receivers == 0 {
            return Err(internal("an inbox source needs at least one receiver"));
        }
        let state = Arc::new(InboxState::default());
        let mut starts = BTreeMap::new();
        for (split, offset) in offsets {
            let (lane, offset) = (lane_of(split)?, decode(offset)?);
            // Not a commit: an older manifest may still need what this one is past.
            state.read(lane, offset);
            starts.insert(lane, offset);
        }
        let source = InboxSource {
            paths: InboxPaths::new(self.id),
            inbox: self,
            state,
            seen: Mutex::default(),
        };
        let found = source.lanes().await?;
        // A lane of the manifest whose directory is gone would otherwise never be looked at.
        if let Some((&lane, &offset)) = starts.iter().find(|&(l, &o)| o > 0 && !found.contains(l)) {
            return Err(source.paths.data_loss(lane, offset - 1, "is missing"));
        }
        // The backlog of an earlier run counts against the limit from the start.
        bounded(found.iter().map(|l| source.segments(*l))).await?;
        // Nobody writes to a lane without a receiver, so it gets its empty last segment now.
        for lane in found.range(source.inbox.receivers..) {
            let offset = starts.get(lane).copied();
            source.writer(*lane, offset).await?.roll().await?;
        }
        let lanes = (0..source.inbox.receivers).map(|lane| {
            let offset = starts.get(&lane).copied();
            source.receiver(lane, offset)
        });
        let lanes = bounded(lanes).await?;
        Ok((source, lanes))
    }
}

/// The reading side of an inbox.
#[derive(Debug)]
pub struct InboxSource {
    inbox: Inbox,
    paths: InboxPaths,
    state: Arc<InboxState>,
    /// Every lane found so far: one whose directory is gone later must still be looked at.
    seen: Mutex<BTreeSet<u32>>,
}

/// A segment of a cut.
#[derive(Debug, Clone, Copy)]
struct Entry {
    seq: u64,
    bytes: u64,
}

impl InboxSource {
    async fn writer(&self, lane: u32, offset: Option<u64>) -> Result<LaneWriter> {
        let inbox = &self.inbox;
        let owner = LaneOwner {
            root: inbox.root.clone(),
            paths: self.paths,
            lane,
            generation: inbox.generation,
            writer: inbox.writer,
        };
        LaneWriter::open(
            owner,
            Arc::clone(&inbox.schema),
            Arc::clone(&inbox.clock),
            offset,
        )
        .await
    }

    async fn receiver(&self, lane: u32, offset: Option<u64>) -> Result<InboxLane> {
        let writer = self.writer(lane, offset).await?;
        let last = writer.last();
        self.state
            .saw(lane, last.seq, writer.last_size(), Some(last.rows));
        Ok(InboxLane::new(
            writer,
            Arc::clone(&self.inbox.schema),
            self.inbox.limits.clone(),
            Arc::clone(&self.inbox.clock),
            Arc::clone(&self.state),
        ))
    }

    /// The receivers' lanes and every lane that exists.
    async fn lanes(&self) -> Result<BTreeSet<u32>> {
        let found = self.inbox.root.list_dirs(&self.paths.lanes()).await?;
        let mut lanes: BTreeSet<u32> = found.iter().filter_map(|n| parse_lane_name(n)).collect();
        lanes.extend(0..self.inbox.receivers);
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        seen.extend(lanes);
        Ok(seen.clone())
    }

    /// The lane's segments in order.
    async fn segments(&self, lane: u32) -> Result<Vec<Entry>> {
        let files = self.inbox.root.list_sizes(&self.paths.lane(lane)).await?;
        let mut segments: Vec<Entry> = files
            .into_iter()
            .filter_map(|(name, bytes)| parse_segment_name(&name).map(|seq| Entry { seq, bytes }))
            .collect();
        segments.sort_unstable_by_key(|s| s.seq);
        for s in &segments {
            self.state.saw(lane, s.seq, s.bytes, None);
        }
        Ok(segments)
    }

    async fn read(&self, lane: u32, seq: u64) -> Result<Segment> {
        let bytes = self.inbox.root.get(&self.paths.segment(lane, seq)).await?;
        let bytes = bytes.ok_or_else(|| self.paths.data_loss(lane, seq, "is missing"))?;
        let segment = self
            .paths
            .checked(lane, seq, decode_segment(&bytes), |s| s.head)?;
        let rows = Some(segment.head.rows);
        self.state.saw(lane, seq, bytes.len() as u64, rows);
        Ok(segment)
    }

    async fn rows(&self, lane: u32, seq: u64) -> Result<u64> {
        match self.state.rows(lane, seq) {
            Some(rows) => Ok(rows),
            None => Ok(self.read(lane, seq).await?.head.rows),
        }
    }

    /// The segments an epoch from `from` can read: those without a gap, less the empty ones at the
    /// end, which would cause an epoch without rows.
    async fn available(&self, lane: u32, from: u64) -> Result<Vec<Entry>> {
        let mut segments = self.segments(lane).await?;
        if let Some(read) = from.checked_sub(1)
            && segments.last().is_none_or(|s| s.seq < read)
        {
            // The highest segment is never deleted, so the one before the offset or a later one
            // must be here.
            return Err(self.paths.data_loss(lane, read, "is missing"));
        }
        // Every lane begins with segment zero, and its highest segment stays.
        if from == 0
            && segments.is_empty()
            && self
                .inbox
                .root
                .get(&self.paths.segment(lane, 0))
                .await?
                .is_none()
        {
            return Err(self.paths.data_loss(lane, 0, "is missing"));
        }
        let before = from
            .checked_sub(1)
            .filter(|read| segments.iter().any(|s| s.seq == *read));
        segments.retain(|s| s.seq >= from);
        let whole = segments
            .iter()
            .zip(from..)
            .take_while(|(s, seq)| s.seq == *seq)
            .count();
        if whole < segments.len() {
            // A listing that ran during two writes can show the second without the first; then
            // the next cut has both. Otherwise the segment is gone.
            let gap = from + whole as u64;
            let path = self.paths.segment(lane, gap);
            if self.inbox.root.get(&path).await?.is_none() {
                return Err(self.paths.data_loss(lane, gap, "is missing"));
            }
            segments.truncate(whole);
        }
        let first = segments.first().copied();
        while let Some(last) = segments.last() {
            if self.rows(lane, last.seq).await? > 0 {
                break;
            }
            segments.pop();
        }
        // One empty segment behind rows that were read and still exist does count: its epoch moves
        // the oldest retained manifest past the rows, and then they are deleted. Behind an empty
        // segment nothing is left to delete, so this happens once per idle time.
        if segments.is_empty()
            && let (Some(read), Some(empty)) = (before, first)
            && read >= self.state.committed(lane)
            && self.rows(lane, read).await? > 0
        {
            segments.push(empty);
        }
        Ok(segments)
    }

    async fn cut(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        self.state.check()?;
        let mut lanes = Vec::with_capacity(start.len());
        for (split, offset) in start {
            let (lane, from) = (lane_of(split)?, decode(offset)?);
            self.state.read(lane, from);
            lanes.push((split, lane, from, self.available(lane, from).await?));
        }
        let mut used = Used::default();
        let mut taken = vec![0_usize; lanes.len()];
        // Every lane with messages gives its first segment, whatever the limit, so that none
        // starves; then the lanes take turns while the limit holds.
        let longest = lanes.iter().map(|l| l.3.len()).max().unwrap_or(0);
        'rounds: for round in 0..longest {
            for ((_, lane, _, segments), taken) in lanes.iter().zip(&mut taken) {
                let Some(segment) = segments.get(round) else {
                    continue;
                };
                let mut next = used;
                next.files += 1;
                next.bytes += segment.bytes;
                if counts_rows(limit) {
                    next.rows += self.rows(*lane, segment.seq).await?;
                }
                if round > 0 && !next.within(limit) {
                    break 'rounds;
                }
                used = next;
                *taken = round + 1;
            }
        }
        Ok(lanes
            .into_iter()
            .zip(taken)
            .map(|((split, _, from, _), taken)| (split.clone(), encode(from + taken as u64)))
            .collect())
    }

    async fn open_unit(&self, unit: &ReadUnit) -> Result<Box<dyn SplitReader>> {
        let seq = <[u8; 8]>::try_from(&*unit.descriptor)
            .ok()
            .filter(|_| unit.version == UNIT_VERSION)
            .map(u64::from_le_bytes)
            .ok_or_else(|| internal("not an inbox read unit"))?;
        let segment = self.read(lane_of(&unit.split)?, seq).await?;
        if segment.schema.fields != self.inbox.schema.fields {
            return Err(internal(&format!(
                "inbox segment {seq} has schema {}, the source has {}",
                segment.schema, self.inbox.schema
            )));
        }
        let mut batches = Vec::with_capacity(segment.batches.len());
        for batch in segment.batches {
            if batch.num_rows() > 0 {
                let batch = batch
                    .with_schema(Arc::clone(&self.inbox.schema))
                    .map_err(|e| internal(&e.to_string()))?;
                batches.push(batch);
            }
        }
        Ok(Box::new(SegmentReader {
            batches: batches.into_iter(),
            seq,
        }))
    }

    /// Deletes what the manifest is past, except the lane's highest segment: the fence needs it.
    async fn clean(&self, lane: u32, offset: u64) -> Result<()> {
        // Before the listing: a receiver that rolls meanwhile then sees the offset, or this listing
        // has its new segment.
        self.state.commit(lane, offset);
        let segments = self.segments(lane).await?;
        let Some((_, rest)) = segments.split_last() else {
            return Ok(());
        };
        let read = rest.iter().filter(|s| s.seq < offset);
        bounded(read.map(|s| async move {
            let path = self.paths.segment(lane, s.seq);
            self.inbox.root.delete(&path).await
        }))
        .await?;
        Ok(())
    }
}

/// What a cut has taken.
#[derive(Debug, Clone, Copy, Default)]
struct Used {
    rows: u64,
    files: u64,
    bytes: u64,
}

impl Used {
    fn within(&self, limit: &ReadLimit) -> bool {
        if limit.reads_all() {
            return true;
        }
        match limit {
            ReadLimit::SourceDefault | ReadLimit::All => true,
            ReadLimit::MaxRows(n) => self.rows <= *n,
            ReadLimit::MaxFiles(n) => self.files <= *n,
            ReadLimit::MaxBytes(n) => self.bytes <= *n,
            ReadLimit::Composite(limits) => limits.iter().all(|l| self.within(l)),
        }
    }
}

fn counts_rows(limit: &ReadLimit) -> bool {
    if limit.reads_all() {
        return false;
    }
    match limit {
        ReadLimit::MaxRows(_) => true,
        ReadLimit::Composite(limits) => limits.iter().any(counts_rows),
        ReadLimit::SourceDefault
        | ReadLimit::All
        | ReadLimit::MaxFiles(_)
        | ReadLimit::MaxBytes(_) => false,
    }
}

fn split_of(lane: u32) -> SplitId {
    SplitId::new(&lane.to_string())
}

fn lane_of(split: &SplitId) -> Result<u32> {
    parse_lane_name(split.as_str())
        .ok_or_else(|| internal(&format!("`{split}` is not an inbox lane")))
}

fn encode(seq: u64) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &seq.to_le_bytes())
}

fn decode(offset: &SourceOffset) -> Result<u64> {
    let bytes: &[u8] = &offset.bytes;
    <[u8; 8]>::try_from(bytes)
        .ok()
        .filter(|_| offset.version == OFFSET_VERSION)
        .map(u64::from_le_bytes)
        .ok_or_else(|| internal("not an inbox offset"))
}

fn units(split: &SplitId, from: &SourceOffset, to: Option<&SourceOffset>) -> Result<Vec<ReadUnit>> {
    let from = decode(from)?;
    let to = decode(to.ok_or_else(|| internal("an inbox source has no unbounded read"))?)?;
    Ok((from..to)
        .zip(0_u32..)
        .map(|(seq, index)| ReadUnit {
            split: split.clone(),
            index,
            version: UNIT_VERSION,
            descriptor: seq.to_le_bytes().as_slice().into(),
        })
        .collect())
}

impl StreamSource for InboxSource {
    fn id(&self) -> SourceId {
        self.inbox.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.inbox.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn may_lose(&self) -> bool {
        self.inbox.may_lose
    }

    fn may_duplicate(&self) -> bool {
        self.inbox.may_duplicate
    }

    fn refuses_bounded_triggers(&self) -> bool {
        true
    }

    /// A read unit here is one written segment: `read_units` has no unit without an end.
    fn check_continuous(&self) -> Result<()> {
        Err(KrishivUnsupportedFeature {
            feature: "a continuous query over a source whose messages are kept in the checkpoint until they are processed; use a processing time trigger"
                .to_owned(),
        }
        .into())
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async move { Ok(self.lanes().await?.into_iter().map(split_of).collect()) }.boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        // The cut from 0 reports a missing segment 0.
        ready(lane_of(&split).map(|_| encode(0))).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.cut(start, limit).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(units(&split, &from, to.as_ref())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        async move { self.open_unit(&unit).await }.boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "an inbox source does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        async move {
            for (split, offset) in offsets {
                self.clean(lane_of(split)?, decode(offset)?).await?;
            }
            Ok(())
        }
        .boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        true
    }
}

struct SegmentReader {
    batches: std::vec::IntoIter<arrow_array::RecordBatch>,
    seq: u64,
}

impl fmt::Debug for SegmentReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SegmentReader({})", self.seq)
    }
}

impl SplitReader for SegmentReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        let event = self
            .batches
            .next()
            .map_or(SplitEvent::End, |b| SplitEvent::Data(Batch::new(b)));
        ready(Ok(event)).boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(self.seq + u64::from(self.batches.len() == 0))
    }
}

/// The most store requests one call has in flight.
const CONCURRENT: usize = 16;

/// The results in order, with at most [`CONCURRENT`] futures begun at a time.
async fn bounded<T, F: Future<Output = Result<T>>>(
    futures: impl Iterator<Item = F>,
) -> Result<Vec<T>> {
    // Collected first: a `map` adapter inside the stream makes the caller's future not `Send` for all
    // lifetimes. Nothing runs before it is polled.
    stream::iter(futures.collect::<Vec<_>>())
        .buffered(CONCURRENT)
        .try_collect()
        .await
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
