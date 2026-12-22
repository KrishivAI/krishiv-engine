// SPDX-License-Identifier: Apache-2.0
//! What an outer join adds to the symmetric join: rows of a preserved side that end without a match are returned with
//! NULLs for the other side.
//!
//! A stored row that met its match has a marker entry right behind it. At a barrier the rows the watermark passed are
//! read, and those without a marker returned, before their buckets are dropped. Only a preserved side is read.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use bytes::Bytes;
use krishiv_exec::Result;
use krishiv_exec::physical::StreamJoinType;
use krishiv_exec::rows::row_value::decode_rows;
use krishiv_state::KeyGroup;
use krishiv_types::batch::Batch;

use super::super::bounds::JoinSide;
use super::super::layout::{RowKey, expired_buckets};
use super::super::overlay::{Overlay, Span};
use super::{JoinTask, LAST_COMMIT, SymmetricJoin, corrupt, index, internal};
use crate::operator::EmitStep;

/// How many bytes one step of a barrier reads, about.
const STEP_BYTES: usize = 1 << 20;

/// Whether the join returns `side`'s rows without a match too.
pub(super) fn preserves(join: StreamJoinType, side: JoinSide) -> bool {
    match side {
        JoinSide::Left => matches!(join, StreamJoinType::LeftOuter | StreamJoinType::FullOuter),
        JoinSide::Right => matches!(join, StreamJoinType::RightOuter | StreamJoinType::FullOuter),
    }
}

/// How far a barrier got with the rows it evicts from the preserved sides.
#[derive(Debug)]
pub(super) struct Eviction {
    pending: Vec<(JoinSide, KeyGroup)>,
    /// The pending group under way.
    at: usize,
    /// Where its scan goes on; `None` at its start.
    from: Option<Bytes>,
}

impl SymmetricJoin {
    /// `rows` rows of `side`, given by that side's columns, with NULLs for the other side.
    pub(super) fn null_extended(
        &self,
        side: JoinSide,
        own: Vec<ArrayRef>,
        rows: usize,
    ) -> Result<RecordBatch> {
        let other = self.side(side.other()).schema.fields().iter();
        let other: Vec<ArrayRef> = other.map(|f| new_null_array(f.data_type(), rows)).collect();
        let (mut columns, right) = match side {
            JoinSide::Left => (own, other),
            JoinSide::Right => (other, own),
        };
        columns.extend(right);
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| internal(format!("a stream join built a bad outer batch: {e}")))
    }

    /// The groups this barrier reads. A group whose watermark did not move is read when the overlay has rows of it: an
    /// on-time row may have come in below the bound.
    fn eviction(&self, task: &JoinTask) -> Eviction {
        let mut pending = Vec::new();
        for side in [JoinSide::Left, JoinSide::Right] {
            let expired = self.expired_us(task, side);
            let Some(expired) = expired.filter(|_| preserves(self.spec.join_type, side)) else {
                continue;
            };
            let state = &task.sides[index(side)];
            let due = state
                .meta
                .iter()
                .filter(|(group, meta)| expired > meta.evicted_us || state.held.contains(group));
            pending.extend(due.map(|(&group, _)| (side, group)));
        }
        Eviction {
            pending,
            at: 0,
            from: None,
        }
    }

    /// The barrier's next step over the preserved rows it evicts; `None` once they are all returned.
    ///
    /// Rows in a bucket that ends at or below the bound stay for the caller to drop with their bucket. The bucket the
    /// bound falls into stays, so its evicted rows are deleted here one by one.
    pub(super) async fn return_expired(&self, task: &mut JoinTask) -> Result<Option<EmitStep>> {
        let mut eviction = match task.eviction.take() {
            Some(eviction) => eviction,
            None => self.eviction(task),
        };
        let (mut at, mut from) = (eviction.at, eviction.from.clone());
        let mut side = JoinSide::Left;
        let (mut read, mut scanned) = (0, 0);
        let mut rows: Vec<Bytes> = Vec::new();
        let mut deletes: Vec<(KeyGroup, Bytes)> = Vec::new();
        while let Some(&(next_side, group)) = eviction.pending.get(at) {
            if read >= STEP_BYTES || (next_side != side && scanned > 0) {
                break;
            }
            side = next_side;
            let state = &task.sides[index(side)];
            let (Some(expired), Some(meta)) = (self.expired_us(task, side), state.meta.get(&group))
            else {
                return Err(internal(
                    "a stream join evicts from a group it does not own",
                ));
            };
            let (start, to) = expired_buckets(group, meta.buckets.end_of(expired));
            // The committed rows of the buckets below are gone. The bucket the last bound fell into is read again also
            // when the bound did not move: the overlay may have a marker of a committed row in it.
            let (_, committed) = expired_buckets(group, meta.evicted_us);
            let start = from.take().unwrap_or(start);
            let span = Span {
                from: &start,
                to: &to,
                committed_from: (&committed).max(&start).min(&to),
            };
            let chunk = state
                .overlay
                .read(state.handle.as_ref(), LAST_COMMIT, span, STEP_BYTES - read)
                .await?;
            let mut entries = chunk.entries.into_iter().peekable();
            while let Some((key, value)) = entries.next() {
                read += key.len() + value.len();
                scanned += 1;
                let marker = entries.next_if(|(next, _)| next.starts_with(&key));
                let row = RowKey::decode(&key)
                    .ok_or_else(|| corrupt("a stored join row's key is unreadable".to_owned()))?;
                if row.event_us > expired {
                    continue;
                }
                if marker.is_none() {
                    rows.push(value);
                }
                if row.bucket_end_us > expired {
                    deletes.push((group, key));
                    deletes.extend(marker.map(|(marker, _)| (group, marker)));
                }
            }
            from = chunk.next;
            if from.is_none() {
                at += 1;
            }
        }
        let bytes = deletes.iter();
        let bytes = bytes
            .map(|(_, key)| Overlay::entry_bytes(key, &Bytes::new()))
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            task.eviction = Some(eviction);
            return Ok(Some(EmitStep::NeedMemory));
        }
        let output = if rows.is_empty() {
            None
        } else {
            let stored: Vec<&[u8]> = rows.iter().map(|value| &value[..]).collect();
            let own = decode_rows(self.side(side).schema.fields(), &stored)
                .map_err(|e| corrupt(format!("a stored join row is unreadable: {e}")))?;
            Some(self.null_extended(side, own, rows.len())?)
        };
        let state = &mut task.sides[index(side)];
        for (group, key) in deletes {
            state.held.insert(group);
            state.overlay.delete(key);
        }
        let counters = &mut task.counters.sides[index(side)];
        counters.eviction_scanned_rows += scanned;
        counters.null_rows += rows.len() as u64;
        let done = at >= eviction.pending.len();
        (eviction.at, eviction.from) = (at, from);
        if done && output.is_none() {
            return Ok(None);
        }
        task.eviction = Some(eviction);
        Ok(Some(match output {
            Some(batch) => EmitStep::Batch(Batch::new(batch)),
            None => EmitStep::Continue,
        }))
    }
}
