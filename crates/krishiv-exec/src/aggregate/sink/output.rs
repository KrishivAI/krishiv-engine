// SPDX-License-Identifier: Apache-2.0
//! Writing an aggregate's finished groups, and the memory a batch of them
//! takes beside the table it is copied from.
//!
//! A batch of groups is cut at [`STATE_BATCH_BYTES`], which the operators'
//! headroom is expected to absorb, but it always takes at least one group. A
//! count-min sketch has no such bound (one group can hold as much as the query
//! may use), and writing it copies its counters, so a batch past the cut is
//! reserved before it is built.

use std::ops::Range;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_memory::{ConsumerHandle, Reservation, SpillError, SpillFile, SpillWriter};
use krishiv_types::batch::Batch;

use super::{InMemory, Piece, Spiller, bump, chunking, chunks, out_chunk};
use crate::aggregate::accumulator::STATE_BATCH_BYTES;
use crate::aggregate::table::Table;
use crate::error::{Result, internal};

impl Piece {
    /// What copying the groups at positions `range` out takes beside the
    /// piece, held until the copy is built. Past [`STATE_BATCH_BYTES`] it is
    /// asked for through arbitration (the unread chunks can spill); below, it
    /// is held if the pool has it.
    pub(super) async fn room(
        &self,
        range: &Range<usize>,
        consumer: &Arc<ConsumerHandle>,
    ) -> Result<Reservation> {
        let need = self.table.copy_bound(&self.table.ids(range.clone()));
        let mut room = consumer.reservation();
        if need > 0 && room.try_grow(need).is_err() && need > STATE_BATCH_BYTES {
            room.grow(need).await.map_err(KrishivError::from)?;
        }
        Ok(room)
    }
}

impl Spiller {
    /// The memory for a copy of groups `ids` of `table` that is written to a
    /// file (blocking work, so no arbitration): `None` up to
    /// [`STATE_BATCH_BYTES`]. What it draws of a headroom lent to the writer
    /// returns there.
    pub(super) fn copy_room(
        &self,
        table: &Table,
        ids: &[u32],
    ) -> std::result::Result<Option<Reservation>, SpillError> {
        self.reserve_copy(table.copy_bound(ids))
    }

    /// [`copy_room`](Self::copy_room) for a copy of `need` bytes.
    pub(super) fn reserve_copy(
        &self,
        need: usize,
    ) -> std::result::Result<Option<Reservation>, SpillError> {
        if need <= STATE_BATCH_BYTES {
            return Ok(None);
        }
        let mut room = self.consumer.reservation();
        if let Some(cap) = self.lent_credit {
            room = room.releasing_to_credit_up_to(cap);
        }
        room.try_grow(need)?;
        Ok(Some(room))
    }

    /// Writes `chunks` of an in-memory result to one output file
    /// (blocking I/O); the writer's scratch may use the pool's
    /// spill-scratch floor.
    pub(super) fn write_chunks(&self, mem: &InMemory, chunks: Range<usize>) -> Result<SpillFile> {
        let schema = Arc::clone(&self.core.output_schema);
        let scratch = self.consumer.reservation().for_spill_scratch();
        let mut w = self.scope.writer(schema, scratch)?;
        for chunk in chunks {
            self.query.check_cancelled()?;
            let (piece, range) = mem.piece(chunk, false)?;
            let _room = self.copy_room(&piece.table, &piece.table.ids(range.clone()))?;
            // In slices whose scratch fits a table's spill headroom, as the
            // table's own spills: a compressed write's scratch is about four
            // times what it encodes, and the pool may be full.
            crate::join::write_in_slices(&mut w, &piece.batch(range)?, chunking::SPILL_FRAME)?;
        }
        self.finish(w)
    }

    /// Writes the final output of `table` to `out` (blocking I/O).
    pub(super) fn write_output(&self, table: &Table, out: &mut SpillWriter) -> Result<()> {
        let n = u32::try_from(table.len()).map_err(|_| internal("too many groups".to_owned()))?;
        let ids = table.ids(0..table.len());
        let size = out_chunk(table.memory_size(), table.len(), self.batch_size);
        for chunk in chunks(&ids, size, table).flat_map(|c| cut_by_bytes(table, c)) {
            self.query.check_cancelled()?;
            let _room = self.copy_room(table, chunk)?;
            let b = Batch::new(table.output_batch(chunk)?);
            out.write(&b).map_err(KrishivError::from)?;
        }
        bump(&self.counters.groups, u64::from(n));
        bump(&self.counters.hash_entries, u64::from(n));
        bump(&self.counters.hash_buckets, table.buckets() as u64);
        Ok(())
    }
}

/// `ids` in batches of large sketches cut at [`STATE_BATCH_BYTES`], each of at
/// least one group; whole for the other aggregates.
pub(super) fn cut_by_bytes<'a>(
    table: &'a Table,
    ids: &'a [u32],
) -> impl Iterator<Item = &'a [u32]> {
    let mut rest = ids;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let (now, later) = rest.split_at(table.state_cut(rest).clamp(1, rest.len()));
        rest = later;
        Some(now)
    })
}
