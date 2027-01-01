// SPDX-License-Identifier: Apache-2.0
//! Reservation helpers of the aggregate's breaker: growing a table's
//! reservation to what it needs, handing bytes between reservations, and
//! the spill headroom lent to a writer and taken back; what a driver's
//! spill would free, published and judged against a refusal.

use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrdering;

use krishiv_memory::{ConsumerHandle, Reservation, SpillError, SpillWriter, Spillable as _};

use super::{HEADROOM, HashAggregate, Local, Run, Spiller, global, sorted_runs};
use crate::aggregate::table::Table;
use crate::context::TaskContext;
use crate::error::Result;

/// Grows `r` to `want` bytes; `Err(missing)` if the pool refuses.
pub(super) fn reserve_to(r: &mut Reservation, want: usize) -> Result<(), usize> {
    let need = want.saturating_sub(r.size());
    if need > 0 && r.try_grow(need).is_err() {
        return Err(need);
    }
    Ok(())
}

/// Grows `r` to `want` less what arbitration already granted (`granted`).
pub(super) fn reserve_shortfall(
    r: &mut Reservation,
    granted: &[Reservation],
    want: usize,
) -> Result<(), usize> {
    reserve_to(
        r,
        want.saturating_sub(granted.iter().map(Reservation::size).sum()),
    )
}

/// Up to `bytes` taken from the end of `from`: whole reservations, then a
/// split of the next one.
pub(super) fn take_bytes(from: &mut Vec<Reservation>, mut bytes: usize) -> Vec<Reservation> {
    let mut out = Vec::new();
    while bytes > 0 {
        let Some(r) = from.last_mut() else { break };
        if r.size() <= bytes {
            bytes -= r.size();
            out.extend(from.pop());
        } else {
            out.push(r.split(bytes));
            bytes = 0;
        }
    }
    out
}

pub(super) fn shrink_to(r: &mut Reservation, keep: usize) {
    r.shrink(r.size().saturating_sub(keep));
}

/// Moves the combined tables' bytes to the spilling driver's consumer
/// (from the combined tables' own consumer, or with no spill scope another
/// driver's, without passing through the pool) and marks that consumer as writing until the returned
/// guard drops: until the tables are freed, their bytes count as about to
/// be released, so another driver's round that cannot spill waits for them
/// instead of failing (`ConsumerHandle::spilling`). Take it only for a
/// write with no arbitration inside (a blocking job). A table whose
/// transfer is refused keeps its consumer and is freed all the same.
pub(super) fn charged_to_writer(
    tables: &mut [(u32, Table, Reservation)],
    ctx: &TaskContext,
) -> krishiv_memory::SpillWriting {
    let own = ctx.consumer().consumer();
    for (_, _, r) in tables.iter_mut() {
        if r.consumer() != own.id() {
            let _ = r.transfer_to(own);
        }
    }
    own.spilling()
}

/// A table's headroom lent to the writer of its run, as the consumer's
/// credit and not through the pool: another driver could take it there
/// before the writer's first frame or between two, and under a small limit
/// the pool's spill-scratch floor alone is less than one frame's scratch, so
/// the write, and with it the query, failed (issue #1150). What the writer
/// leaves goes back to the pool when this drops; scratch a frame needed
/// beyond the loan goes back when that frame ends, since it may come from
/// that floor, which other drivers' frames wait for. Credit the consumer held
/// before stays.
pub(super) struct LentHeadroom {
    consumer: Arc<ConsumerHandle>,
    before: usize,
}

impl LentHeadroom {
    /// Lends the headroom of `r` to the run writers of the returned spiller.
    /// A reservation another consumer kept (a refused transfer) gives it to
    /// the pool: credit is its consumer's own.
    pub(super) fn lend(s: &Spiller, r: &mut Reservation) -> (Spiller, Self) {
        let consumer = Arc::clone(&s.consumer);
        let before = consumer.credit();
        let lent = if r.consumer() == consumer.id() {
            let lent = HEADROOM.min(r.size());
            r.shrink_to_credit(lent);
            lent
        } else {
            r.shrink(HEADROOM);
            0
        };
        let mut s = s.clone();
        s.lent_credit = Some(before.saturating_add(lent));
        (s, Self { consumer, before })
    }
}

impl Drop for LentHeadroom {
    fn drop(&mut self) {
        let left = self.consumer.credit().saturating_sub(self.before);
        drop(self.consumer.reservation_from_credit(left));
    }
}

impl Spiller {
    /// [`run_writer`](Self::run_writer) with the spill's own error.
    pub(super) fn floor_writer(&self) -> std::result::Result<SpillWriter, SpillError> {
        let mut scratch = self.consumer.reservation().for_spill_scratch();
        if let Some(cap) = self.lent_credit {
            scratch = scratch.releasing_to_credit_up_to(cap);
        }
        self.scope
            .writer(Arc::clone(&self.core.state_schema), scratch)
    }

    /// [`write_run`](Self::write_run) of a table whose reservation `r`
    /// lends its headroom to the writer, for the whole run.
    pub(super) fn write_run_lent(
        &self,
        table: &Table,
        r: &mut Reservation,
        from: usize,
        level: u32,
        partition: u32,
    ) -> Result<Run> {
        let (s, _lent) = LentHeadroom::lend(self, r);
        s.write_run(table, from, level, partition)
    }
}

/// Releases the headroom of `r` for a spill file's scratch memory (see
/// [`HEADROOM`]); the writer or reader of the same consumer reserves it
/// right after.
pub(super) fn lend_headroom(r: &mut Reservation) -> usize {
    let lent = HEADROOM.min(r.size());
    r.shrink(lent);
    lent
}

/// [`lend_headroom`] of only what `r` holds above `used` bytes (0 once a
/// refused write could not take the headroom back): never bytes the table
/// still occupies.
pub(super) fn lend_headroom_above(r: &mut Reservation, used: usize) -> usize {
    let lent = HEADROOM.min(r.size().saturating_sub(used));
    r.shrink(lent);
    lent
}

/// Takes back `lent` bytes of headroom after spill I/O, if the pool still
/// has them (the next `reserve_to` asks again otherwise).
pub(super) fn regrow(r: &mut Reservation, lent: usize) {
    if r.try_grow(lent).is_err() {
        // Not fatal: the headroom is requested again with the next batch.
    }
}

impl HashAggregate {
    /// Publishes what this driver's spill frees: its table, its run table
    /// (pending runs moved into the table, which the spill writes, or the
    /// spare capacity it drops) and the tables
    /// finished drivers combined (`spill` writes both). Without the run
    /// table a driver whose memory is in its runs offers its self-spill
    /// nothing, and a refusal fails where the hash path would spill.
    pub(super) fn publish_spillable(&self, l: &Local) -> crate::error::Result<()> {
        if self.core.spec.spill.is_some() {
            let combined = global(&l.global)?.combined.load(AtomicOrdering::Relaxed);
            let runs = l.runs.as_ref().map_or(0, sorted_runs::Runs::spillable);
            l.signal
                .set_spillable_bytes(l.table.memory_size() + runs + combined);
        }
        Ok(())
    }

    /// Whether the driver's self-spill would free the `missing` bytes a
    /// slice was refused: a spilling aggregate whose table and combined
    /// tables (what that spill writes, as the refusal published them on
    /// its signal) hold at least that much spills rather than applies
    /// smaller slices. A table a spill would not shrink (a global
    /// aggregate's one group) slices.
    pub(super) fn spill_makes_room(&self, l: &Local, missing: usize) -> bool {
        let runs = l.runs.as_ref().map_or(0, sorted_runs::Runs::spillable);
        if self.core.spec.spill.is_none() || (l.table.not_worth_spilling() && runs == 0) {
            return false;
        }
        // What the refused slice published: one read of `combined`, so a
        // combine in between cannot make the driver ask for a spill its
        // signal does not offer.
        l.signal.spillable_bytes() >= missing
    }
}
