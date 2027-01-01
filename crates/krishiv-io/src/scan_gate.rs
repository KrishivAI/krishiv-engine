// SPDX-License-Identifier: Apache-2.0
//! [`ScanGate`]: the decode working sets of one query's scan streams
//! (ADR 0007).
//!
//! Held shares are released by the consumer's next call: an operator must not keep a scan's batch while it waits on
//! another scan's first batch.
//!
//! A stream's [`Reservation`](krishiv_memory::Reservation) covers its
//! prefetch. What its decoder holds, the bytes it buffers and the unit it
//! decodes ([`Decoder::working_bytes`](crate::Decoder::working_bytes): a
//! Parquet row group's chunks handed to its reader, decompressed pages, the
//! batch being built), is the stream's *share* of the gate, reserved
//! through one consumer of the query's pool that the gate registers:
//!
//! - **Admission.** A stream grows its share for a unit before the unit's
//!   bytes are fetched. It is granted at once while the shares stay within the
//!   gate's budget (a part of the query's memory limit) and the pool has
//!   room. Otherwise, while another stream holds a share, the stream waits
//!   for a share to be returned: the query's decode concurrency shrinks to
//!   what its memory allows. A stream with no other to wait for asks the
//!   pool with spilling but no abort
//!   ([`MemoryPool::reserve_without_abort`]), and if that cannot make room
//!   it goes on without the bytes, counted as over-committed.
//! - **Turns.** A stream whose driver waits for an ordered result's turn is
//!   *parked* ([`ScanStream::park`](crate::ScanStream::park)): that turn
//!   may belong to a driver waiting here for this very share. Only a stream
//!   whose [`ScanTurn`] is on (its driver holds the result's smallest key)
//!   stops waiting for parked shares, and a turn that comes on wakes it, so
//!   a wait never closes a cycle. Every other stream waits for parked
//!   shares as for any other: parking does not raise the bound below. The
//!   turn is on for one driver at a time, and only while its stream reads
//!   that driver's smallest key: the driver moves its turn when it claims
//!   its next morsel, before the stream asks for that morsel's unit, and a
//!   driver that has claimed none has no turn (the result's
//!   `Sink::claimed`). A turn left on past its morsel would let each
//!   driver in turn pass the parked shares once and park holding one unit
//!   more (MEM-HANG review of 1f31ca8de).
//! - **Revocation.** The shares are a last-resort spill victim
//!   ([`Spillable::last_resort`]): when spilling everything else cannot
//!   fund a request, the arbitrator revokes them, at once and without I/O,
//!   and they become over-committed until their units end. A share never
//!   makes the arbitrator abort a query: it gives way first.
//! - **Held shares.** A format whose fetched bytes become the batch's
//!   ([`Decoder::holds_batches`](crate::Decoder::holds_batches): `binaryFile`,
//!   where one unit is a whole file) asks with `acquire_held`: it waits for
//!   other streams like any share, but is never over-committed (no room is
//!   an error, before anything is fetched) and never revoked. Other held
//!   shares come back only when their consumers ask for the next batch, and
//!   a consumer may be blocked on this very stream. So with only held shares
//!   around, the budget does not apply (the pool alone decides). While another
//!   held share's stream is still working on its unit, the wait lasts however
//!   long a decode takes (`STUCK_WAIT` at most, for a stream nothing polls).
//!   Once every one has handed its batch over ([`ScanGate::delivered`]) or is
//!   parked, only consumers can return them: the wait lasts `HELD_WAIT`, then
//!   the pool is asked and the read fails with `UNABLE_TO_ACQUIRE_MEMORY`.
//!   The query finishes or fails, never hangs.
//! - **End.** A share is returned at its unit's end, and waiting streams
//!   are woken.
//!
//! Over-committed bytes are what the pool does not see. Admission keeps
//! them to about the budget, or one unit when a single unit is larger (a
//! stream that already holds a unit's bytes grows its share without
//! waiting), plus one unit for the stream whose turn is on while others
//! are parked, and they are reported ([`ScanGate::overcommitted`]). The
//! budget is a share of the query's limit rather than a per-driver
//! constant, so it scales with the limit.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use krishiv_memory::{ConsumerId, MemoryError, MemoryPool, SpillTicket, Spillable};

/// How long a held share waits for other held shares to come back before it
/// asks the pool and fails (module docs, held shares).
const HELD_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// The same while another held share's stream has not yet handed its batch over (module docs).
const STUCK_WAIT: std::time::Duration = std::time::Duration::from_secs(300);

/// Whether a stream's driver holds an ordered result's turn (module docs,
/// turns). The result's sink sets it; the gate reads it while the stream
/// waits for a share, and is woken when it comes on.
#[derive(Debug, Default)]
pub struct ScanTurn {
    on: std::sync::atomic::AtomicBool,
    changed: tokio::sync::Notify,
}

impl ScanTurn {
    /// A turn that is off.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the turn; one that comes on wakes the stream waiting with it.
    pub fn set(&self, on: bool) {
        if !self.on.swap(on, Ordering::AcqRel) && on {
            self.changed.notify_waiters();
        }
    }

    /// Whether the turn is on.
    #[must_use]
    pub fn is_on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }
}

/// One stream's share: reserved in the pool and over-committed bytes.
#[derive(Debug, Default, Clone, Copy)]
struct Share {
    reserved: usize,
    over: usize,
    /// The stream asks the pool for a share with other streams waiting
    /// meanwhile.
    claim: bool,
    /// The stream's driver waits downstream of the scan (module docs).
    parked: bool,
    /// The bytes are a batch's: never revoked (module docs, held shares).
    held: bool,
    /// The batch is with the consumer, which alone returns the share.
    delivered: bool,
}

impl Share {
    fn bytes(self) -> usize {
        self.reserved.saturating_add(self.over)
    }

    fn active(self) -> bool {
        self.bytes() > 0 || self.claim
    }
}

#[derive(Debug, Default)]
struct State {
    shares: BTreeMap<u64, Share>,
    /// Streams with an active share.
    active: usize,
    /// Bytes of all shares.
    bytes: usize,
    /// Over-committed bytes of all shares.
    over: usize,
}

impl State {
    /// Replaces stream `id`'s share, keeping the totals.
    fn set(&mut self, id: u64, share: Share) {
        let old = self.shares.get(&id).copied().unwrap_or_default();
        self.bytes = self
            .bytes
            .saturating_sub(old.bytes())
            .saturating_add(share.bytes());
        self.over = self
            .over
            .saturating_sub(old.over)
            .saturating_add(share.over);
        match (old.active(), share.active()) {
            (false, true) => self.active += 1,
            (true, false) => self.active -= 1,
            _ => {}
        }
        if share.active() {
            self.shares.insert(id, share);
        } else {
            self.shares.remove(&id);
        }
    }

    fn get(&self, id: u64) -> Share {
        self.shares.get(&id).copied().unwrap_or_default()
    }

    /// Whether a stream other than `id` holds a share admission waits for:
    /// any, or with `turn` on only one that is not parked (module docs).
    fn busy_other(&self, id: u64, turn: bool) -> bool {
        self.shares
            .iter()
            .any(|(&other, s)| other != id && s.active() && !(turn && s.parked))
    }

    /// Whether a stream other than `id` holds a held share and is still working towards its batch.
    fn others_working(&self, id: u64) -> bool {
        self.shares
            .iter()
            .any(|(&other, s)| other != id && s.held && s.bytes() > 0 && !s.delivered && !s.parked)
    }

    /// Whether every other active share is a held one (or a claim by a held
    /// stream is the only thing active). Held shares come back only when
    /// their consumer asks for the next batch, so waiting for them can wait
    /// on a blocked driver.
    fn others_all_held(&self, id: u64) -> bool {
        self.shares
            .iter()
            .all(|(k, s)| *k == id || s.held || !s.active())
    }
}

/// The gate's state, which its spill hook reaches weakly.
#[derive(Debug)]
struct Inner {
    /// The query's pool, and the gate's consumer in it.
    pool: Arc<dyn MemoryPool>,
    id: ConsumerId,
    /// The consumer's spill hook (the pool holds it weakly).
    _hook: Arc<Revoke>,
    budget: usize,
    state: Mutex<State>,
    /// Bytes reserved in the pool for all shares.
    reserved: AtomicUsize,
    /// Of them, the bytes revocation may take (the spill hook's snapshot).
    revocable: AtomicUsize,
    released: tokio::sync::Notify,
    overcommitted: AtomicU64,
    revoked: AtomicU64,
    /// The most over-committed bytes held at once.
    peak_over: AtomicUsize,
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn try_reserve(&self, bytes: usize) -> bool {
        self.pool.try_reserve(self.id, bytes).is_ok()
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            self.pool.release(self.id, bytes);
        }
    }

    fn over_committed(&self, bytes: usize) {
        self.overcommitted
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Sets `id`'s share, keeping the spill hook's snapshot, and wakes the
    /// waiting streams if bytes were returned.
    fn set(&self, st: &mut State, id: u64, share: Share) {
        let old = st.get(id);
        st.set(id, share);
        let reserved = st.shares.values().map(|s| s.reserved).sum();
        self.reserved.store(reserved, Ordering::Release);
        let revocable = st
            .shares
            .values()
            .filter(|s| !s.held)
            .map(|s| s.reserved)
            .sum();
        self.revocable.store(revocable, Ordering::Release);
        self.peak_over.fetch_max(st.over, Ordering::Relaxed);
        // A held stream that starts working lengthens the others' wait (`waits_on_held`).
        let works = share.held
            && share.bytes() > 0
            && !share.delivered
            && (old.delivered || old.bytes() == 0);
        if works
            || share.bytes() < old.bytes()
            || (old.active() && !share.active())
            || (share.parked && !old.parked)
            || (share.delivered && !old.delivered)
        {
            self.released.notify_waiters();
        }
    }
}

/// The spill hook: revokes reserved shares (module docs).
#[derive(Debug)]
struct Revoke(Weak<Inner>);

impl Spillable for Revoke {
    fn spillable_bytes(&self) -> usize {
        self.0
            .upgrade()
            .map_or(0, |i| i.revocable.load(Ordering::Acquire))
    }

    fn request_spill(&self, target: usize) -> SpillTicket {
        let Some(inner) = self.0.upgrade() else {
            return SpillTicket::ready(0);
        };
        let mut st = inner.state();
        let mut ids: Vec<(usize, u64)> = st
            .shares
            .iter()
            .filter(|(_, s)| s.reserved > 0 && !s.held)
            .map(|(&id, s)| (s.reserved, id))
            .collect();
        // Largest first: the fewest streams over-commit.
        ids.sort_unstable_by(|a, b| b.cmp(a));
        let mut freed = 0usize;
        for (_, id) in ids {
            if freed >= target {
                break;
            }
            let mut share = st.get(id);
            let take = share.reserved;
            share.reserved = 0;
            share.over = share.over.saturating_add(take);
            inner.set(&mut st, id, share);
            freed = freed.saturating_add(take);
        }
        drop(st);
        inner.release(freed);
        inner.over_committed(freed);
        inner
            .revoked
            .fetch_add(u64::try_from(freed).unwrap_or(u64::MAX), Ordering::Relaxed);
        SpillTicket::ready(freed)
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }

    fn last_resort(&self) -> bool {
        true
    }
}

/// A stream's claim while it asks the pool for a share; dropping it
/// withdraws the claim (the request was cancelled).
struct Claim<'a> {
    inner: &'a Inner,
    id: u64,
    armed: bool,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut st = self.inner.state();
        let mut share = st.get(self.id);
        share.claim = false;
        self.inner.set(&mut st, self.id, share);
    }
}

/// See the module docs.
#[derive(Debug)]
pub struct ScanGate {
    inner: Arc<Inner>,
    next_id: AtomicU64,
}

impl Drop for ScanGate {
    fn drop(&mut self) {
        self.inner.pool.unregister(self.inner.id);
    }
}

impl ScanGate {
    /// A gate whose shares are reserved in `pool` and together stay within
    /// `budget` bytes while more than one stream holds one.
    #[must_use]
    pub fn new(pool: &Arc<dyn MemoryPool>, budget: usize) -> Self {
        let inner = Arc::new_cyclic(|me| {
            let hook = Arc::new(Revoke(Weak::clone(me)));
            let id = pool.register(
                "FileScanDecode",
                Some(Arc::clone(&hook) as Arc<dyn Spillable>),
            );
            Inner {
                pool: Arc::clone(pool),
                id,
                _hook: hook,
                budget,
                state: Mutex::new(State::default()),
                reserved: AtomicUsize::new(0),
                revocable: AtomicUsize::new(0),
                released: tokio::sync::Notify::new(),
                overcommitted: AtomicU64::new(0),
                revoked: AtomicU64::new(0),
                peak_over: AtomicUsize::new(0),
            }
        });
        Self {
            inner,
            next_id: AtomicU64::new(0),
        }
    }

    /// A new stream's id for [`acquire`](Self::acquire) and friends.
    pub(crate) fn stream_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Grows stream `id`'s share by `bytes` when that needs no wait: the
    /// share stays within the budget (or no other stream is active) and the
    /// pool has room. `false` leaves the share as it was.
    pub(crate) fn try_acquire(&self, id: u64, bytes: usize) -> bool {
        let inner = &self.inner;
        let mut st = inner.state();
        Self::grant_now(inner, &mut st, id, bytes, false)
    }

    /// [`try_acquire`](Self::try_acquire) for bytes that become a batch's.
    pub(crate) fn try_acquire_held(&self, id: u64, bytes: usize) -> bool {
        let inner = &self.inner;
        let mut st = inner.state();
        Self::grant_now(inner, &mut st, id, bytes, true)
    }

    /// The fast path of [`acquire`](Self::acquire) under the state lock.
    fn grant_now(inner: &Inner, st: &mut State, id: u64, bytes: usize, held: bool) -> bool {
        let mut share = st.get(id);
        let others = st.active - usize::from(share.active());
        let within = st.bytes.saturating_add(bytes) <= inner.budget;
        // A held share never waits for held shares (module docs): the pool
        // alone decides, and no room is an error.
        let only_held = held && st.others_all_held(id);
        if (within || others == 0 || only_held) && inner.try_reserve(bytes) {
            share.reserved = share.reserved.saturating_add(bytes);
            share.held |= held;
            share.delivered = false;
            inner.set(st, id, share);
            return true;
        }
        false
    }

    /// Grows stream `id`'s share by `bytes` (module docs, admission and
    /// turns), and returns how many of them are over-committed.
    ///
    /// # Errors
    /// [`MemoryError`] if the query was aborted.
    pub(crate) async fn acquire(
        &self,
        id: u64,
        bytes: usize,
        turn: Option<&ScanTurn>,
    ) -> Result<usize, MemoryError> {
        self.acquire_as(id, bytes, false, turn).await
    }

    /// Grows stream `id`'s share by `bytes` that become a batch's (module
    /// docs, held shares).
    ///
    /// # Errors
    /// [`MemoryError::Exhausted`] if the pool has no room for them and no
    /// other stream's share can be waited for; [`MemoryError`] if the query
    /// was aborted.
    pub(crate) async fn acquire_held(
        &self,
        id: u64,
        bytes: usize,
        turn: Option<&ScanTurn>,
    ) -> Result<(), MemoryError> {
        self.acquire_as(id, bytes, true, turn).await.map(|_| ())
    }

    async fn acquire_as(
        &self,
        id: u64,
        bytes: usize,
        held: bool,
        turn: Option<&ScanTurn>,
    ) -> Result<usize, MemoryError> {
        let inner = &self.inner;
        let mut expired = false;
        loop {
            let mut waits_on_held = None;
            // Listen before looking, so a release or a turn that comes on in
            // between still wakes us.
            let released = inner.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            let came = turn.map(|t| t.changed.notified());
            tokio::pin!(came);
            if let Some(c) = came.as_mut().as_pin_mut() {
                c.enable();
            }
            let claimed = {
                let mut st = inner.state();
                if Self::grant_now(inner, &mut st, id, bytes, held) {
                    return Ok(0);
                }
                let mut share = st.get(id);
                let on = turn.is_some_and(ScanTurn::is_on);
                let on_held = held && st.others_all_held(id);
                if st.busy_other(id, on) && share.bytes() == 0 && !(on_held && expired) {
                    waits_on_held = on_held.then(|| {
                        if st.others_working(id) {
                            STUCK_WAIT
                        } else {
                            HELD_WAIT
                        }
                    });
                    false
                } else {
                    // Active while it asks, so the other streams wait.
                    share.claim = true;
                    inner.set(&mut st, id, share);
                    true
                }
            };
            if !claimed {
                // Whichever comes first: a share returned or the turn on.
                let woken = std::future::poll_fn(|cx| {
                    if released.as_mut().poll(cx).is_ready() {
                        return std::task::Poll::Ready(());
                    }
                    match came.as_mut().as_pin_mut() {
                        Some(c) => c.poll(cx),
                        None => std::task::Poll::Pending,
                    }
                });
                if let Some(wait) = waits_on_held {
                    // Only consumers can return what is waited for in the end,
                    // and one may be blocked on this stream: wait a while,
                    // then ask the pool, which refuses.
                    expired = tokio::time::timeout(wait, woken).await.is_err();
                } else {
                    woken.await;
                }
                continue;
            }
            // Withdraws the claim if this future is dropped while it waits
            // for spills.
            let mut claim = Claim {
                inner,
                id,
                armed: true,
            };
            let got = inner.pool.reserve_without_abort(inner.id, bytes).await;
            claim.armed = false;
            let mut st = inner.state();
            // Revocation may have moved this share's bytes meanwhile.
            let mut now = st.get(id);
            now.claim = false;
            let result = match got {
                Ok(()) => {
                    now.reserved = now.reserved.saturating_add(bytes);
                    now.held |= held;
                    now.delivered = false;
                    Ok(0)
                }
                Err(MemoryError::Exhausted { .. }) if !held => {
                    now.over = now.over.saturating_add(bytes);
                    inner.over_committed(bytes);
                    Ok(bytes)
                }
                Err(e) => Err(e),
            };
            inner.set(&mut st, id, now);
            return result;
        }
    }

    /// Shrinks stream `id`'s share to `bytes`, over-committed bytes first,
    /// returns the reserved rest to the pool, and returns how many
    /// over-committed bytes it dropped (granted without a reservation, or
    /// revoked), so a byte is counted once whichever way it got there.
    pub(crate) fn shrink(&self, id: u64, bytes: usize) -> usize {
        let inner = &self.inner;
        let mut st = inner.state();
        let mut share = st.get(id);
        let mut excess = share.bytes().saturating_sub(bytes);
        let over = excess.min(share.over);
        share.over -= over;
        excess -= over;
        share.reserved -= excess.min(share.reserved);
        inner.set(&mut st, id, share);
        drop(st);
        inner.release(excess);
        over
    }

    /// Marks stream `id`'s share parked or not (module docs): while parked,
    /// admission does not wait for it. A stream without a share has nothing
    /// to mark.
    pub(crate) fn park(&self, id: u64, parked: bool) {
        let inner = &self.inner;
        let mut st = inner.state();
        let mut share = st.get(id);
        if share.active() && share.parked != parked {
            share.parked = parked;
            inner.set(&mut st, id, share);
        }
    }

    /// Marks stream `id`'s held share as handed to the consumer (module docs, held shares).
    pub(crate) fn delivered(&self, id: u64) {
        let inner = &self.inner;
        let mut st = inner.state();
        let mut share = st.get(id);
        if share.active() && !share.delivered {
            share.delivered = true;
            inner.set(&mut st, id, share);
        }
    }

    /// Stream `id`'s consumer asked for the next batch: its stream works again.
    pub(crate) fn working(&self, id: u64) {
        let inner = &self.inner;
        let mut st = inner.state();
        let mut share = st.get(id);
        if share.active() && share.delivered {
            share.delivered = false;
            inner.set(&mut st, id, share);
        }
    }

    /// Stream `id`'s share in bytes (reserved and over-committed).
    pub(crate) fn share(&self, id: u64) -> usize {
        self.inner.state().get(id).bytes()
    }

    /// Bytes of all shares.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.inner.state().bytes
    }

    /// Streams holding a share.
    #[must_use]
    pub fn active(&self) -> usize {
        self.inner.state().active
    }

    /// Bytes of the shares reserved in the pool.
    #[must_use]
    pub fn reserved(&self) -> usize {
        self.inner.reserved.load(Ordering::Acquire)
    }

    /// Bytes of shares held without a reservation so far (taken while the
    /// pool had no room, or revoked), in total.
    #[must_use]
    pub fn overcommitted(&self) -> u64 {
        self.inner.overcommitted.load(Ordering::Relaxed)
    }

    /// Bytes of shares the arbitrator revoked so far, in total.
    #[must_use]
    pub fn revoked(&self) -> u64 {
        self.inner.revoked.load(Ordering::Relaxed)
    }

    /// Over-committed bytes held now: in use by decoders, not reserved in
    /// the pool.
    #[must_use]
    pub fn unreserved(&self) -> usize {
        self.inner.state().over
    }

    /// The most over-committed bytes held at once so far: the most the
    /// decoders used beyond what the pool saw.
    #[must_use]
    pub fn peak_unreserved(&self) -> usize {
        self.inner.peak_over.load(Ordering::Relaxed)
    }
}

/// One stream's share of a [`ScanGate`], for a scan that decodes with its own
/// reader instead of a [`ScanStream`](crate::ScanStream) (a table format's
/// library). Admission, over-commit and revocation are the gate's (module
/// docs); the share has no turn, and only its first bytes can wait: once it
/// holds some, growth is over-committed. Dropping it returns the bytes.
#[derive(Debug)]
pub struct ScanShare {
    gate: Arc<ScanGate>,
    id: u64,
}

impl ScanShare {
    /// An empty share of `gate`.
    #[must_use]
    pub fn new(gate: &Arc<ScanGate>) -> Self {
        Self {
            gate: Arc::clone(gate),
            id: gate.stream_id(),
        }
    }

    /// Sets the share to `bytes`. Growth waits for other streams' shares as
    /// a unit's admission does, unless this share already holds bytes; what
    /// the pool cannot give is over-committed. Shrinking never waits.
    ///
    /// # Errors
    /// [`MemoryError`] if the query was aborted.
    pub async fn resize(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let more = bytes.saturating_sub(self.bytes());
        if more == 0 {
            self.gate.shrink(self.id, bytes);
        } else if !self.gate.try_acquire(self.id, more) {
            self.gate.acquire(self.id, more, None).await?;
        }
        Ok(())
    }

    /// The share in bytes, reserved and over-committed.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.gate.share(self.id)
    }
}

impl Drop for ScanShare {
    fn drop(&mut self) {
        self.gate.shrink(self.id, 0);
    }
}

#[cfg(test)]
mod tests;
