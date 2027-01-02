// SPDX-License-Identifier: Apache-2.0
//! Consumer registrations that unregister themselves, with grant credit.
//!
//! A sync operator whose `try_grow` fails returns `NeedMemory { bytes }`
//! with its state unchanged; the driver reserves the bytes outside the
//! operator ([`crate::SpillOwner::reserve`]) and calls the operator again
//! with the same input. The bytes the driver obtained are parked on the
//! [`ConsumerHandle`] as **grant credit**, and the operator's next
//! `try_grow` on a reservation made from the handle takes them from the
//! credit instead of the pool, so the retry never reserves twice. The driver
//! returns credit the retry did not use ([`ConsumerHandle::release_credit`]).
//!
//! Credit is touched only by the owning driver's task (grant, retry,
//! release), so it needs no loom model of its own; the atomics only make the
//! handle `Sync`. Settling a grant wakes rounds through the pool's
//! `ReleaseSignal`, which is loom-modelled. A [`Reservation::new`] on a
//! handle's id neither draws credit nor keeps the consumer registered: use
//! [`ConsumerHandle::reservation`].
//!
//! The pool sees the grant too ([`GrantCredit`],
//! [`MemoryPool::register_with_credit`]): from the grant until the driver
//! settles its retry ([`ConsumerHandle::settle_grant`]) the bytes are about
//! to be used or returned, so an arbitration round that needs them waits for
//! the retry rather than failing (ADR 0007 update 2026-11-06).

use std::fmt;
use std::sync::{Arc, OnceLock, Weak};

use crate::pool::Shared;
use crate::sync::{AtomicU64, AtomicUsize, Ordering};
use crate::{ConsumerId, MemoryPool, Reservation, Spillable};

/// Spill files and bytes written by spill writers of one or more consumers
/// (one operator's consumers in every driver share one), for metrics.
/// Counted when a [`crate::SpillWriter`] made with a reservation from a
/// [`ConsumerHandle`] finishes its file.
#[derive(Debug, Default)]
pub struct SpillStats {
    files: AtomicU64,
    bytes: AtomicU64,
    /// Bytes held by reservations of every consumer sharing these stats, and
    /// the most they held at once.
    held: AtomicUsize,
    peak: AtomicUsize,
}

impl SpillStats {
    /// Spill files written.
    pub fn files(&self) -> u64 {
        self.files.load(Ordering::Relaxed)
    }

    /// Bytes written to spill files (as stored: compressed, with framing).
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// The most bytes the reservations of all consumers sharing these stats
    /// held at the same moment (a true peak, not a sum of per-consumer peaks).
    pub fn peak_held(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub(crate) fn record(&self, bytes: u64) {
        // Statistics only: no other memory is published through these.
        self.files.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// What a consumer can be marked as doing; a consumer can hold several marks,
/// and each more than once.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Mark {
    /// A spill write in progress ([`SpillWriting`]): the memory is about to
    /// be released, so rounds wait for it before they fail a request.
    Writing,
    /// A cohort seat holding memory the member frees on its own
    /// ([`ConsumerHandle::join_cohort`], [`crate::SeatState::Holding`]):
    /// rounds wait for it, as for a spill write, before they fail a request
    /// or abort a query.
    Holding,
    /// A breaker's finalize in progress ([`Finishing`]): the memory becomes
    /// spillable (or is released) when it ends, so rounds wait for it, then
    /// spill, before they fail a request.
    Finishing,
    /// Inside an arbitration round of its own (or queued for one): its
    /// credit then waits on that round and is not counted as in flight.
    Waiting,
}

impl Mark {
    /// Each count has 16 bits of the word. Guards and seats of one consumer
    /// are a few per driver or spill job, far below that.
    const fn shift(self) -> u32 {
        16 * self as u32
    }

    const fn one(self) -> u64 {
        1 << self.shift()
    }
}

/// The marks of a consumer at one moment ([`GrantCredit::marks`]).
#[derive(Clone, Copy)]
pub(crate) struct Marks(u64);

impl Marks {
    /// How often the consumer is marked as `mark`.
    pub(crate) const fn count(self, mark: Mark) -> u64 {
        (self.0 >> mark.shift()) & 0xffff
    }

    /// Whether the consumer is marked as `mark`.
    pub(crate) const fn has(self, mark: Mark) -> bool {
        self.count(mark) > 0
    }
}

/// A consumer's grant credit: bytes reserved in the pool for it and not yet
/// held by a reservation, and the driver's grant not yet settled. Its
/// [`ConsumerHandle`] owns it; the pool reads it
/// ([`MemoryPool::register_with_credit`]) so arbitration can tell memory a
/// retry is about to use or return from memory in use.
#[derive(Default)]
pub struct GrantCredit {
    bytes: AtomicUsize,
    /// Bytes granted by [`crate::SpillOwner::reserve_for`] whose retry has
    /// not ended yet ([`ConsumerHandle::settle_grant`]).
    unsettled: AtomicUsize,
    /// What the consumer is doing that frees its memory, or keeps it from
    /// doing so: the counts of [`Mark`], all in one word, so that a round
    /// reads them at one moment ([`GrantCredit::marks`]). Read one after the
    /// other, a consumer going from one to the next could show none.
    marks: AtomicU64,
    /// Run after each read of `marks`.
    #[cfg(all(test, not(loom)))]
    after_read: crate::sync::Mutex<Option<Box<dyn FnMut() + Send>>>,
    /// The pool tree whose waiting rounds re-plan when a grant settles.
    shared: OnceLock<Weak<Shared>>,
}

impl GrantCredit {
    /// Unused credit, in bytes.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }

    /// Granted bytes whose retry has not ended yet.
    pub fn unsettled(&self) -> usize {
        self.unsettled.load(Ordering::Acquire)
    }

    /// The consumer's marks, all read at one moment.
    pub(crate) fn marks(&self) -> Marks {
        let marks = Marks(self.marks.load(Ordering::Acquire));
        #[cfg(all(test, not(loom)))]
        if let Some(f) = crate::sync::lock(&self.after_read).as_mut() {
            f();
        }
        marks
    }

    /// Adds one to the count of `mark`.
    pub(crate) fn mark(&self, mark: Mark) {
        self.marks.fetch_add(mark.one(), Ordering::AcqRel);
    }

    /// Takes one from the count of `mark`, after a [`mark`](Self::mark).
    pub(crate) fn unmark(&self, mark: Mark) {
        self.marks.fetch_sub(mark.one(), Ordering::AcqRel);
    }

    /// Runs `f` after each read of the marks (`None`: nothing any more).
    #[cfg(all(test, not(loom)))]
    pub(crate) fn after_read(&self, f: Option<Box<dyn FnMut() + Send>>) {
        *crate::sync::lock(&self.after_read) = f;
    }

    /// A seat of the consumer starts (`true`) or stops holding; stopping
    /// wakes the rounds waiting for it, which re-plan.
    pub(crate) fn seat_holding(&self, holds: bool) {
        if holds {
            self.mark(Mark::Holding);
            return;
        }
        self.unmark(Mark::Holding);
        if let Some(shared) = self.shared.get().and_then(Weak::upgrade) {
            shared.release.released();
        }
    }

    /// Wakes `shared`'s release waiters when a grant settles. Set once, by
    /// the pool the consumer registers with.
    pub(crate) fn notify(&self, shared: Weak<Shared>) {
        let _ = self.shared.set(shared);
    }
}

impl fmt::Debug for GrantCredit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let marks = self.marks();
        f.debug_struct("GrantCredit")
            .field("bytes", &self.bytes())
            .field("unsettled", &self.unsettled())
            .field("writing", &marks.count(Mark::Writing))
            .field("holding", &marks.count(Mark::Holding))
            .field("finishing", &marks.count(Mark::Finishing))
            .field("waiting", &marks.count(Mark::Waiting))
            .finish_non_exhaustive()
    }
}

/// A spill write in progress ([`ConsumerHandle::spilling`]); dropping it
/// ends the write's count and wakes the rounds waiting for it.
#[derive(Debug)]
pub struct SpillWriting(Arc<GrantCredit>);

impl Drop for SpillWriting {
    fn drop(&mut self) {
        self.0.unmark(Mark::Writing);
        if let Some(shared) = self.0.shared.get().and_then(Weak::upgrade) {
            shared.release.released();
        }
    }
}

/// A breaker's finalize in progress ([`ConsumerHandle::finishing`]);
/// dropping it ends the count and wakes the rounds waiting for it, which
/// spill what became spillable.
#[derive(Debug)]
pub struct Finishing(Arc<GrantCredit>);

impl Drop for Finishing {
    fn drop(&mut self) {
        self.0.unmark(Mark::Finishing);
        if let Some(shared) = self.0.shared.get().and_then(Weak::upgrade) {
            shared.release.released();
        }
    }
}

/// A registered consumer that unregisters (returning everything it holds)
/// once the handle and every [`Reservation`] made from it are dropped, so a
/// reservation that moves into shared state (a pipeline breaker's combine)
/// keeps its consumer alive.
pub struct ConsumerHandle {
    pool: Arc<dyn MemoryPool>,
    id: ConsumerId,
    /// Bytes reserved for this consumer and not yet held by a reservation.
    credit: Arc<GrantCredit>,
    /// Bytes held by reservations made from this handle, and their peak.
    held: AtomicUsize,
    peak: AtomicUsize,
    /// Where this consumer's spill writers count their files.
    spill_stats: Arc<SpillStats>,
}

impl ConsumerHandle {
    /// Registers a consumer of `pool` (see [`MemoryPool::register`]).
    pub fn register(
        pool: Arc<dyn MemoryPool>,
        name: &str,
        spill: Option<Arc<dyn Spillable>>,
    ) -> Arc<Self> {
        Self::register_counted(pool, name, spill, Arc::default())
    }

    /// [`register`](Self::register), counting spill files in `spill_stats`
    /// (shared by the consumers whose spills are reported together).
    pub fn register_counted(
        pool: Arc<dyn MemoryPool>,
        name: &str,
        spill: Option<Arc<dyn Spillable>>,
        spill_stats: Arc<SpillStats>,
    ) -> Arc<Self> {
        let credit = Arc::new(GrantCredit::default());
        let id = pool.register_with_credit(name, spill, &credit);
        Arc::new(Self {
            pool,
            id,
            credit,
            held: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            spill_stats,
        })
    }

    /// Where this consumer's spill files are counted.
    pub fn spill_stats(&self) -> &Arc<SpillStats> {
        &self.spill_stats
    }

    /// The consumer id.
    pub fn id(&self) -> ConsumerId {
        self.id
    }

    /// The pool the consumer is registered with.
    pub fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    /// An empty reservation for this consumer that draws grant credit before
    /// the pool and keeps the consumer registered while it lives.
    pub fn reservation(self: &Arc<Self>) -> Reservation {
        Reservation::with_handle(Arc::clone(self))
    }

    /// A reservation of up to `max` bytes of this consumer's grant credit
    /// (all of it when it holds less), without touching the pool. Unlike
    /// [`reservation`](Self::reservation), it never draws credit again: its
    /// later growth goes to the pool, and its shrinks and drop return bytes
    /// there. For state charged from headroom an owner lends as credit whose
    /// growth past that must not take the credit other reservations of the
    /// consumer are lent for (a window function's held values).
    pub fn reservation_from_credit(&self, max: usize) -> Reservation {
        Reservation::holding(Arc::clone(&self.pool), self.id, self.take_credit(max))
    }

    /// `bytes` were just reserved for this consumer in the pool; park them
    /// for the next `try_grow`. Only [`crate::SpillOwner::reserve_for`]
    /// (and refunds) call this, so credit is always backed by pool bytes.
    pub(crate) fn add_credit(&self, bytes: usize) {
        self.credit.bytes.fetch_add(bytes, Ordering::AcqRel);
    }

    /// Parks as many of `bytes` as keep the credit at or below `cap`
    /// (bytes this consumer holds in the pool) and returns how many; the
    /// caller releases the rest.
    pub(crate) fn add_credit_up_to(&self, bytes: usize, cap: usize) -> usize {
        let mut now = self.credit.bytes.load(Ordering::Acquire);
        loop {
            let parked = bytes.min(cap.saturating_sub(now));
            match self.credit.bytes.compare_exchange_weak(
                now,
                now + parked,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return parked,
                Err(changed) => now = changed,
            }
        }
    }

    /// Unused grant credit.
    pub fn credit(&self) -> usize {
        self.credit.bytes()
    }

    /// The bytes reservations made from this handle hold now.
    pub fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }

    /// `bytes` were granted to this consumer's driver for a retry
    /// ([`crate::SpillOwner::reserve_for`]): until
    /// [`settle_grant`](Self::settle_grant), rounds count them as about to
    /// be used or returned.
    pub(crate) fn add_unsettled(&self, bytes: usize) {
        self.credit.unsettled.fetch_add(bytes, Ordering::AcqRel);
    }

    /// Marks a spill write of this consumer as in progress until the guard
    /// drops: the memory the write frees (the rows lent to it as credit and
    /// the writer's scratch) counts as about to be released, so a round that
    /// cannot spill enough waits for it (re-planning on every release, up to
    /// `abortReleaseTimeout`) before it fails a request or aborts a query.
    ///
    /// Hold it only across a write that ends without help: the blocking
    /// write job and the release of the credit it freed, with no
    /// arbitration (no `grow`, no wait for memory or input) inside. A writer
    /// kept open between batches that arrive only after a reservation of the
    /// same driver (a merge join's group file) must not hold one: two such
    /// drivers would wait for each other until the deadline.
    #[must_use]
    pub fn spilling(&self) -> SpillWriting {
        self.credit.mark(Mark::Writing);
        SpillWriting(Arc::clone(&self.credit))
    }

    /// Marks a breaker's finalize as in progress until the guard drops: the
    /// consumer's memory, unspillable while the finalize runs, becomes
    /// spillable (a finished output's [`crate::Spillable`] hook) or is
    /// released when it ends. A round of another driver that cannot spill
    /// enough waits for it (re-planning on every release, up to
    /// `abortReleaseTimeout`) and then asks for spills again, before it fails
    /// a request or aborts a query.
    ///
    /// Drop it only after the memory is spillable: its drop wakes those
    /// rounds. Hold it only across a finalize that ends without another
    /// driver's progress; while its own driver waits in a round, it counts
    /// for nothing.
    #[must_use]
    pub fn finishing(&self) -> Finishing {
        self.credit.mark(Mark::Finishing);
        Finishing(Arc::clone(&self.credit))
    }

    /// Whether a [`spilling`](Self::spilling) guard of this consumer is held
    /// (for tests: an operator's spill write runs under one).
    #[doc(hidden)]
    pub fn is_spilling(&self) -> bool {
        self.credit.marks().has(Mark::Writing)
    }

    /// A seat of this consumer in the query's cohort `name` (`None` outside
    /// a query, as [`MemoryPool::cohort`]). While the seat holds
    /// ([`crate::SeatState::Holding`]), the consumer's memory counts as
    /// about to be released: another driver's round that cannot spill
    /// enough waits for it (re-planning on every release, up to
    /// `abortReleaseTimeout`) before it fails a request or aborts a query.
    /// Hold only memory the member frees without more memory from a round
    /// of its own driver. The round counts the whole use, whatever part the
    /// member then gives back: if less comes back, the round re-plans in its
    /// abort phase, which asks for no more spills, and fails or aborts then.
    #[must_use]
    pub fn join_cohort(&self, name: &'static str) -> Option<crate::Seat> {
        let cohort = self.pool.cohort(name)?;
        Some(cohort.join_for(Arc::clone(&self.credit)))
    }

    /// The retry a grant was for has ended: returns unused credit to the
    /// pool, and rounds waiting for the grant re-plan.
    pub fn settle_grant(&self) {
        // Unused bytes go back before the grant stops counting as unsettled,
        // so a round planning in between counts them once or twice (it then
        // waits and re-plans on the wakeup below), never zero times.
        let unused = self.credit.bytes.swap(0, Ordering::AcqRel);
        if unused > 0 {
            self.pool.release(self.id, unused);
        }
        let unsettled = self.credit.unsettled.swap(0, Ordering::AcqRel);
        // Always, not only through the release: a sub-quantum remainder
        // returns nothing to the pools, and that release notifies no one.
        if unsettled > 0
            && let Some(shared) = self.credit.shared.get().and_then(Weak::upgrade)
        {
            shared.release.released();
        }
    }

    /// Returns unused grant credit to the pool. An unsettled grant stays
    /// unsettled: only the driver that asked for it settles it
    /// ([`settle_grant`](Self::settle_grant)); operators managing their own
    /// credit (flush steps) never hold one.
    pub fn release_credit(&self) {
        let unused = self.credit.bytes.swap(0, Ordering::AcqRel);
        if unused > 0 {
            self.pool.release(self.id, unused);
        }
    }

    /// The most bytes reservations made from this handle held at once
    /// (for `EXPLAIN ANALYZE`).
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub(crate) fn grew(&self, bytes: usize) {
        // Statistics only: no other memory is published through these.
        let held = self.held.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(held, Ordering::Relaxed);
        let shared = self.spill_stats.held.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.spill_stats.peak.fetch_max(shared, Ordering::Relaxed);
    }

    pub(crate) fn shrank(&self, bytes: usize) {
        self.held.fetch_sub(bytes, Ordering::Relaxed);
        self.spill_stats.held.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// The grant credit and marks the pool reads.
    #[cfg(all(test, not(loom)))]
    pub(crate) fn grant_credit(&self) -> &GrantCredit {
        &self.credit
    }

    /// Takes up to `max` bytes of credit.
    pub(crate) fn take_credit(&self, max: usize) -> usize {
        let mut cur = self.credit.bytes.load(Ordering::Acquire);
        loop {
            let take = cur.min(max);
            if take == 0 {
                return 0;
            }
            match self.credit.bytes.compare_exchange(
                cur,
                cur - take,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return take,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl fmt::Debug for ConsumerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerHandle")
            .field("id", &self.id)
            .field("credit", &self.credit())
            .field("peak", &self.peak())
            .finish_non_exhaustive()
    }
}

impl Drop for ConsumerHandle {
    fn drop(&mut self) {
        // Unregistering returns the credit with everything else.
        self.pool.unregister(self.id);
    }
}
