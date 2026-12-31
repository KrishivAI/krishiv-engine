// SPDX-License-Identifier: Apache-2.0
//! RAII reservations.

use std::fmt;
use std::sync::Arc;

use crate::{ConsumerHandle, ConsumerId, MemoryError, MemoryPool};

/// Bytes reserved for one consumer, released when dropped. Operators hold
/// one per buffered structure; several may share a consumer. Its size is
/// exact: quantisation happens in the pool, per consumer.
pub struct Reservation {
    pool: Arc<dyn MemoryPool>,
    id: ConsumerId,
    bytes: usize,
    /// Set when made by [`ConsumerHandle::reservation`]: growth draws the
    /// handle's grant credit first, and the handle stays registered.
    handle: Option<Arc<ConsumerHandle>>,
    /// Shrinking parks the bytes as the handle's credit instead of
    /// returning them to the pool ([`Reservation::releasing_to_credit`]).
    to_credit: bool,
    /// The handle's credit above which released bytes go to the pool after
    /// all ([`Reservation::releasing_to_credit_up_to`]).
    credit_cap: usize,
    /// Growth may take the pools' spill-scratch floors
    /// ([`Reservation::for_spill_scratch`]).
    scratch: bool,
    /// Growth ignores the resident-set guard's cut
    /// ([`Reservation::unguarded`]).
    unguarded: bool,
}

impl Reservation {
    /// An empty reservation for consumer `id` of `pool`.
    pub fn new(pool: Arc<dyn MemoryPool>, id: ConsumerId) -> Self {
        Self {
            pool,
            id,
            bytes: 0,
            handle: None,
            to_credit: false,
            credit_cap: usize::MAX,
            scratch: false,
            unguarded: false,
        }
    }

    /// A reservation of `bytes` the pool already counts for consumer `id`.
    pub(crate) fn holding(pool: Arc<dyn MemoryPool>, id: ConsumerId, bytes: usize) -> Self {
        Self {
            pool,
            id,
            bytes,
            handle: None,
            to_credit: false,
            credit_cap: usize::MAX,
            scratch: false,
            unguarded: false,
        }
    }

    pub(crate) fn with_handle(handle: Arc<ConsumerHandle>) -> Self {
        Self {
            pool: Arc::clone(handle.pool()),
            id: handle.id(),
            bytes: 0,
            handle: Some(handle),
            to_credit: false,
            credit_cap: usize::MAX,
            scratch: false,
            unguarded: false,
        }
    }

    /// Makes every later shrink, and the drop, park the bytes as the
    /// consumer's grant credit instead of returning them to the pool (see
    /// [`shrink_to_credit`](Self::shrink_to_credit)). For scratch memory
    /// that is reserved and freed repeatedly while its owner lends it bytes
    /// as credit (a spill writer's or reader's working memory): what it
    /// frees stays with the consumer for its next growth, so another
    /// consumer cannot take it in between. The owner takes the credit back
    /// afterwards (a `try_grow` draws it) or returns it with
    /// [`ConsumerHandle::release_credit`]. No effect without a handle.
    #[must_use]
    pub fn releasing_to_credit(mut self) -> Self {
        self.to_credit = self.handle.is_some();
        self
    }

    /// [`releasing_to_credit`](Self::releasing_to_credit) while the
    /// consumer's credit is below `cap`; what would raise it above goes to
    /// the pool at once. For scratch that may grow past the bytes its owner
    /// lent (a frame larger than the headroom, drawn from the spill-scratch
    /// floor every spill under the pool shares): only the loan stays with
    /// the consumer between frames.
    #[must_use]
    pub fn releasing_to_credit_up_to(mut self, cap: usize) -> Self {
        self.credit_cap = cap;
        self.releasing_to_credit()
    }

    /// Makes `try_grow` take what credit does not cover with
    /// [`MemoryPool::try_reserve_scratch`], which may use the pools'
    /// spill-scratch floors. For a spill writer's working memory only: it
    /// must be released once the write ends, since the floor is shared by
    /// every spill under the pool. (`grow` still arbitrates for ordinary
    /// memory.)
    #[must_use]
    pub fn for_spill_scratch(mut self) -> Self {
        self.scratch = true;
        self
    }

    /// Whether growth may take the pools' spill-scratch floors
    /// ([`for_spill_scratch`](Self::for_spill_scratch)).
    pub(crate) fn is_spill_scratch(&self) -> bool {
        self.scratch
    }

    /// How long a spill write refused its scratch waits for other writes
    /// to give the floor back ([`MemoryPool::spill_wait_timeout`]).
    pub(crate) fn spill_wait_timeout(&self) -> std::time::Duration {
        self.pool.spill_wait_timeout()
    }

    /// Makes `try_grow` take what credit does not cover with
    /// [`MemoryPool::try_reserve_unguarded`], outside the resident-set
    /// guard's cut. For growth whose refusal fails the query rather than
    /// making it spill: reading spilled data back, a merge's current keys.
    #[must_use]
    pub fn unguarded(mut self) -> Self {
        self.unguarded = true;
        self
    }

    /// The handle this reservation was made from, if any.
    pub(crate) fn handle(&self) -> Option<&Arc<ConsumerHandle>> {
        self.handle.as_ref()
    }

    /// Takes grant credit for up to `bytes`; returns the bytes still needed
    /// from the pool and the credit taken.
    fn draw_credit(&self, bytes: usize) -> (usize, usize) {
        let credit = self.handle.as_ref().map_or(0, |h| h.take_credit(bytes));
        (bytes - credit, credit)
    }

    /// Puts back credit taken for a request the pool refused.
    fn refund(&self, credit: usize) {
        if let Some(h) = self.handle.as_ref().filter(|_| credit > 0) {
            h.add_credit(credit);
        }
    }

    /// The consumer this reservation belongs to.
    pub fn consumer(&self) -> ConsumerId {
        self.id
    }

    /// Grows by `bytes` without arbitration (the fast path for sync
    /// operator code; on error, return `NeedMemory` to the driver).
    ///
    /// # Errors
    /// [`MemoryError`] if the pool cannot grant the bytes now.
    pub fn try_grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        let (rest, credit) = self.draw_credit(bytes);
        let reserved = match (rest, self.scratch, self.unguarded) {
            (0, ..) => Ok(()),
            (_, true, _) => self.pool.try_reserve_scratch(self.id, rest),
            (_, false, true) => self.pool.try_reserve_unguarded(self.id, rest),
            (_, false, false) => self.pool.try_reserve(self.id, rest),
        };
        if let Err(e) = reserved {
            self.refund(credit);
            return Err(e);
        }
        self.added(bytes);
        Ok(())
    }

    /// Grows by `bytes`, running arbitration if needed. For drivers between
    /// batches and async code; never call with a sync lock held.
    ///
    /// # Errors
    /// [`MemoryError`] if arbitration could not make room or aborted the query.
    pub async fn grow(&mut self, bytes: usize) -> Result<(), MemoryError> {
        self.grow_with(bytes, true).await
    }

    /// [`grow`](Self::grow) without the abort phase: when spills cannot
    /// make room it fails with [`MemoryError::Exhausted`] instead of
    /// aborting a query. For callers with a cheaper fallback than an abort
    /// (a sort merge that can read fewer runs at once).
    ///
    /// # Errors
    /// [`MemoryError`] if spilling could not make room or the query was
    /// aborted.
    pub async fn grow_without_abort(&mut self, bytes: usize) -> Result<(), MemoryError> {
        self.grow_with(bytes, false).await
    }

    async fn grow_with(&mut self, bytes: usize, may_abort: bool) -> Result<(), MemoryError> {
        let (rest, credit) = self.draw_credit(bytes);
        // Cancel-safe: dropping this future mid-wait puts the credit back.
        let mut drawn = Drawn {
            handle: self.handle.as_ref(),
            credit,
        };
        if rest > 0 && may_abort {
            self.pool.reserve(self.id, rest).await?;
        } else if rest > 0 {
            self.pool.reserve_without_abort(self.id, rest).await?;
        }
        drawn.credit = 0;
        drop(drawn);
        self.added(bytes);
        Ok(())
    }

    fn added(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
        if let Some(h) = &self.handle {
            h.grew(bytes);
        }
    }

    /// Returns up to `bytes` to the pool.
    pub fn shrink(&mut self, bytes: usize) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        self.release(bytes, self.credit_cap());
    }

    /// Moves up to `bytes` of this reservation to its consumer's grant
    /// credit without returning them to the pool, so the next `try_grow` of
    /// any reservation made from the same [`ConsumerHandle`] takes them
    /// without touching the pool: a race-free hand-over of reserved bytes,
    /// such as pre-reserved headroom lent to a spill writer's scratch
    /// reservation. Unused credit goes back with
    /// [`ConsumerHandle::release_credit`] or the consumer's unregistration.
    /// A reservation made by [`Reservation::new`] has no handle and shrinks
    /// instead.
    pub fn shrink_to_credit(&mut self, bytes: usize) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        self.release(bytes, Some(usize::MAX));
    }

    /// Returns `bytes` the reservation no longer counts: to the handle's
    /// credit up to `cap` when given (and it has a handle), the rest to the
    /// pool.
    fn release(&self, bytes: usize, cap: Option<usize>) {
        match &self.handle {
            Some(h) => {
                // Subtract before the pool frees the bytes: another consumer
                // may reserve them at once, and the shared peak must not
                // count both holders.
                h.shrank(bytes);
                let parked = cap.map_or(0, |cap| h.add_credit_up_to(bytes, cap));
                if bytes > parked {
                    self.release_to_pool(bytes - parked);
                }
            }
            None => self.release_to_pool(bytes),
        }
    }

    /// Spill scratch goes back exactly, as it was granted.
    fn release_to_pool(&self, bytes: usize) {
        if self.scratch {
            self.pool.release_scratch(self.id, bytes);
        } else {
            self.pool.release(self.id, bytes);
        }
    }

    /// The credit cap of a shrink, `None` when it releases to the pool.
    fn credit_cap(&self) -> Option<usize> {
        self.to_credit.then_some(self.credit_cap)
    }

    /// Bytes currently reserved.
    pub fn size(&self) -> usize {
        self.bytes
    }

    /// Moves up to `bytes` of this reservation into a new reservation of
    /// the same consumer, without touching the pool: for state that is
    /// split into parts freed at different times (an aggregate's driver
    /// table handed to several merge tasks). The new reservation shrinks
    /// and drops as this one does.
    #[must_use]
    pub fn split(&mut self, bytes: usize) -> Self {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        Self {
            pool: Arc::clone(&self.pool),
            id: self.id,
            bytes,
            handle: self.handle.clone(),
            to_credit: self.to_credit,
            credit_cap: self.credit_cap,
            scratch: self.scratch,
            unguarded: self.unguarded,
        }
    }

    /// Moves all of `other`, a reservation of the same consumer and the same
    /// kind (equal `to_credit`, `credit_cap`, `scratch` and `unguarded` flags, as two plain
    /// reservations have), into this one without touching the pool: for
    /// state that joins other state (pending runs moved into a hash table
    /// that a spill then writes). Bytes of another kind would be released
    /// as this reservation's kind is, so a mixed pair is a caller's bug
    /// (checked in debug builds).
    ///
    /// # Errors
    /// [`MemoryError::UnknownConsumer`] if `other` belongs to another
    /// consumer; this reservation is unchanged and `other` is dropped
    /// (its bytes released).
    pub fn absorb(&mut self, mut other: Reservation) -> Result<(), MemoryError> {
        if other.id != self.id {
            return Err(MemoryError::UnknownConsumer { id: other.id });
        }
        debug_assert!(
            other.to_credit == self.to_credit
                && other.credit_cap == self.credit_cap
                && other.scratch == self.scratch
                && other.unguarded == self.unguarded,
            "absorb joins reservations of one kind"
        );
        self.bytes += other.bytes;
        other.bytes = 0;
        Ok(())
    }

    /// Re-charges this reservation to `to` (a consumer of the same pool),
    /// for state handed over to another operator instance (a breaker's
    /// combined tables): the pool's total is unchanged, and `to`'s spill
    /// hook now covers these bytes.
    ///
    /// # Errors
    /// [`MemoryError::UnknownConsumer`] if `to` is not registered with this
    /// reservation's pool; the reservation is unchanged.
    pub fn transfer_to(&mut self, to: &Arc<ConsumerHandle>) -> Result<(), MemoryError> {
        self.pool.transfer(self.id, to.id(), self.bytes)?;
        if let Some(h) = &self.handle {
            h.shrank(self.bytes);
        }
        to.grew(self.bytes);
        self.id = to.id();
        self.handle = Some(Arc::clone(to));
        Ok(())
    }
}

/// Credit taken by a pending [`Reservation::grow`]; refunded unless used.
struct Drawn<'a> {
    handle: Option<&'a Arc<ConsumerHandle>>,
    credit: usize,
}

impl Drop for Drawn<'_> {
    fn drop(&mut self) {
        if let Some(h) = self.handle.filter(|_| self.credit > 0) {
            h.add_credit(self.credit);
        }
    }
}

impl fmt::Debug for Reservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservation")
            .field("consumer", &self.id)
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.release(self.bytes, self.credit_cap());
        }
    }
}
