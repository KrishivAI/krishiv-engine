// SPDX-License-Identifier: Apache-2.0
//! The pool tree and its lock-free accounting.
//!
//! Every node keeps `reserved`, the bytes granted to consumers in its
//! subtree, and enforces `reserved <= limit` with a compare-and-swap. A grant
//! walks from the consumer's node to the root, adding to each node; if a node
//! refuses, the nodes below it are rolled back and the refusing node is
//! reported as the *binding* pool for arbitration. Each consumer's
//! `used`/`granted` pair sits behind its own mutex, held across the walk, so
//! operations on one consumer are serialised and node counters always equal
//! the sum of the grants below them once no walk is in flight.
//!
//! A query pool's counter word also carries an abort bit: once set, every
//! grant through that query fails in the same compare-and-swap, so the
//! query's held bytes can only go down after an abort.
//!
//! **Spill-scratch floor.** The top `floor` bytes of every limited pool
//! (`krishiv.memory.spillScratchReserve`, at most 1/8 of the limit) are
//! granted only to spill scratch ([`MemoryPool::try_reserve_scratch`]):
//! ordinary reservations see the limit minus the floor. A pool that ordinary
//! consumers filled can therefore still fund a spill writer's buffers, so a
//! requested spill is not declined for want of the memory it needs to free
//! memory. The floor is shared by every spill under the pool, exact (never
//! quantised) and returned as soon as the writer finishes.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;

use krishiv_common::config::{
    Config, ConfigValue, MEMORY_ABORT_RELEASE_TIMEOUT, MEMORY_LIMIT, MEMORY_RESERVATION_QUANTUM,
    MEMORY_RESIDENT_GUARD, MEMORY_SPILL_SCRATCH_RESERVE, MEMORY_SPILL_WAIT_TIMEOUT,
};

use crate::arbitrate::Escalation;
use crate::clock::{Clock, SystemClock};
use crate::cohort::Cohort;
use crate::event::Event;
use crate::rounds::Rounds;
use crate::spill::{OwnerId, Spillable};
use crate::sync::{AtomicBool, AtomicU64, AtomicUsize, Mutex, MutexGuard, Ordering, fence, lock};
use crate::{BoxFuture, ConsumerId, GrantCredit, MemoryError, MemoryPool};

/// The abort bit of a query pool's counter word.
const ABORTED: usize = 1 << (usize::BITS - 1);
/// Largest byte count a pool can hold (below the abort bit).
const MAX_BYTES: usize = ABORTED - 1;
/// A consumer's quantum is at most this fraction of the smallest limit above
/// it, so slack stays small under small limits.
const QUANTUM_LIMIT_DIVISOR: usize = 64;
/// A pool's spill-scratch floor is at most this fraction of its limit.
const FLOOR_LIMIT_DIVISOR: usize = 8;

/// The default `krishiv.memory.spillScratchReserve`: room for two spill
/// writers' buffers at once.
pub const DEFAULT_SPILL_SCRATCH_RESERVE: usize = 512 << 10;

/// Settings of a pool tree, normally read from the `krishiv.memory.*` config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryConfig {
    /// Limit of the root pool; `None` is unbounded. From
    /// `krishiv.memory.limit`, else [`crate::default_limit`]: 80% of the
    /// effective memory limit, lowered on small limits so the guard's ceiling
    /// stays `MIN_HEADROOM` below it, never under half.
    pub limit: Option<usize>,
    /// Reservation granularity (`krishiv.memory.reservationQuantum`).
    pub quantum: usize,
    /// How long a round waits for a requested spill to begin
    /// (`krishiv.memory.spillWaitTimeout`).
    pub spill_wait_timeout: Duration,
    /// How long a request waits for aborted queries to release their memory
    /// (`krishiv.memory.abortReleaseTimeout`).
    pub abort_release_timeout: Duration,
    /// The top bytes of every limited pool kept for spill scratch, capped
    /// at 1/8 of its limit (`krishiv.memory.spillScratchReserve`; see the
    /// module docs). 0 disables the floor.
    pub spill_scratch_reserve: usize,
    /// Whether a limited root takes part in the resident-set guard
    /// (`krishiv.memory.residentGuard`); it acts only once the program has
    /// installed a probe ([`crate::set_resident_probe`]).
    pub resident_guard: bool,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self::from_config(&Config::new())
    }
}

impl MemoryConfig {
    /// Reads the `krishiv.memory.*` entries, falling back to their defaults;
    /// an unset limit becomes [`crate::default_limit`], and a limit above the
    /// memory the process may use is fitted to it ([`crate::explicit_limit`]).
    pub fn from_config(config: &Config) -> Self {
        let size = |v: Option<&ConfigValue>| {
            v.and_then(ConfigValue::as_size)
                .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
        };
        let duration = |v: Option<&ConfigValue>, default| {
            v.and_then(ConfigValue::as_duration).unwrap_or(default)
        };
        Self {
            limit: size(config.get(&MEMORY_LIMIT))
                .map(crate::limit::explicit_limit)
                .or_else(crate::default_limit),
            quantum: size(config.get(&MEMORY_RESERVATION_QUANTUM)).unwrap_or(1 << 20),
            spill_wait_timeout: duration(
                config.get(&MEMORY_SPILL_WAIT_TIMEOUT),
                DEFAULT_SPILL_WAIT_TIMEOUT,
            ),
            abort_release_timeout: duration(
                config.get(&MEMORY_ABORT_RELEASE_TIMEOUT),
                Duration::from_secs(30),
            ),
            spill_scratch_reserve: size(config.get(&MEMORY_SPILL_SCRATCH_RESERVE))
                .unwrap_or(DEFAULT_SPILL_SCRATCH_RESERVE),
            resident_guard: config
                .get(&MEMORY_RESIDENT_GUARD)
                .and_then(ConfigValue::as_bool)
                .unwrap_or(true),
        }
    }
}

/// Counters of arbitration activity for one pool tree (monotonic).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArbitrationStats {
    /// Arbitration rounds run.
    pub rounds: u64,
    /// Spill requests sent to consumers.
    pub spill_requests: u64,
    /// Queries aborted.
    pub aborts: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) rounds: AtomicU64,
    pub(crate) spill_requests: AtomicU64,
    pub(crate) aborts: AtomicU64,
    /// Waits of a round for memory counted as about to be released
    /// ([`TreePool::release_waits`]).
    pub(crate) release_waits: AtomicU64,
}

/// Wakes arbitration rounds waiting for memory to be released. Releases
/// only touch the event while someone waits (the common case is one load).
#[derive(Debug, Default)]
pub(crate) struct ReleaseSignal {
    waiters: AtomicUsize,
    event: Event,
}

impl ReleaseSignal {
    /// Releaser side, after the counters went down.
    pub(crate) fn released(&self) {
        // Pairs with the fence in `WaitGuard::listen`: either the waiter's
        // re-check sees this release, or this load sees the waiter.
        fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.event.notify();
        }
    }

    /// Registers a waiter until the guard drops.
    pub(crate) fn wait(&self) -> WaitGuard<'_> {
        self.waiters.fetch_add(1, Ordering::SeqCst);
        WaitGuard(self)
    }
}

/// A registered release waiter.
pub(crate) struct WaitGuard<'a>(&'a ReleaseSignal);

impl WaitGuard<'_> {
    /// A listener for the next release; re-check the condition after this.
    pub(crate) fn listen(&self) -> crate::event::Listener<'_> {
        let l = self.0.event.listen();
        fence(Ordering::SeqCst);
        l
    }
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        self.0.waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

/// `krishiv.memory.spillWaitTimeout` when unset.
pub(crate) const DEFAULT_SPILL_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// State shared by every node of one tree.
pub(crate) struct Shared {
    quantum: usize,
    scratch_reserve: usize,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) spill_wait_timeout: Duration,
    pub(crate) abort_release_timeout: Duration,
    /// Every live consumer of the tree, for victim selection. Weak: nodes own
    /// their consumers, so a dropped subtree disappears from here too.
    /// Ordered by id (registration order), so victims tied on every
    /// ranking key are asked in the same order on every run.
    registry: Mutex<BTreeMap<ConsumerId, Weak<Consumer>>>,
    pub(crate) rounds: Rounds,
    pub(crate) release: ReleaseSignal,
    pub(crate) stats: Stats,
    /// Bytes the resident-set guard cuts from the root's limit for
    /// ordinary reservations (`crate::resident`).
    pub(crate) cut: AtomicUsize,
    /// Held while [`MemoryPool::transfer`] moves bytes between two consumers
    /// and while a round reads the consumers it plans from. A round reads
    /// them one by one: without it, it could find neither holding bytes that
    /// both mark as about to be released. Taken before the registry and
    /// usage locks, never while one of them is held.
    moving: Mutex<()>,
    #[cfg(test)]
    pub(crate) probe: TransferProbe,
}

/// What a test sees of a transfer: a hook run once between its two halves,
/// and how often someone found `Shared::moving` held.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TransferProbe {
    pub(crate) halfway: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(crate) blocked: AtomicU64,
}

impl Shared {
    /// No [`MemoryPool::transfer`] is under way while the guard is held.
    pub(crate) fn no_transfer(&self) -> MutexGuard<'_, ()> {
        #[cfg(all(test, not(loom)))]
        if self.moving.try_lock().is_err() {
            self.probe.blocked.fetch_add(1, Ordering::SeqCst);
        }
        lock(&self.moving)
    }

    /// Live consumers (snapshot; the registry lock is not held on return).
    pub(crate) fn consumers(&self) -> Vec<Arc<Consumer>> {
        lock(&self.registry)
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }
}

/// The abort priority of a query made with [`MemoryPool::child`].
pub const DEFAULT_PRIORITY: u8 = 50;

/// The highest abort priority; a larger value is lowered to it.
pub const MAX_PRIORITY: u8 = 100;

/// What a group's subtree is: the top of a group is a child of the root or
/// of a tenant pool ([`TreePool::tenant`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupKind {
    /// A query: arbitrates, can be aborted.
    Query,
    /// Capped headroom for external consumers: fast path only, may be asked
    /// to shed, never aborted and never the cause of an abort.
    External,
}

/// Abort state of one group's subtree (a query or an external pool), shared
/// by all of its nodes.
#[derive(Debug)]
pub(crate) struct Group {
    pub(crate) kind: GroupKind,
    /// The abort order of a query (0 to 100): on pool exhaustion the lowest priority is aborted
    /// first ([`DEFAULT_PRIORITY`] unless the pool was made with
    /// [`MemoryPool::child_with_priority`]).
    pub(crate) priority: u8,
    aborted: AtomicBool,
    error: Mutex<Option<MemoryError>>,
    pub(crate) abort_event: Event,
    /// The group's cohorts by name (a handful at most).
    cohorts: Mutex<Vec<(&'static str, Arc<Cohort>)>>,
}

impl Group {
    fn new(kind: GroupKind) -> Self {
        Self::with_priority(kind, DEFAULT_PRIORITY)
    }

    fn with_priority(kind: GroupKind, priority: u8) -> Self {
        Self {
            kind,
            priority,
            aborted: AtomicBool::new(false),
            error: Mutex::new(None),
            abort_event: Event::default(),
            cohorts: Mutex::new(Vec::new()),
        }
    }

    /// The cohort named `name`, created on first use.
    fn cohort(&self, name: &'static str) -> Arc<Cohort> {
        let mut cohorts = lock(&self.cohorts);
        if let Some((_, c)) = cohorts.iter().find(|(n, _)| *n == name) {
            return Arc::clone(c);
        }
        let c = Arc::new(Cohort::default());
        cohorts.push((name, Arc::clone(&c)));
        c
    }

    /// One atomic load while not aborted.
    pub(crate) fn check(&self) -> Result<(), MemoryError> {
        if self.aborted.load(Ordering::Acquire)
            && let Some(e) = lock(&self.error).clone()
        {
            return Err(e);
        }
        Ok(())
    }

    pub(crate) fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Usage {
    /// Bytes reserved by the consumer's callers.
    pub(crate) used: usize,
    /// Bytes taken from the pools: `used <= granted <= round_up(used)`.
    pub(crate) granted: usize,
    /// Unregistered: an in-flight reservation must not grant any more.
    closed: bool,
}

/// A registered consumer.
pub(crate) struct Consumer {
    pub(crate) id: ConsumerId,
    name: String,
    spill: Option<Weak<dyn Spillable>>,
    pub(crate) owner: Option<OwnerId>,
    pub(crate) quantum: usize,
    pub(crate) usage: Mutex<Usage>,
    pub(crate) node: Weak<Node>,
    /// The handle's grant credit, when registered through one.
    credit: Option<Arc<GrantCredit>>,
    /// Inside an arbitration round of its own (or queued for one): its
    /// credit then waits on that round and is not counted as in flight.
    pub(crate) waiting: AtomicBool,
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

impl Consumer {
    /// The live spill hook, or `None` if the consumer cannot spill or its
    /// owner has gone.
    pub(crate) fn spillable(&self) -> Option<Arc<dyn Spillable>> {
        self.spill.as_ref().and_then(Weak::upgrade)
    }

    pub(crate) fn used(&self) -> usize {
        lock(&self.usage).used
    }

    /// Whether a spill write of the consumer is in progress
    /// ([`crate::ConsumerHandle::spilling`]).
    pub(crate) fn writing(&self) -> bool {
        self.credit.as_ref().is_some_and(|c| c.writing())
    }

    /// Whether a cohort seat of the consumer holds memory it frees on its
    /// own ([`crate::ConsumerHandle::join_cohort`]).
    pub(crate) fn cohort_holding(&self) -> bool {
        self.credit.as_ref().is_some_and(|c| c.holding())
    }

    /// Whether a finalize of the consumer is in progress
    /// ([`crate::ConsumerHandle::finishing`]).
    pub(crate) fn finishing(&self) -> bool {
        self.credit.as_ref().is_some_and(|c| c.finishing())
    }

    /// The name the consumer registered with.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Bytes granted to the consumer's driver for a retry still running:
    /// about to be used or returned ([`GrantCredit::unsettled`]).
    pub(crate) fn unsettled(&self) -> usize {
        self.credit
            .as_ref()
            .map_or(0, |c| c.unsettled().min(self.used()))
    }

    /// Returns the quantisation slack (`granted - used`) to the pools.
    pub(crate) fn trim(&self, node: &Node) -> usize {
        let mut u = lock(&self.usage);
        let slack = u.granted - u.used;
        if slack > 0 {
            node.sub_chain(slack);
            u.granted = u.used;
        }
        slack
    }
}

/// Which ceiling a grant is checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Class {
    /// Below each pool's spill-scratch floor.
    Ordinary,
    /// Spill scratch: up to each pool's limit.
    Scratch,
    /// Below each pool's spill-scratch floor, without the resident-set
    /// guard's cut: arbitration's last try before it fails or aborts.
    Unguarded,
}

/// Why a fast-path reservation was refused.
pub(crate) enum Denied {
    /// Not retryable.
    Error(MemoryError),
    /// `binding`'s limit refused `need` more bytes.
    Limit { binding: Arc<Node>, need: usize },
}

/// A pool in the tree.
pub(crate) struct Node {
    name: String,
    limit: Option<usize>,
    /// The top of `limit` only spill scratch may take (see the module docs).
    floor: usize,
    /// Bytes held by the subtree; on a query node, plus the abort bit.
    /// Releases subtract from the root down ([`Node::sub_chain`]), so while
    /// one is in flight a node may count more than its ancestors do; only a
    /// refused grant's rollback in [`Node::add_chain`] (leaf first) briefly
    /// leaves an ancestor counting more, for bytes that were never granted.
    word: AtomicUsize,
    /// The most bytes the subtree held after a grant that every pool on its
    /// path accepted (statistics: a grant rolled back is not counted).
    peak: AtomicUsize,
    parent: Option<Arc<Node>>,
    /// 0 = process root, 1 = query, tenant or external pool, deeper = a
    /// tenant's queries, tasks etc.
    pub(crate) depth: usize,
    /// `None` for the root and tenant pools: the nodes above every group.
    pub(crate) group: Option<Arc<Group>>,
    consumers: Mutex<HashMap<ConsumerId, Arc<Consumer>>>,
    pub(crate) shared: Arc<Shared>,
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("name", &self.name)
            .field("depth", &self.depth)
            .field("limit", &self.limit)
            .field("reserved", &self.reserved())
            .finish_non_exhaustive()
    }
}

/// `n` rounded up to a multiple of `quantum` (`n` itself on overflow).
pub(crate) fn round_up(n: usize, quantum: usize) -> usize {
    n.checked_next_multiple_of(quantum.max(1)).unwrap_or(n)
}

/// Why a node refused an addition.
enum Refusal {
    Limit,
    Aborted,
}

impl Node {
    pub(crate) fn reserved(&self) -> usize {
        self.load_word() & MAX_BYTES
    }

    pub(crate) fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Reads the counter word. Every decision taken from this read is
    /// re-validated by the compare-and-swap in [`Node::try_add`], so a stale
    /// value only costs a retry or a trip to the slow path.
    #[cfg(not(all(test, loom)))]
    fn load_word(&self) -> usize {
        self.word.load(Ordering::Acquire)
    }

    /// Under loom 0.7 a plain load that returns a superseded store can trip
    /// loom's own store-history assertion (`match_load_to_stores`, "TODO:
    /// this sometimes fails"), so the models read the counter with an RMW,
    /// which returns the latest value. Stale counter reads are still covered
    /// by real races on the CAS.
    #[cfg(all(test, loom))]
    fn load_word(&self) -> usize {
        self.word.fetch_add(0, Ordering::AcqRel)
    }

    /// Free bytes under this node's own limit for an ordinary reservation
    /// (below the spill-scratch floor).
    pub(crate) fn available(&self) -> usize {
        self.cap(Class::Ordinary).saturating_sub(self.reserved())
    }

    pub(crate) fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// The most an ordinary reservation can ever hold here: the limit minus
    /// the spill-scratch floor.
    pub(crate) fn grant_limit(&self) -> Option<usize> {
        self.limit.map(|_| self.cap(Class::Unguarded))
    }

    /// Bytes that must be freed here before `need` more fit under the
    /// ceiling of `class`: more than `need` while the resident-set guard's
    /// cut holds the ceiling below what is reserved.
    pub(crate) fn shortfall(&self, need: usize, class: Class) -> usize {
        self.reserved()
            .saturating_add(need)
            .saturating_sub(self.cap(class))
    }

    /// The counter's ceiling for a grant of `class`.
    fn cap(&self, class: Class) -> usize {
        match (self.limit, class) {
            (None, _) => MAX_BYTES,
            (Some(l), Class::Scratch) => l,
            (Some(l), Class::Unguarded) => l - self.floor,
            (Some(l), Class::Ordinary) => {
                let cut = if self.depth == 0 {
                    self.shared.cut.load(Ordering::Acquire)
                } else {
                    0
                };
                (l - self.floor).saturating_sub(cut)
            }
        }
    }

    /// Adds `n` unless the limit or the abort bit refuses.
    fn try_add(&self, n: usize, class: Class) -> Result<(), Refusal> {
        let limit = self.cap(class);
        let mut cur = self.load_word();
        loop {
            if cur & ABORTED != 0 {
                return Err(Refusal::Aborted);
            }
            let Some(next) = cur.checked_add(n).filter(|t| *t <= limit) else {
                return Err(Refusal::Limit);
            };
            match self
                .word
                .compare_exchange(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn sub(&self, n: usize) {
        let prev = self.word.fetch_sub(n, Ordering::AcqRel);
        // Callers only return what they were granted; a wrap here would be
        // an accounting bug, which the proptest and loom models check.
        debug_assert!(
            prev & MAX_BYTES >= n,
            "pool {} released more than reserved",
            self.name
        );
    }

    /// Why this node would refuse `n` now (a read-only check).
    fn refusal(&self, n: usize, class: Class) -> Option<Refusal> {
        let cur = self.load_word();
        if cur & ABORTED != 0 {
            Some(Refusal::Aborted)
        } else if cur.checked_add(n).is_none_or(|t| t > self.cap(class)) {
            Some(Refusal::Limit)
        } else {
            None
        }
    }

    /// Adds `n` to this node and every ancestor, or to none of them.
    fn add_chain(self: &Arc<Self>, n: usize, class: Class) -> Result<(), (Arc<Node>, Refusal)> {
        // Read-only pass first: a full pool refuses without any store, so
        // retries never churn the shared counters above it.
        let mut cur = Some(self);
        while let Some(node) = cur {
            if let Some(why) = node.refusal(n, class) {
                return Err((Arc::clone(node), why));
            }
            cur = node.parent.as_ref();
        }
        let mut cur = Some(self);
        while let Some(node) = cur {
            if let Err(why) = node.try_add(n, class) {
                let mut back = Some(self);
                while let Some(b) = back {
                    if Arc::ptr_eq(b, node) {
                        break;
                    }
                    b.sub(n);
                    back = b.parent.as_ref();
                }
                return Err((Arc::clone(node), why));
            }
            cur = node.parent.as_ref();
        }
        let mut cur = Some(self);
        while let Some(node) = cur {
            // A value the counter held after this grant (others may have
            // moved it since; any such value is a true holding).
            node.peak.fetch_max(node.reserved(), Ordering::Relaxed);
            cur = node.parent.as_ref();
        }
        Ok(())
    }

    /// Subtracts `n` from this node and every ancestor, then wakes rounds
    /// waiting for memory.
    pub(crate) fn sub_chain(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.sub_from_top(n);
        self.shared.release.released();
    }

    /// Subtracts `n` from the root down to this node. The other order would
    /// leave a moment where a query's own counter no longer holds bytes a
    /// pool above it still does: an arbitration round reading the aborted
    /// query then sees no pending release for memory that is still in use,
    /// and aborts a second query. Root first, a node below only ever holds
    /// more than the pools above it count for it, which only makes a round
    /// wait for the release.
    fn sub_from_top(&self, n: usize) {
        if let Some(p) = self.parent.as_deref() {
            p.sub_from_top(n);
        }
        self.sub(n);
    }

    /// Whether `self` is `ancestor` or below it.
    pub(crate) fn is_within(&self, ancestor: &Node) -> bool {
        let mut cur = Some(self);
        while let Some(n) = cur {
            if std::ptr::eq(n, ancestor) {
                return true;
            }
            cur = n.parent.as_deref();
        }
        false
    }

    /// The top node of this node's group (query or external pool): the
    /// highest ancestor sharing its group, a child of the root or of a
    /// tenant pool. `None` for the root and tenant pools.
    pub(crate) fn group_node(self: &Arc<Self>) -> Option<Arc<Node>> {
        let group = self.group.as_ref()?;
        let mut cur = self;
        while let Some(parent) = cur.parent.as_ref() {
            if !parent.group.as_ref().is_some_and(|g| Arc::ptr_eq(g, group)) {
                break;
            }
            cur = parent;
        }
        Some(Arc::clone(cur))
    }

    /// Whether this node lies strictly below the top of its group: a task,
    /// pipeline or operator pool of a query. A limit there fails only the
    /// request, never the whole query.
    pub(crate) fn is_inside_group(&self) -> bool {
        let Some(group) = self.group.as_ref() else {
            return false;
        };
        self.parent
            .as_ref()
            .and_then(|p| p.group.as_ref())
            .is_some_and(|g| Arc::ptr_eq(g, group))
    }

    /// Aborts this query node: later grants through it fail (abort bit, in
    /// the same word as its counter), drivers see `error` in
    /// `check_aborted`, and waiters are woken. The first error wins.
    pub(crate) fn abort(&self, error: MemoryError) {
        let Some(group) = self.group.as_ref().filter(|g| g.kind == GroupKind::Query) else {
            return;
        };
        {
            let mut e = lock(&group.error);
            if e.is_none() {
                *e = Some(error);
            }
        }
        self.word.fetch_or(ABORTED, Ordering::AcqRel);
        group.aborted.store(true, Ordering::Release);
        group.abort_event.notify();
    }

    pub(crate) fn consumer(&self, id: ConsumerId) -> Result<Arc<Consumer>, MemoryError> {
        lock(&self.consumers)
            .get(&id)
            .cloned()
            .ok_or(MemoryError::UnknownConsumer { id })
    }

    fn group_error(&self) -> MemoryError {
        self.group
            .as_ref()
            .and_then(|g| g.check().err())
            .unwrap_or(MemoryError::Aborted { held: 0 })
    }

    /// The fast path: no arbitration, no await. Spill scratch
    /// ([`Class::Scratch`]) may use the pools' floors and is granted exactly
    /// (no quantum slack outlives it under the floor).
    pub(crate) fn try_reserve_for(
        self: &Arc<Self>,
        consumer: &Consumer,
        bytes: usize,
        class: Class,
    ) -> Result<(), Denied> {
        if let Some(g) = &self.group {
            g.check().map_err(Denied::Error)?;
        }
        let mut u = lock(&consumer.usage);
        if u.closed {
            return Err(Denied::Error(MemoryError::UnknownConsumer {
                id: consumer.id,
            }));
        }
        let exhausted = |available| {
            Denied::Error(MemoryError::Exhausted {
                requested: bytes,
                available,
            })
        };
        let new_used = u
            .used
            .checked_add(bytes)
            .filter(|n| *n <= MAX_BYTES)
            .ok_or_else(|| exhausted(0))?;
        if new_used <= u.granted {
            u.used = new_used;
            return Ok(());
        }
        let quantised = match class {
            Class::Ordinary | Class::Unguarded => {
                round_up(new_used, consumer.quantum).min(MAX_BYTES)
            }
            Class::Scratch => new_used,
        };
        if class == Class::Ordinary {
            crate::resident::sample();
        }
        let mut result = self
            .add_chain(quantised - u.granted, class)
            .map(|()| quantised);
        if matches!(result, Err((_, Refusal::Limit))) && quantised > new_used {
            // The rounded amount does not fit; the exact amount might.
            result = self
                .add_chain(new_used - u.granted, class)
                .map(|()| new_used);
        }
        match result {
            Ok(granted) => {
                u.used = new_used;
                u.granted = granted;
                Ok(())
            }
            Err((_, Refusal::Aborted)) => Err(Denied::Error(self.group_error())),
            Err((binding, Refusal::Limit)) => {
                crate::release::note_pressure();
                Err(Denied::Limit {
                    need: new_used - u.granted,
                    binding,
                })
            }
        }
    }

    pub(crate) fn release_for(&self, consumer: &Consumer, bytes: usize) {
        let mut u = lock(&consumer.usage);
        u.used -= bytes.min(u.used);
        let granted = u.granted.min(round_up(u.used, consumer.quantum));
        self.sub_chain(u.granted - granted);
        u.granted = granted;
    }

    /// [`release_for`](Self::release_for) of spill scratch, which was
    /// granted exactly: the bytes leave the grant too, so rounding the rest
    /// up does not keep them. Slack from before the scratch stays.
    fn release_scratch_for(&self, consumer: &Consumer, bytes: usize) {
        let mut u = lock(&consumer.usage);
        let bytes = bytes.min(u.used);
        u.used -= bytes;
        // At least `used`: the grant covered `used + bytes` before.
        let granted = (u.granted - bytes).min(round_up(u.used, consumer.quantum));
        self.sub_chain(u.granted - granted);
        u.granted = granted;
    }

    /// The quantum for a consumer registered here.
    fn consumer_quantum(&self) -> usize {
        let mut q = self.shared.quantum;
        let mut cur = Some(self);
        while let Some(n) = cur {
            if let Some(l) = n.limit {
                q = q.min(l / QUANTUM_LIMIT_DIVISOR);
            }
            cur = n.parent.as_deref();
        }
        q.max(1)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Children hold their parent, so they are gone and have already
        // returned their grants: what is left belongs to our own consumers.
        // Normally nothing: every `ConsumerHandle` holds this node's pool and
        // unregisters (returning its bytes) when dropped. A node being
        // dropped can no longer be upgraded, so its consumers are already
        // invisible to arbitration; the registry order does not matter here.
        let mut registry = lock(&self.shared.registry);
        for id in lock(&self.consumers).keys() {
            registry.remove(id);
        }
        drop(registry);
        let own = self.reserved();
        if let Some(p) = &self.parent {
            p.sub_chain(own);
        }
    }
}

/// The spill-scratch floor of a pool with `limit`.
fn floor(limit: Option<usize>, reserve: usize) -> usize {
    limit.map_or(0, |l| reserve.min(l.min(MAX_BYTES) / FLOOR_LIMIT_DIVISOR))
}

/// One pool or consumer of a [`PoolSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolEntry {
    /// `/`-separated names from the process root.
    pub path: String,
    /// The path of the pool above, `None` for the root of the snapshot.
    pub parent: Option<String>,
    /// A consumer (otherwise a pool).
    pub is_consumer: bool,
    /// Bytes held (a pool: its subtree; a consumer: what it was granted).
    pub reserved: usize,
    /// The most a pool's subtree has held at once; a consumer's current
    /// grant (consumers keep no high-water mark).
    pub peak: usize,
    /// The pool's own limit.
    pub limit: Option<usize>,
    /// The consumer can be asked to spill.
    pub spillable: bool,
}

/// The pools and consumers of a tree as plain data (`system.memory`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolSnapshot {
    /// Pools before the consumers below them, parents first.
    pub entries: Vec<PoolEntry>,
}

/// The `/`-joined names from the root down to `node`.
fn node_path(node: &Arc<Node>) -> String {
    let mut names = Vec::new();
    let mut cur = Some(node);
    while let Some(n) = cur {
        names.push(if n.parent.is_none() {
            "process"
        } else {
            n.name.as_str()
        });
        cur = n.parent.as_ref();
    }
    names.reverse();
    names.join("/")
}

static NEXT_CONSUMER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The pool-tree implementation of [`MemoryPool`]. The root's children are
/// queries ([`MemoryPool::child`]), capped pools for external consumers
/// ([`TreePool::external`]) or tenant pools ([`TreePool::tenant`]) whose own
/// children are queries; below a query, any depth of task, pipeline and
/// operator pools.
#[derive(Debug)]
pub struct TreePool {
    node: Arc<Node>,
}

impl TreePool {
    fn register_consumer(
        &self,
        name: &str,
        spill: Option<&Arc<dyn Spillable>>,
        credit: Option<Arc<GrantCredit>>,
    ) -> ConsumerId {
        let shared = &self.node.shared;
        let id = ConsumerId(NEXT_CONSUMER.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        let consumer = Arc::new(Consumer {
            id,
            name: name.to_owned(),
            owner: spill.and_then(|s| s.owner()),
            spill: spill.map(Arc::downgrade),
            quantum: self.node.consumer_quantum(),
            usage: Mutex::new(Usage::default()),
            node: Arc::downgrade(&self.node),
            credit,
            waiting: AtomicBool::new(false),
        });
        lock(&shared.registry).insert(id, Arc::downgrade(&consumer));
        lock(&self.node.consumers).insert(id, consumer);
        id
    }

    /// A new process root, timing arbitration with [`SystemClock`].
    pub fn new(config: &MemoryConfig) -> Arc<Self> {
        Self::with_clock(config, Arc::new(SystemClock::new()))
    }

    /// A new process root whose arbitration deadlines use `clock`.
    pub fn with_clock(config: &MemoryConfig, clock: Arc<dyn Clock>) -> Arc<Self> {
        let shared = Arc::new(Shared {
            quantum: config.quantum.max(1),
            scratch_reserve: config.spill_scratch_reserve,
            clock,
            spill_wait_timeout: config.spill_wait_timeout,
            abort_release_timeout: config.abort_release_timeout,
            registry: Mutex::new(BTreeMap::new()),
            rounds: Rounds::default(),
            release: ReleaseSignal::default(),
            stats: Stats::default(),
            cut: AtomicUsize::new(0),
            moving: Mutex::new(()),
            #[cfg(test)]
            probe: TransferProbe::default(),
        });
        let pool = Arc::new(Self {
            node: Arc::new(Node {
                name: "root".to_owned(),
                limit: config.limit.map(|l| l.min(MAX_BYTES)),
                floor: floor(config.limit, config.spill_scratch_reserve),
                word: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                parent: None,
                depth: 0,
                group: None,
                consumers: Mutex::new(HashMap::new()),
                shared,
            }),
        });
        if pool.node.limit.is_some() && config.resident_guard {
            crate::resident::register(&pool.node);
        }
        pool
    }

    fn new_child(
        parent: &Arc<Node>,
        name: &str,
        limit: Option<usize>,
        group: Arc<Group>,
    ) -> Arc<Self> {
        Arc::new(Self {
            node: Arc::new(Node {
                name: name.to_owned(),
                limit: limit.map(|l| l.min(MAX_BYTES)),
                floor: floor(limit, parent.shared.scratch_reserve),
                word: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                parent: Some(Arc::clone(parent)),
                depth: parent.depth + 1,
                group: Some(group),
                consumers: Mutex::new(HashMap::new()),
                shared: Arc::clone(&parent.shared),
            }),
        })
    }

    /// [`MemoryPool::child`], returning the concrete type.
    pub(crate) fn child_pool(&self, name: &str, limit: Option<usize>) -> Arc<TreePool> {
        self.child_pool_with_priority(name, limit, DEFAULT_PRIORITY)
    }

    /// [`MemoryPool::child_with_priority`], returning the concrete type.
    pub(crate) fn child_pool_with_priority(
        &self,
        name: &str,
        limit: Option<usize>,
        priority: u8,
    ) -> Arc<TreePool> {
        let p = &self.node;
        let group = match &p.group {
            Some(g) => Arc::clone(g),
            None => Arc::new(Group::with_priority(
                GroupKind::Query,
                priority.min(MAX_PRIORITY),
            )),
        };
        Self::new_child(p, name, limit, group)
    }

    /// A tenant pool under the root (a session of a shared engine runtime):
    /// its children ([`MemoryPool::child`]) are queries, each its own group
    /// that arbitrates and can be aborted, all bounded by `limit` as well as
    /// by the root. A request a tenant's limit refuses arbitrates inside the
    /// tenant (spills, then aborts one of its queries), never outside it.
    ///
    /// ```
    /// use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    /// let root = TreePool::new(&MemoryConfig { limit: Some(64 << 20), ..MemoryConfig::default() });
    /// let tenant = root.tenant("session:a", Some(16 << 20));
    /// let query = tenant.child("q1", None);
    /// assert_eq!(query.effective_limit(), Some(16 << 20));
    /// ```
    pub fn tenant(&self, name: &str, limit: Option<usize>) -> Arc<TreePool> {
        let mut root = &self.node;
        while let Some(p) = &root.parent {
            root = p;
        }
        Arc::new(Self {
            node: Arc::new(Node {
                name: name.to_owned(),
                limit: limit.map(|l| l.min(MAX_BYTES)),
                floor: floor(limit, root.shared.scratch_reserve),
                word: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                parent: Some(Arc::clone(root)),
                depth: 1,
                group: None,
                consumers: Mutex::new(HashMap::new()),
                shared: Arc::clone(&root.shared),
            }),
        })
    }

    /// A capped pool under the root for external consumers (a UDF worker
    /// pool's RSS, scan prefetch buffers). Its consumers reserve with the
    /// fast path only, even through [`MemoryPool::reserve`]: they can be
    /// asked to shed memory by other rounds but never start one, so they
    /// never cause a query to be aborted, and they are never aborted.
    pub fn external(&self, name: &str, cap: usize) -> Arc<dyn MemoryPool> {
        let mut root = &self.node;
        while let Some(p) = &root.parent {
            root = p;
        }
        Self::new_child(
            root,
            name,
            Some(cap),
            Arc::new(Group::new(GroupKind::External)),
        )
    }

    /// Arbitration counters of the whole tree.
    pub fn stats(&self) -> ArbitrationStats {
        let s = &self.node.shared.stats;
        ArbitrationStats {
            rounds: s.rounds.load(Ordering::Relaxed),
            spill_requests: s.spill_requests.load(Ordering::Relaxed),
            aborts: s.aborts.load(Ordering::Relaxed),
        }
    }

    /// How often a round found that memory about to be released (an unsettled
    /// grant, a spill write, a holding cohort member, a finalize) covers its
    /// request and waited for it (for tests: a request stands in that wait).
    #[doc(hidden)]
    pub fn release_waits(&self) -> u64 {
        self.node.shared.stats.release_waits.load(Ordering::SeqCst)
    }

    fn try_reserve_class(
        &self,
        id: ConsumerId,
        bytes: usize,
        class: Class,
    ) -> Result<(), MemoryError> {
        let consumer = self.node.consumer(id)?;
        self.node
            .try_reserve_for(&consumer, bytes, class)
            .map_err(|d| match d {
                Denied::Error(e) => e,
                Denied::Limit { binding, .. } => MemoryError::Exhausted {
                    requested: bytes,
                    available: binding.available(),
                },
            })
    }

    #[cfg(test)]
    pub(crate) fn node(&self) -> &Arc<Node> {
        &self.node
    }
}

impl MemoryPool for TreePool {
    fn spill_wait_timeout(&self) -> Duration {
        self.node.shared.spill_wait_timeout
    }

    fn child(&self, name: &str, limit: Option<usize>) -> Arc<dyn MemoryPool> {
        self.child_pool(name, limit)
    }

    fn child_with_priority(
        &self,
        name: &str,
        limit: Option<usize>,
        priority: u8,
    ) -> Arc<dyn MemoryPool> {
        self.child_pool_with_priority(name, limit, priority)
    }

    fn register(&self, name: &str, spill: Option<Arc<dyn Spillable>>) -> ConsumerId {
        self.register_consumer(name, spill.as_ref(), None)
    }

    fn register_with_credit(
        &self,
        name: &str,
        spill: Option<Arc<dyn Spillable>>,
        credit: &Arc<GrantCredit>,
    ) -> ConsumerId {
        credit.notify(Arc::downgrade(&self.node.shared));
        self.register_consumer(name, spill.as_ref(), Some(Arc::clone(credit)))
    }

    fn unregister(&self, id: ConsumerId) {
        let removed = lock(&self.node.consumers).remove(&id);
        if let Some(c) = removed {
            let mut u = lock(&c.usage);
            self.node.sub_chain(u.granted);
            *u = Usage {
                closed: true,
                ..Usage::default()
            };
        }
        // Last: while the bytes were being returned the consumer stayed
        // visible to arbitration, so its query (if aborted) counted as a
        // pending release. Closed, it now offers nothing to spill or wait for.
        lock(&self.node.shared.registry).remove(&id);
    }

    fn try_reserve(&self, id: ConsumerId, bytes: usize) -> Result<(), MemoryError> {
        self.try_reserve_class(id, bytes, Class::Ordinary)
    }

    fn try_reserve_scratch(&self, id: ConsumerId, bytes: usize) -> Result<(), MemoryError> {
        self.try_reserve_class(id, bytes, Class::Scratch)
    }

    fn try_reserve_unguarded(&self, id: ConsumerId, bytes: usize) -> Result<(), MemoryError> {
        self.try_reserve_class(id, bytes, Class::Unguarded)
    }

    fn reserve<'a>(
        &'a self,
        id: ConsumerId,
        bytes: usize,
    ) -> BoxFuture<'a, Result<(), MemoryError>> {
        Box::pin(crate::arbitrate::reserve(
            Arc::clone(&self.node),
            id,
            bytes,
            Escalation::Abort,
        ))
    }

    fn reserve_without_abort<'a>(
        &'a self,
        id: ConsumerId,
        bytes: usize,
    ) -> BoxFuture<'a, Result<(), MemoryError>> {
        Box::pin(crate::arbitrate::reserve(
            Arc::clone(&self.node),
            id,
            bytes,
            Escalation::SpillOnly,
        ))
    }

    fn spill_idle(&self, id: ConsumerId, bytes: usize) -> BoxFuture<'_, usize> {
        Box::pin(crate::arbitrate::spill_idle(
            Arc::clone(&self.node),
            id,
            bytes,
        ))
    }

    fn release(&self, id: ConsumerId, bytes: usize) {
        if let Ok(c) = self.node.consumer(id) {
            self.node.release_for(&c, bytes);
        }
    }

    fn release_scratch(&self, id: ConsumerId, bytes: usize) {
        if let Ok(c) = self.node.consumer(id) {
            self.node.release_scratch_for(&c, bytes);
        }
    }

    fn transfer(&self, from: ConsumerId, to: ConsumerId, bytes: usize) -> Result<(), MemoryError> {
        let (a, b) = (self.node.consumer(from)?, self.node.consumer(to)?);
        if from == to {
            return Ok(());
        }
        // Both consumers sit on this node, so its totals do not change: the
        // bytes move from one consumer's `used`/`granted` to the other's. No
        // round plans in between, when neither has them.
        let _moving = self.node.shared.no_transfer();
        let moved = {
            let mut u = lock(&a.usage);
            let moved = bytes.min(u.used);
            u.used -= moved;
            u.granted -= moved;
            moved
        };
        #[cfg(test)]
        {
            let halfway = lock(&self.node.shared.probe.halfway).take();
            if let Some(f) = halfway {
                f();
            }
        }
        let mut v = lock(&b.usage);
        if v.closed {
            drop(v);
            // `to` unregistered meanwhile: the bytes stay with `from`.
            let mut u = lock(&a.usage);
            u.used += moved;
            u.granted += moved;
            return Err(MemoryError::UnknownConsumer { id: to });
        }
        v.used += moved;
        v.granted += moved;
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.node.reserved()
    }

    fn snapshot(&self) -> PoolSnapshot {
        let live = self.node.shared.consumers();
        // Consumers of this subtree, each with the pools above it up to here.
        let mut pools: Vec<Arc<Node>> = vec![Arc::clone(&self.node)];
        let mut consumers = Vec::new();
        for c in live {
            let Some(node) = c.node.upgrade() else {
                continue;
            };
            let mut chain = Vec::new();
            let mut cur = Some(Arc::clone(&node));
            let mut inside = false;
            while let Some(n) = cur {
                if Arc::ptr_eq(&n, &self.node) {
                    inside = true;
                    break;
                }
                cur = n.parent.clone();
                chain.push(n);
            }
            if !inside {
                continue;
            }
            for n in chain {
                if !pools.iter().any(|p| Arc::ptr_eq(p, &n)) {
                    pools.push(n);
                }
            }
            consumers.push((c, node));
        }
        pools.sort_by_key(|n| (n.depth, node_path(n)));
        consumers.sort_by_key(|(c, _)| c.id);
        let mut entries: Vec<PoolEntry> = pools
            .iter()
            .map(|n| PoolEntry {
                path: node_path(n),
                parent: n
                    .parent
                    .as_ref()
                    .filter(|_| !Arc::ptr_eq(n, &self.node))
                    .map(node_path),
                is_consumer: false,
                reserved: n.reserved(),
                peak: n.peak(),
                limit: n.limit(),
                spillable: false,
            })
            .collect();
        for (c, node) in consumers {
            let granted = lock(&c.usage).granted;
            entries.push(PoolEntry {
                path: format!("{}/{}", node_path(&node), c.name),
                parent: Some(node_path(&node)),
                is_consumer: true,
                reserved: granted,
                peak: granted,
                limit: None,
                spillable: c.spill.as_ref().and_then(Weak::upgrade).is_some(),
            });
        }
        PoolSnapshot { entries }
    }

    fn peak_reserved(&self) -> usize {
        self.node.peak()
    }

    fn limit(&self) -> Option<usize> {
        self.node.limit()
    }

    fn effective_limit(&self) -> Option<usize> {
        let mut limit: Option<usize> = None;
        let mut cur = Some(&self.node);
        while let Some(node) = cur {
            if let Some(l) = node.limit() {
                limit = Some(limit.map_or(l, |m| m.min(l)));
            }
            cur = node.parent.as_ref();
        }
        limit
    }

    fn available(&self) -> Option<usize> {
        let mut free: Option<usize> = None;
        let mut cur = Some(&self.node);
        while let Some(node) = cur {
            if node.limit().is_some() {
                let a = node.available();
                free = Some(free.map_or(a, |f| f.min(a)));
            }
            cur = node.parent.as_ref();
        }
        free
    }

    fn check_aborted(&self) -> Result<(), MemoryError> {
        self.node.group.as_ref().map_or(Ok(()), |g| g.check())
    }

    fn cohort(&self, name: &'static str) -> Option<Arc<Cohort>> {
        self.node
            .group
            .as_ref()
            .filter(|g| g.kind == GroupKind::Query)
            .map(|g| g.cohort(name))
    }

    fn aborted(&self) -> BoxFuture<'_, MemoryError> {
        Box::pin(async move {
            let Some(group) = self
                .node
                .group
                .as_ref()
                .filter(|g| g.kind == GroupKind::Query)
            else {
                return std::future::pending().await;
            };
            loop {
                // Listen before checking: an abort in between still wakes us.
                let listener = group.abort_event.listen();
                if let Err(e) = group.check() {
                    return e;
                }
                listener.await;
            }
        })
    }
}
