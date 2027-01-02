// SPDX-License-Identifier: Apache-2.0
//! The slow path: cooperative arbitration (ADR 0007 update, spec 13 §3).
//!
//! Only consumers inside a query pool arbitrate; external pools and the
//! root use the fast path only. A round is admitted per *binding* pool, the
//! pool whose limit refused the request (see [`crate::rounds`]), and works
//! inside that pool's subtree:
//! 1. **Reclaim** quantisation slack from every consumer.
//! 2. **Spill.** Request spills until the targets cover the shortfall that
//!    pending releases (memory of already-aborted queries) do not. Victims
//!    are ranked by how far their query holds memory above its fair share
//!    (`limit / active queries`), then by spillable bytes; last-resort
//!    consumers ([`Spillable::last_resort`](crate::Spillable::last_resort):
//!    reservations given up while the memory stays in use) come after all
//!    others, idle finished outputs ([`Spillable::idle`](crate::Spillable::idle))
//!    before the rest of their rank; the requester's
//!    own consumer is never asked, and the other consumers of its driver
//!    ([`crate::SpillOwner`]) only after every other victim (the driver
//!    services them while it waits; a caller that does not is given up on
//!    at `spillWaitTimeout`, as any victim that never begins). Tickets are awaited together, each completed victim
//!    is trimmed so its exact freed bytes count, and the request is retried
//!    on every release. `spillWaitTimeout` bounds the wait for a victim to
//!    *begin* its spill; a spill in progress is awaited to its end.
//!    A pass that freed nothing (a victim was refused its write scratch, or
//!    ended) moves on to the victims not asked yet. Such passes share one
//!    `spillWaitTimeout`; once it is over, one more pass asks all the other
//!    victims left together, with a full wait of its own (a victim asked
//!    late in the shared wait that did not begin is asked again there).
//!    Last-resort victims not reached by then are asked before anything
//!    else.
//! 3. **Abort.** While pending releases cover the shortfall, wait for them
//!    (no new abort). The same while they and other drivers' unsettled grants
//!    ([`crate::GrantCredit::unsettled`]: granted for a retry that has not
//!    ended, so about to be used or returned) cover it, re-planning whenever
//!    memory is released or a grant settles: a consumer whose driver waits in
//!    a round of its own, and the requester's own driver, do not count.
//!    Spill writes in progress count too: the memory of another driver's
//!    consumer while it holds a [`crate::ConsumerHandle::spilling`] guard
//!    (taken only across a write that ends without help: the blocking job
//!    and the release of the credit it freed) will be released, so the
//!    round waits for it (re-planning when a write ends) instead of failing
//!    a request while no spill can be asked of anyone. Cohort members
//!    holding count the same way: another driver's consumer with a seat
//!    holding ([`crate::ConsumerHandle::join_cohort`]: a sort's merge budget,
//!    a nested loop's chunk, freed without help) of the requester's query
//!    will release its memory, unless its driver waits in a round of its
//!    own; a requester or member registered without a driver
//!    ([`crate::SpillOwner::signal`]) never waits this way. The consumer's
//!    whole use counts, as for a write. A breaker's finalize in progress
//!    ([`crate::ConsumerHandle::finishing`]: a hash join build making its
//!    tables, unspillable until they become an idle finished output) counts
//!    the same way, unless its driver waits in a round. When the round wakes
//!    after any of these waits still short, it goes back to phase 2 and asks
//!    for spills again: a finalize makes its memory spillable rather than
//!    free, and a driver whose write freed its rows may have filled the room
//!    with new ones first. A victim that did not begin within a full
//!    `spillWaitTimeout` is left out then, unless it has begun since, or it
//!    or its driver is what the round waited for. The round also goes back, before it fails or
//!    aborts, when a consumer not asked yet offers memory for spill (a
//!    bounded number of times between two waits).
//!    Otherwise abort the query furthest above its fair share. The requester's own query fails the request with
//!    `UNABLE_TO_ACQUIRE_MEMORY` and its other tasks see
//!    `KRISHIV_QUERY_ABORTED_OUT_OF_MEMORY`; another victim is aborted and
//!    the round waits for its release. `abortReleaseTimeout` bounds the
//!    waits of the phase, and starts again once, at the first such abort; once it
//!    is over, no other query is aborted. A task- or operator-level limit (below the top
//!    of a query) fails only the request, never the whole query; a tenant
//!    pool's limit ([`crate::TreePool::tenant`]) aborts one of its queries. A request made with
//!    [`Escalation::SpillOnly`] waits for those releases, grants and writes
//!    the same way but never aborts: it fails instead, since its caller has
//!    a cheaper fallback than aborting a query.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;

use crate::consumer::Mark;
use crate::pool::{Class, Consumer, DEFAULT_PRIORITY, Denied, Group, GroupKind, Node};
use crate::spill::{OwnerId, SpillTicket};
use std::time::Instant;

use crate::sync::{AtomicBool, Ordering};
use crate::{ConsumerId, MemoryError};

/// Passes of spill requests that free memory a round makes before it
/// escalates.
const MAX_SPILL_PASSES: usize = 8;

/// Which victims [`Round::request_spills`] asks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ask {
    /// As many as cover the shortfall, in rank order.
    Enough,
    /// Every victim that is not a last resort, each for up to the shortfall.
    Every,
    /// Last-resort victims only, as many as cover the shortfall.
    LastResort,
}

/// A consumer and its driver, kept across a wait without its pool.
type Who = (ConsumerId, Option<OwnerId>);

/// What the spill phase of a round has asked so far.
#[derive(Default)]
struct Asked {
    /// Passes that freed memory.
    productive: usize,
    /// Times the phase ran again because a consumer not asked yet offered
    /// memory, since the last wait.
    again: usize,
    /// Victims that freed nothing since memory was last freed, and the
    /// last-resort ones asked.
    victims: Vec<ConsumerId>,
    /// Those of `victims` that did not begin within a full
    /// `spillWaitTimeout`, with the request they have not answered.
    silent: Vec<(Who, SpillTicket)>,
}

impl Asked {
    /// Memory was freed: every victim may be asked again.
    fn freed(&mut self) {
        self.productive += 1;
        self.victims.clear();
        self.silent.clear();
    }

    /// A silent victim that has begun its spill since is silent no more: it
    /// may be asked (for the rest, if the spill is over).
    fn drop_answered(&mut self) {
        let victims = &mut self.victims;
        self.silent.retain(|((id, _), ticket)| {
            let silent = !ticket.started();
            if !silent {
                victims.retain(|v| v != id);
            }
            silent
        });
    }

    /// The round waited for the consumers in `busy`: every victim may be
    /// asked again, except a silent one that was not among them and has
    /// still not begun its spill. It would take another full
    /// `spillWaitTimeout` of the abort phase.
    fn waited(&mut self, busy: &[Who]) {
        let mut silent = std::mem::take(&mut self.silent);
        silent.retain(|((id, owner), ticket)| {
            !ticket.started()
                && !busy
                    .iter()
                    .any(|(b, o)| b == id || (o.is_some() && o == owner))
        });
        *self = Self {
            victims: silent.iter().map(|((id, _), _)| *id).collect(),
            silent,
            ..Self::default()
        };
    }

    /// Whether the phase may run again without a wait in between.
    fn may_repeat(&self) -> bool {
        self.productive < MAX_SPILL_PASSES && self.again < MAX_SPILL_PASSES
    }
}

/// How far a round may go to make room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Escalation {
    /// Reclaim, spill, then abort queries.
    Abort,
    /// Reclaim and spill only.
    SpillOnly,
}

pub(crate) async fn reserve(
    node: Arc<Node>,
    id: ConsumerId,
    bytes: usize,
    escalation: Escalation,
) -> Result<(), MemoryError> {
    let consumer = node.consumer(id)?;
    let _waiting = Waiting::enter(Arc::clone(&consumer), &node.shared);
    let round = Round {
        node,
        consumer,
        bytes,
        escalation,
        unguarded: AtomicBool::new(false),
    };
    let Some((mut binding, need)) = round.attempt()? else {
        return Ok(());
    };
    let arbitrates = round
        .node
        .group
        .as_ref()
        .is_some_and(|g| g.kind == GroupKind::Query);
    if !arbitrates || binding.grant_limit().is_some_and(|l| need > l) {
        // External or root consumers never start a round; a request larger
        // than the limit could never fit, whatever is freed.
        return Err(round.exhausted(&binding));
    }
    let shared = Arc::clone(&round.node.shared);
    // Before anything is spilled or aborted: a round must be able to time out.
    shared.clock.prepare()?;
    loop {
        let _slot = race_abort(round.group(), shared.rounds.enter(Arc::clone(&binding))).await?;
        shared.stats.rounds.fetch_add(1, Ordering::Relaxed);
        match round.run(&binding).await? {
            Step::Granted => return Ok(()),
            Step::Rebind(b) | Step::Short(b, _) => binding = b,
        }
    }
}

/// [`MemoryPool::spill_idle`](crate::MemoryPool::spill_idle) of a tree
/// pool: idle consumers of the requester's query, largest first, asked for
/// `bytes` together. No round is entered: the requester's own consumers
/// have not spilled yet, so this asks nothing of anyone else's driver.
pub(crate) async fn spill_idle(node: Arc<Node>, id: ConsumerId, bytes: usize) -> usize {
    if bytes == 0 {
        return 0;
    }
    let Some(query) = node
        .consumer(id)
        .ok()
        .and_then(|c| c.node.upgrade())
        .and_then(|n| n.group_node())
        .filter(|q| q.group.as_ref().is_some_and(|g| g.kind == GroupKind::Query))
    else {
        return 0;
    };
    let mut idle: Vec<_> = node
        .shared
        .consumers()
        .into_iter()
        .filter(|c| c.id != id)
        .filter_map(|c| {
            let n = c.node.upgrade()?;
            let spill = c.spillable().filter(|s| s.idle())?;
            let held = spill.spillable_bytes().min(c.used());
            (n.is_within(&query) && !aborted(&n) && held > 0).then_some((held, spill))
        })
        .collect();
    idle.sort_by_key(|(held, _)| std::cmp::Reverse(*held));
    let mut remaining = bytes;
    let mut tickets = Vec::new();
    for (held, spill) in idle {
        if remaining == 0 {
            break;
        }
        let target = held.min(remaining);
        remaining -= target;
        node.shared
            .stats
            .spill_requests
            .fetch_add(1, Ordering::Relaxed);
        tickets.push(spill.request_spill(target));
    }
    let mut freed = 0usize;
    for t in tickets {
        freed = freed.saturating_add(t.await);
    }
    freed
}

/// Marks a consumer as waiting in arbitration while it lives: its unsettled
/// grant is not counted as in flight, and its driver's holding cohort
/// members are not waited for, since its driver is blocked here. Entering
/// wakes rounds that may be waiting for either, so they re-plan.
struct Waiting(Arc<Consumer>);

impl Waiting {
    fn enter(consumer: Arc<Consumer>, shared: &crate::pool::Shared) -> Self {
        consumer.credit.mark(Mark::Waiting);
        // Unconditional: another consumer of this driver may hold a seat.
        shared.release.released();
        Self(consumer)
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.credit.unmark(Mark::Waiting);
    }
}

/// Awaits `fut`, unless the group is aborted first.
pub(crate) async fn race_abort<F: Future>(
    group: Option<&Group>,
    fut: F,
) -> Result<F::Output, MemoryError> {
    let Some(group) = group else {
        return Ok(fut.await);
    };
    let mut fut = pin!(fut);
    loop {
        let mut aborted = group.abort_event.listen();
        group.check()?;
        let done = poll_fn(|cx| {
            if let Poll::Ready(v) = fut.as_mut().poll(cx) {
                return Poll::Ready(Some(v));
            }
            Pin::new(&mut aborted).poll(cx).map(|()| None)
        })
        .await;
        if let Some(v) = done {
            return Ok(v);
        }
    }
}

/// Where a retry left the request.
enum Step {
    Granted,
    /// A pool outside the round's subtree refused: re-enter there.
    Rebind(Arc<Node>),
    /// `binding` (inside the round's subtree) refused `need` bytes.
    Short(Arc<Node>, usize),
}

/// How a wait ended, short of a grant.
enum Waited {
    Step(Step),
    /// All tickets completed ([`Until::Tickets`]), or something changed
    /// ([`Until::Pending`], [`Until::Change`]): re-plan.
    TicketsDone,
    Deadline,
}

/// When a [`Round::wait`] ends, short of a grant or its deadline.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Until {
    /// Once every ticket completed.
    Tickets,
    /// While pending releases cover the shortfall: at the first release or
    /// abort the caller re-plans. A release reaches the root before the
    /// aborted query's own counter, so `pending` can count bytes the binding
    /// already got back; re-planning then finds the rest of the shortfall
    /// still to fund (another abort) instead of waiting out the deadline.
    Pending,
    /// At the first release, credit taken, ticket or abort: the caller
    /// re-plans.
    Change,
}

/// A consumer and the node it is registered on.
type Placed = (Arc<Consumer>, Arc<Node>);

/// Whom `tickets` were asked of, without their pools.
fn asked_of(tickets: &[(SpillTicket, Arc<Consumer>, Arc<Node>)]) -> Vec<(Who, SpillTicket)> {
    tickets
        .iter()
        .map(|(t, c, _)| ((c.id, c.owner), t.clone()))
        .collect()
}

/// The groups (queries, external pools) involved in a round and their fair
/// shares.
struct Plan {
    groups: Vec<Arc<Node>>,
    fair_share: usize,
    /// Bytes held by aborted queries in the subtree: they will be released.
    pending: usize,
    /// Unsettled grants of other drivers' consumers in the subtree (see
    /// [`Consumer::unsettled`]): about to be used or returned.
    credit: usize,
    /// Bytes of other consumers with a spill write in progress
    /// ([`crate::ConsumerHandle::spilling`]): about to be released.
    writing: usize,
    /// Bytes of other drivers' consumers of the requester's query with a
    /// cohort seat holding ([`crate::ConsumerHandle::join_cohort`]): memory
    /// the member frees on its own (a sort's merge budget, a nested loop's
    /// chunk). A driver waiting in a round of its own is left out: its
    /// member may need that round's memory before it frees anything.
    holding: usize,
    /// Bytes of other drivers' consumers with a finalize in progress
    /// ([`crate::ConsumerHandle::finishing`]): about to become spillable.
    finishing: usize,
    /// The consumers counted in the four sums above.
    busy: Vec<Who>,
}

impl Plan {
    /// Pending releases, unsettled grants, spill writes in progress and
    /// holding cohort members and finalizes in progress cover `shortfall`,
    /// and some of it is grants, finalizes,
    /// writes or members (a wait for pending releases alone is the abort
    /// phase's own).
    fn covered_by_releases(&self, shortfall: usize) -> bool {
        (self.credit > 0 || self.writing > 0 || self.holding > 0 || self.finishing > 0)
            && self
                .pending
                .saturating_add(self.credit)
                .saturating_add(self.writing)
                .saturating_add(self.holding)
                .saturating_add(self.finishing)
                >= shortfall
    }
    /// Releases of already-aborted queries alone cover `shortfall`.
    fn covered_by_pending(&self, shortfall: usize) -> bool {
        self.pending > 0 && self.pending >= shortfall
    }
    fn excess(&self, group: Option<&Arc<Node>>) -> usize {
        group.map_or(0, |g| g.reserved().saturating_sub(self.fair_share))
    }
}

struct Round {
    node: Arc<Node>,
    consumer: Arc<Consumer>,
    bytes: usize,
    escalation: Escalation,
    /// Set once spilling is exhausted: the round then asks without the
    /// resident-set guard's cut, so the cut never fails or aborts an arbitrated request.
    unguarded: AtomicBool,
}

fn aborted(n: &Node) -> bool {
    n.group.as_ref().is_some_and(|g| g.is_aborted())
}

impl Round {
    fn group(&self) -> Option<&Group> {
        self.node.group.as_deref()
    }

    /// `None` when granted, else the binding pool and the bytes it refused.
    fn attempt(&self) -> Result<Option<(Arc<Node>, usize)>, MemoryError> {
        match self
            .node
            .try_reserve_for(&self.consumer, self.bytes, self.class())
        {
            Ok(()) => Ok(None),
            Err(Denied::Error(e)) => Err(e),
            Err(Denied::Limit { binding, need }) => Ok(Some((binding, need))),
        }
    }

    /// The ceiling the round's requests are checked against.
    fn class(&self) -> Class {
        if self.unguarded.load(Ordering::Acquire) {
            Class::Unguarded
        } else {
            Class::Ordinary
        }
    }

    fn step(&self, slot: &Node) -> Result<Step, MemoryError> {
        Ok(match self.attempt()? {
            None => Step::Granted,
            Some((b, _)) if !b.is_within(slot) => Step::Rebind(b),
            Some((b, need)) => Step::Short(b, need),
        })
    }

    fn exhausted(&self, binding: &Node) -> MemoryError {
        if tracing::enabled!(tracing::Level::DEBUG) {
            self.trace_exhausted(binding);
        }
        MemoryError::Exhausted {
            requested: self.bytes,
            available: binding.available(),
        }
    }

    /// What held `binding` when this round gave up: one debug event with
    /// every live consumer below it (used and spillable bytes, unsettled
    /// grant, whether its driver waits in a round), for diagnosing a refusal
    /// no spill could cover.
    fn trace_exhausted(&self, binding: &Node) {
        use std::fmt::Write as _;
        let mut held = String::new();
        for (c, _) in self.consumers_within(binding) {
            let spillable = c.spillable().map(|s| s.spillable_bytes());
            let marks = c.marks();
            let _ = write!(
                held,
                "[{} used={} spillable={spillable:?} unsettled={} waiting={} writing={} holding={} finishing={}] ",
                c.name(),
                c.used(),
                c.unsettled(),
                marks.has(Mark::Waiting),
                marks.has(Mark::Writing),
                marks.has(Mark::Holding),
                marks.has(Mark::Finishing),
            );
        }
        tracing::debug!(
            requester = self.consumer.name(),
            requested = self.bytes,
            binding_reserved = binding.reserved(),
            binding_available = binding.available(),
            %held,
            "memory arbitration exhausted"
        );
    }

    /// Live consumers in `binding`'s subtree with their nodes.
    fn consumers_within(&self, binding: &Node) -> Vec<Placed> {
        self.node
            .shared
            .consumers()
            .into_iter()
            .filter_map(|c| {
                let n = c.node.upgrade()?;
                n.is_within(binding).then_some((c, n))
            })
            .collect()
    }

    /// The live consumers in `binding`'s subtree and the plan made from them,
    /// read while no transfer moves bytes from one of them to another.
    fn planned(&self, binding: &Arc<Node>) -> (Vec<Placed>, Plan) {
        let _still = self.node.shared.no_transfer();
        let consumers = self.consumers_within(binding);
        let plan = self.plan(binding, &consumers);
        (consumers, plan)
    }

    fn plan(&self, binding: &Arc<Node>, consumers: &[Placed]) -> Plan {
        let mut groups: Vec<Arc<Node>> = Vec::new();
        let candidates = consumers
            .iter()
            .filter_map(|(_, n)| n.group_node())
            .chain(self.node.group_node());
        for g in candidates {
            if g.is_within(binding) && !groups.iter().any(|x| Arc::ptr_eq(x, &g)) {
                groups.push(g);
            }
        }
        let active = groups
            .iter()
            .filter(|g| !aborted(g) && g.reserved() > 0)
            .count()
            .max(1);
        let me = &self.consumer;
        let own_query = me.owner.zip(self.node.group_node());
        // Drivers waiting anywhere, not only in `binding`: a member's driver
        // may wait in a round for a consumer of a sibling pool.
        let waiting: Vec<OwnerId> = own_query
            .iter()
            .flat_map(|_| self.node.shared.consumers())
            .filter(|c| c.marks().has(Mark::Waiting))
            .filter_map(|c| c.owner)
            .collect();
        let (mut credit, mut writing, mut holding, mut finishing) = (0usize, 0, 0, 0);
        let mut busy = Vec::new();
        // One visit per consumer, which counts its bytes once or not at all,
        // from marks read at one moment: a consumer that goes from a finalize
        // to the write of its rows meanwhile is seen in the one or the other,
        // never in neither. Its grant is read before its marks and its bytes
        // after them: what it used or released in between is then in its
        // marks, or back in the pool when the caller reads the shortfall.
        for (c, n) in consumers {
            if c.id == me.id || (c.owner.is_some() && c.owner == me.owner) || aborted(n) {
                continue;
            }
            let unsettled = c.unsettled();
            let marks = c.marks();
            // A cohort member frees its memory on its own, unless its driver
            // waits in a round (which may be this round's wait, the other
            // way) or is the requester's (which pulls it). Both drivers must
            // be known: a consumer registered without one could be either.
            // Cohorts are per query: only the requester's query's count.
            let holds = || {
                marks.has(Mark::Holding)
                    && c.owner.is_some_and(|o| !waiting.contains(&o))
                    && own_query.as_ref().is_some_and(|(_, query)| {
                        n.group_node().is_some_and(|g| Arc::ptr_eq(&g, query))
                    })
            };
            let (sum, bytes) = if marks.has(Mark::Writing) {
                // A write ends without help, even one its driver started
                // while it waits in a round of its own (a self-spill).
                (&mut writing, c.used())
            } else if holds() {
                (&mut holding, c.used())
            } else if marks.has(Mark::Waiting) {
                // A finalize or a retry may need its round's memory first.
                continue;
            } else if marks.has(Mark::Finishing) && !marks.has(Mark::Holding) {
                (&mut finishing, c.used())
            } else {
                (&mut credit, unsettled)
            };
            *sum = sum.saturating_add(bytes);
            if bytes > 0 {
                busy.push((c.id, c.owner));
            }
        }
        Plan {
            credit,
            writing,
            holding,
            finishing,
            busy,
            fair_share: binding.limit().unwrap_or(usize::MAX) / active,
            pending: groups
                .iter()
                .filter(|g| aborted(g))
                .map(|g| g.reserved())
                .sum(),
            groups,
        }
    }

    async fn run(&self, slot: &Arc<Node>) -> Result<Step, MemoryError> {
        let shared = Arc::clone(&self.node.shared);

        // 1. Reclaim quantisation slack.
        let binding = match self.step(slot)? {
            Step::Short(b, _) => b,
            s => return Ok(s),
        };
        for (c, n) in self.consumers_within(&binding) {
            c.trim(&n);
        }

        // 2. Spill what pending releases do not cover.
        let mut asked = Asked::default();
        if let Some(s) = self.spill_phase(slot, &mut asked).await? {
            return Ok(s);
        }

        // Spilling is exhausted. The resident-set guard's cut only makes
        // queries spill: from here on, ask without it.
        self.unguarded.store(true, Ordering::Release);

        // 3. Abort, never more than the shortfall needs (a request made
        // with `SpillOnly` waits the same way, then fails instead).
        let mut deadline = shared.clock.now() + shared.abort_release_timeout;
        let mut first_abort = true;
        loop {
            let (binding, need) = match self.step(slot)? {
                Step::Short(b, need) => (b, need),
                s => return Ok(s),
            };
            let (consumers, plan) = self.planned(&binding);
            asked.drop_answered();
            let unasked = self.has_victim(&consumers, &asked.victims);
            // Kept across a wait, the consumers and the plan would keep the
            // pools of an aborted query alive, which give back what they
            // still hold when they are dropped.
            drop(consumers);
            let shortfall = binding.shortfall(need, self.class());
            if shortfall == 0 {
                // Released since the refused attempt (the victim's release
                // may have funded it): ask again before aborting anything.
                // Each pass re-reads the counters only; a shortfall of 0
                // means room was free at that read, so this cannot spin
                // without other reservations (fast path or rounds) taking
                // that room each time.
                continue;
            }
            if plan.covered_by_pending(shortfall) {
                drop(plan);
                match self
                    .wait(slot, deadline, Vec::new(), Until::Pending)
                    .await?
                {
                    Waited::Step(s) => return Ok(s),
                    Waited::Deadline => return Err(self.exhausted(&binding)),
                    Waited::TicketsDone => continue,
                }
            }
            // Other drivers' grants are about to be used or returned, their
            // spill writes about to free memory, their finalizes about to
            // make theirs spillable: wait for them, rather than fail or
            // abort. Then ask for spills again: a finalize left its memory
            // spillable, and a driver whose write freed its rows may have
            // taken the room for new ones before this round ran.
            if plan.covered_by_releases(shortfall) {
                let busy = plan.busy;
                drop(plan.groups);
                match self.wait(slot, deadline, Vec::new(), Until::Change).await? {
                    Waited::Step(s) => return Ok(s),
                    Waited::Deadline => return Err(self.exhausted(&binding)),
                    Waited::TicketsDone => {
                        asked.waited(&busy);
                        if let Some(s) = self.spill_phase(slot, &mut asked).await? {
                            return Ok(s);
                        }
                        continue;
                    }
                }
            }
            // A consumer with nothing to spill when the spill phase planned
            // may have something now, its write over and new rows in: ask
            // it before failing or aborting anything. What it offers can be
            // gone when it is asked, each time anew, so the number of
            // repeats without a wait is bounded.
            if unasked && asked.may_repeat() {
                asked.again += 1;
                drop(plan);
                if let Some(s) = self.spill_phase(slot, &mut asked).await? {
                    return Ok(s);
                }
                continue;
            }
            if self.escalation == Escalation::SpillOnly || binding.is_inside_group() {
                return Err(self.exhausted(&binding));
            }
            // The spills asked for since the first abort may have run past the
            // deadline: another abort would get no time to release.
            if !first_abort && shared.clock.now() >= deadline {
                return Err(self.exhausted(&binding));
            }
            let own = self.node.group_node();
            let Some(victim) = self.abort_victim(&plan, own.as_ref()) else {
                return Err(self.exhausted(&binding));
            };
            shared.stats.aborts.fetch_add(1, Ordering::Relaxed);
            victim.abort(MemoryError::Aborted {
                held: victim.reserved(),
            });
            if own.as_ref().is_some_and(|o| Arc::ptr_eq(o, &victim)) {
                return Err(self.exhausted(&binding));
            }
            // The waits and spills before the first abort do not count
            // against the time the query gets to release its memory. Later
            // aborts share that time, so the phase stays bounded while other
            // queries keep taking what the aborted ones release.
            if std::mem::take(&mut first_abort) {
                deadline = shared.clock.now() + shared.abort_release_timeout;
            }
        }
    }

    /// Phase 2: spills of other consumers, as many passes as free memory,
    /// then the last-resort ones. `Some` once the request is decided. Goes
    /// on from what `asked` says was asked already.
    async fn spill_phase(
        &self,
        slot: &Arc<Node>,
        asked: &mut Asked,
    ) -> Result<Option<Step>, MemoryError> {
        let shared = Arc::clone(&self.node.shared);
        // Spill what pending releases do not cover. Bytes a spill frees
        // return to the pool, where other consumers' fast path may take
        // them before this request does: while spills keep freeing memory,
        // ask again rather than escalate (a bounded number of times).
        //
        // `asked.victims` are those asked since memory was last freed that
        // freed nothing: their spill ended empty, or they did not begin
        // within a full `spillWaitTimeout`. A victim asked late in the shared
        // wait, with less than that left, that did not begin is left out: its
        // ticket is dropped only at `deadline`, so the next pass is the last
        // one, and it asks that victim again with a full wait. Passes without
        // progress in a row share `deadline`, and the last one breaks, so
        // they end.
        let mut deadline: Option<Instant> = None;
        while asked.productive < MAX_SPILL_PASSES {
            let (binding, need) = match self.step(slot)? {
                Step::Short(b, need) => (b, need),
                s => return Ok(Some(s)),
            };
            let (consumers, plan) = self.planned(&binding);
            let shortfall = binding
                .shortfall(need, self.class())
                .saturating_sub(plan.pending);
            let now = shared.clock.now();
            // The time for victims to begin is over: ask all the others
            // together, with one last wait.
            let last = deadline.is_some_and(|d| now >= d);
            let ask = if last { Ask::Every } else { Ask::Enough };
            let tickets = self.request_spills(&consumers, &plan, shortfall, ask, &asked.victims);
            // Not kept across the wait, as in the abort phase.
            drop((consumers, plan));
            if tickets.is_empty() {
                break;
            }
            let pass = asked_of(&tickets);
            let until = deadline
                .filter(|_| !last)
                .unwrap_or_else(|| now + shared.spill_wait_timeout);
            if let Waited::Step(s) = self.wait(slot, until, tickets, Until::Tickets).await? {
                return Ok(Some(s));
            }
            // One read of each ticket decides both progress and `asked`: a
            // victim that completes after this read is not recorded as asked
            // (unless the pass waited a full timeout), so it is asked again.
            let freed: Vec<(Who, SpillTicket, Option<usize>)> = pass
                .into_iter()
                .map(|(who, t)| {
                    let freed = t.try_get();
                    (who, t, freed)
                })
                .collect();
            if freed.iter().any(|(_, _, b)| b.is_some_and(|b| b > 0)) {
                asked.freed();
                deadline = None;
                continue;
            }
            let full_wait = until >= now + shared.spill_wait_timeout;
            for (who, ticket, freed) in freed {
                if freed.is_some() {
                    asked.victims.push(who.0);
                } else if full_wait {
                    asked.victims.push(who.0);
                    asked.silent.push((who, ticket));
                }
            }
            if last {
                break;
            }
            deadline = Some(until);
        }

        // The passes can end before the last-resort victims were reached: ask
        // them now, before failing or aborting anything.
        let (binding, need) = match self.step(slot)? {
            Step::Short(b, need) => (b, need),
            s => return Ok(Some(s)),
        };
        let (consumers, plan) = self.planned(&binding);
        let shortfall = binding
            .shortfall(need, self.class())
            .saturating_sub(plan.pending);
        let tickets = self.request_spills(
            &consumers,
            &plan,
            shortfall,
            Ask::LastResort,
            &asked.victims,
        );
        drop((consumers, plan));
        if !tickets.is_empty() {
            let pass = asked_of(&tickets);
            let deadline = shared.clock.now() + shared.spill_wait_timeout;
            if let Waited::Step(s) = self.wait(slot, deadline, tickets, Until::Tickets).await? {
                return Ok(Some(s));
            }
            for (who, ticket) in pass {
                asked.victims.push(who.0);
                if ticket.try_get().is_none() {
                    asked.silent.push((who, ticket));
                }
            }
        }

        Ok(None)
    }

    /// The query of the lowest priority, then the furthest above its fair share, that is not
    /// aborted and holds memory; ties go to the requester's own query.
    fn abort_victim(&self, plan: &Plan, own: Option<&Arc<Node>>) -> Option<Arc<Node>> {
        let key = |g: &Arc<Node>| {
            let is_own = own.is_some_and(|o| Arc::ptr_eq(o, g));
            // The lowest priority first (`Reverse`), then the furthest above its share.
            let priority = g.group.as_ref().map_or(DEFAULT_PRIORITY, |x| x.priority);
            (
                std::cmp::Reverse(priority),
                plan.excess(Some(g)),
                g.reserved(),
                is_own,
            )
        };
        plan.groups
            .iter()
            .filter(|g| {
                g.group.as_ref().is_some_and(|x| x.kind == GroupKind::Query)
                    && !aborted(g)
                    && g.reserved() > 0
            })
            .max_by_key(|g| key(g))
            .cloned()
    }

    /// Whether a consumer not in `skip` offers memory for spill now.
    fn has_victim(&self, consumers: &[Placed], skip: &[ConsumerId]) -> bool {
        consumers.iter().any(|(c, n)| {
            c.id != self.consumer.id
                && !aborted(n)
                && !skip.contains(&c.id)
                && c.used() > 0
                && c.spillable().is_some_and(|s| s.spillable_bytes() > 0)
        })
    }

    /// Asks victims to spill, best first, leaving out the consumers in `skip`.
    fn request_spills(
        &self,
        consumers: &[Placed],
        plan: &Plan,
        shortfall: usize,
        ask: Ask,
        skip: &[ConsumerId],
    ) -> Vec<(SpillTicket, Arc<Consumer>, Arc<Node>)> {
        let me = &self.consumer;
        let mut victims: Vec<_> = consumers
            .iter()
            .filter(|(c, n)| c.id != me.id && !aborted(n) && !skip.contains(&c.id))
            .filter_map(|(c, n)| {
                let spill = c.spillable().filter(|s| match ask {
                    Ask::Enough => true,
                    Ask::Every => !s.last_resort(),
                    Ask::LastResort => s.last_resort(),
                })?;
                let bytes = spill.spillable_bytes().min(c.used());
                let excess = plan.excess(n.group_node().as_ref());
                // The requester's own driver services requests while it
                // waits, but has already spilled what `SpillOwner::reserve`
                // asked of it: its other consumers are asked last.
                let own = c.owner.is_some() && c.owner == me.owner;
                // Consumers that only give up reservations (memory still in
                // use) come after every real spill.
                // An idle finished output first (`Spillable::idle`).
                let rank = (spill.last_resort(), own, !spill.idle());
                (bytes > 0).then(|| (rank, excess, bytes, spill, Arc::clone(c), Arc::clone(n)))
            })
            .collect();
        victims
            .sort_by_key(|(rank, excess, bytes, ..)| (*rank, std::cmp::Reverse((*excess, *bytes))));
        let mut remaining = shortfall;
        let mut tickets = Vec::new();
        for (_, _, bytes, spill, c, n) in victims {
            if remaining == 0 {
                break;
            }
            let target = bytes.min(remaining);
            if ask != Ask::Every {
                remaining -= target;
            }
            self.node
                .shared
                .stats
                .spill_requests
                .fetch_add(1, Ordering::Relaxed);
            tickets.push((spill.request_spill(target), c, n));
        }
        tickets
    }

    /// Retries on every release, ticket completion or abort until granted,
    /// `deadline`, or as `until` says (all tickets completed, or any
    /// change). The deadline only stops waiting for victims that have not begun their
    /// spill ([`SpillTicket::started`]): at the deadline those tickets are
    /// dropped, and the round keeps waiting, with no deadline, for the
    /// spills already in progress.
    async fn wait(
        &self,
        slot: &Node,
        deadline: Instant,
        mut tickets: Vec<(SpillTicket, Arc<Consumer>, Arc<Node>)>,
        until: Until,
    ) -> Result<Waited, MemoryError> {
        let until_tickets_done = until == Until::Tickets;
        let shared = &self.node.shared;
        let waiter = shared.release.wait();
        let mut sleep = Some(shared.clock.sleep_until(deadline)?);
        loop {
            let mut released = waiter.listen();
            let mut aborted = self.group().map(|g| g.abort_event.listen());
            let short = match self.step(slot)? {
                Step::Short(b, need) => (b, need),
                s => return Ok(Waited::Step(s)),
            };
            // The caller planned before this listener existed: a grant
            // settled in between notified no one, so check it again now.
            if matches!(until, Until::Pending | Until::Change) {
                let (binding, need) = short;
                let (_, plan) = self.planned(&binding);
                let shortfall = binding.shortfall(need, self.class());
                let covered = if until == Until::Pending {
                    plan.covered_by_pending(shortfall)
                } else {
                    plan.covered_by_releases(shortfall)
                };
                if !covered {
                    return Ok(Waited::TicketsDone);
                }
                if until == Until::Change {
                    shared.stats.release_waits.fetch_add(1, Ordering::SeqCst);
                }
            }
            if until_tickets_done && tickets.is_empty() {
                return Ok(Waited::TicketsDone);
            }
            let woke = poll_fn(|cx| {
                let mut ready = false;
                let mut i = 0;
                while i < tickets.len() {
                    if Pin::new(&mut tickets[i].0).poll(cx).is_ready() {
                        let (_, c, n) = tickets.swap_remove(i);
                        // Count exactly what the spill freed, sub-quantum too.
                        c.trim(&n);
                        ready = true;
                    } else {
                        i += 1;
                    }
                }
                ready |= Pin::new(&mut released).poll(cx).is_ready();
                if let Some(a) = aborted.as_mut() {
                    ready |= Pin::new(a).poll(cx).is_ready();
                }
                if ready {
                    return Poll::Ready(true);
                }
                match sleep.as_mut() {
                    Some(s) => s.as_mut().poll(cx).map(|()| false),
                    None => Poll::Pending,
                }
            })
            .await;
            if woke && matches!(until, Until::Pending | Until::Change) {
                return Ok(match self.step(slot)? {
                    Step::Short(..) => Waited::TicketsDone,
                    s => Waited::Step(s),
                });
            }
            if woke {
                continue;
            }
            // The deadline: give up on victims that never began.
            sleep = None;
            tickets.retain(|(t, ..)| t.started());
            if tickets.is_empty() || !until_tickets_done {
                return Ok(match self.step(slot)? {
                    Step::Short(..) => Waited::Deadline,
                    s => Waited::Step(s),
                });
            }
        }
    }
}
