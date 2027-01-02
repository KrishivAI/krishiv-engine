// SPDX-License-Identifier: Apache-2.0
//! Abort-phase waits: a round waits for another driver's spill write or holding cohort member, and fails at once
//! when the awaited consumer frees nothing (ADR 0007 update 2026-11-08); a round waits for another driver's finalize
//! ([`ConsumerHandle::finishing`]) and then spills what it made spillable.

use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

/// Another driver's consumer is writing a spill (its rows are lent to the
/// writer, nothing is spillable): a request that needs those bytes waits for
/// the write to end and release them, instead of failing at once while no
/// spill can be asked of anyone.
#[tokio::test(start_paused = true)]
async fn a_round_waits_for_another_consumers_spill_write() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", None);
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(b.signal() as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    let writing = hb.spilling();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !want.is_finished(),
        "the request failed while b's spill write was in progress"
    );
    // The write ends: the rows' bytes go back, then the count.
    rows.shrink(3 * Q);
    drop(writing);
    want.await.unwrap().unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(root.stats().aborts, 0);
}

/// Another driver's spill write frees its rows, and the driver fills the
/// room with new ones before the waiting round runs: the round asks for those
/// to be spilled, instead of failing with all of the pool spillable (the
/// refusal of `two_tasks_finish_when_their_spill_writes_fill_the_pool`).
#[tokio::test(start_paused = true)]
async fn a_round_asks_again_when_the_writer_took_its_room_back() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", None);
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let signal = b.signal();
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(Arc::clone(&signal) as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    let writing = hb.spilling();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!want.is_finished());
    // No await in between: the round first runs when the room is gone again.
    rows.shrink(3 * Q);
    drop(writing);
    rows.try_grow(3 * Q).unwrap();
    signal.set_spillable_bytes(3 * Q);
    while signal.spill_requested().is_none() {
        assert!(!want.is_finished(), "the request ended without asking b");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let service = signal.begin().unwrap();
    signal.set_spillable_bytes(0);
    rows.shrink(3 * Q);
    service.complete(3 * Q);
    want.await.unwrap().unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(root.stats().aborts, 0);
}

/// Offers nothing the first time it is read, then all its memory: new rows
/// that came in between a round's spill phase and its abort phase.
struct LateRows {
    rows: std::sync::Mutex<Option<Reservation>>,
    read: AtomicBool,
    /// Frees its rows when asked (else its spill is refused).
    frees: bool,
    asked: std::sync::atomic::AtomicUsize,
}

impl LateRows {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Reservation>> {
        self.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Spillable for LateRows {
    fn spillable_bytes(&self) -> usize {
        if !self.read.swap(true, Ordering::SeqCst) {
            return 0;
        }
        let rows = self.lock();
        rows.as_ref().map_or(0, Reservation::size)
    }

    fn request_spill(&self, _target: usize) -> SpillTicket {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if !self.frees {
            return SpillTicket::ready(0);
        }
        let rows = self.lock().take();
        SpillTicket::ready(rows.map_or(0, |r| r.size()))
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }
}

/// A consumer that had nothing to spill when the round's spill phase planned
/// has rows when it would fail or abort: it is asked first. One whose spill
/// is then refused is asked once, and the request fails at once.
#[tokio::test(start_paused = true)]
async fn rows_that_come_in_after_the_spill_phase_are_asked_for() {
    for frees in [true, false] {
        let root = root(Some(4 * Q), Q);
        let q = root.child_pool("q", None);
        let a = SpillOwner::new();
        let ha = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "a",
            Some(a.signal() as Arc<dyn Spillable>),
        );
        let late = Arc::new(LateRows {
            rows: std::sync::Mutex::new(None),
            read: AtomicBool::new(false),
            frees,
            asked: std::sync::atomic::AtomicUsize::new(0),
        });
        let hb = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "b",
            Some(Arc::clone(&late) as Arc<dyn Spillable>),
        );
        let mut rows = hb.reservation();
        rows.try_grow(3 * Q).unwrap();
        *late.lock() = Some(rows);
        let started = tokio::time::Instant::now();
        let got = a.reserve_for(&ha, 2 * Q, || async {}).await;
        assert_eq!(late.asked.load(Ordering::SeqCst), 1, "frees={frees}");
        assert!(started.elapsed() < Duration::from_secs(1));
        if frees {
            got.unwrap();
            assert_eq!(root.stats().aborts, 0);
        } else {
            let class = got.unwrap_err().error_class();
            assert_eq!(class, ErrorClass::UnableToAcquireMemory);
        }
        late.lock().take();
    }
}

/// An aborted query lets go of a task pool that still holds a grant (a
/// consumer registered without a handle): the pool gives it back when it is
/// dropped, so the round that waits for it must not keep the pool alive.
#[tokio::test(start_paused = true)]
async fn a_waiting_round_does_not_keep_the_pool_of_an_aborted_query() {
    let root = root(Some(4 * Q), Q);
    let (q1, q2) = (root.child_pool("q1", None), root.child_pool("q2", None));
    let task = q2.child_pool("task", None);
    let id = MemoryPool::register(&*task, "b", None);
    task.try_reserve(id, 3 * Q).unwrap();
    let a = SpillOwner::new();
    let ha = ConsumerHandle::register(
        Arc::clone(&q1) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(root.stats().aborts, 1);
    assert!(!want.is_finished());
    drop(task);
    want.await.unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// A victim that did not begin its spill within `spillWaitTimeout` is not
/// waited for again after another driver's write ended without freeing
/// anything, and a query aborted late still gets its time to release.
#[tokio::test(start_paused = true)]
async fn a_silent_victim_does_not_use_up_the_time_of_an_abort() {
    let root = root(Some(8 * Q), Q);
    let (q1, q2) = (root.child_pool("q1", None), root.child_pool("q2", None));
    let owners = [(); 3].map(|()| SpillOwner::new());
    let [a, b, c] = &owners;
    let register = |q: &Arc<TreePool>, signal: Arc<SpillSignal>| {
        ConsumerHandle::register(
            Arc::clone(q) as Arc<dyn MemoryPool>,
            "c",
            Some(signal as Arc<dyn Spillable>),
        )
    };
    // `b` offers its memory and never answers.
    let silent = b.signal();
    let hb = register(&q2, Arc::clone(&silent));
    let mut held = hb.reservation();
    held.try_grow(4 * Q).unwrap();
    silent.set_spillable_bytes(4 * Q);
    // `c` writes for most of the abort phase, and frees nothing.
    let hc = register(&q2, c.signal());
    let mut rows = hc.reservation();
    rows.try_grow(3 * Q).unwrap();
    let writing = hc.spilling();
    let ha = register(&q1, a.signal());
    let want = tokio::spawn({
        let (a, ha) = (Arc::clone(a), Arc::clone(&ha));
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    // The spill phase gives `b` its 2 s, then the round waits for the write.
    tokio::time::sleep(Duration::from_millis(31_500)).await;
    assert!(!want.is_finished());
    assert_eq!(root.stats().aborts, 0);
    drop(writing);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(root.stats().aborts, 1, "b was waited for again");
    // The aborted query releases after the first 30 s of the phase are over.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        !want.is_finished(),
        "the aborted query got no time to release"
    );
    drop((held, rows));
    want.await.unwrap().unwrap();
}

/// A victim that did not begin its spill within `spillWaitTimeout` because
/// its driver was in a write is asked again once that write has ended.
#[tokio::test(start_paused = true)]
async fn a_silent_victim_is_asked_again_after_its_own_write() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", None);
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let register = |signal: Arc<SpillSignal>| {
        ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "c",
            Some(signal as Arc<dyn Spillable>),
        )
    };
    let signal = b.signal();
    let hb = register(Arc::clone(&signal));
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    signal.set_spillable_bytes(3 * Q);
    let writing = hb.spilling();
    let ha = register(a.signal());
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    // The 2 s for `b` to begin are over; the round waits for its write.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!want.is_finished());
    let before = root.stats().spill_requests;
    drop(writing);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        root.stats().spill_requests > before,
        "b was not asked again"
    );
    assert!(!want.is_finished());
    drop(rows);
    want.await.unwrap().unwrap();
    assert_eq!(root.stats().aborts, 0);
}

/// A victim that answers its request after the round gave up on it, while
/// the round waits for another driver's write, is asked for the rest.
#[tokio::test(start_paused = true)]
async fn a_victim_that_answers_late_is_asked_for_the_rest() {
    let root = root(Some(8 * Q), Q);
    let q = root.child_pool("q", None);
    let owners = [(); 3].map(|()| SpillOwner::new());
    let [a, b, c] = &owners;
    let register = |signal: Arc<SpillSignal>| {
        ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "c",
            Some(signal as Arc<dyn Spillable>),
        )
    };
    let late = b.signal();
    let hb = register(Arc::clone(&late));
    let mut held = hb.reservation();
    held.try_grow(4 * Q).unwrap();
    late.set_spillable_bytes(4 * Q);
    // `c` writes, and frees nothing.
    let hc = register(c.signal());
    let mut rows = hc.reservation();
    rows.try_grow(3 * Q).unwrap();
    let writing = hc.spilling();
    let ha = register(a.signal());
    let want = tokio::spawn({
        let (a, ha) = (Arc::clone(a), Arc::clone(&ha));
        async move { a.reserve_for(&ha, 3 * Q, || async {}).await }
    });
    // The 2 s for `b` to begin are over; it frees a part only now.
    tokio::time::sleep(Duration::from_secs(5)).await;
    held.shrink(Q);
    late.set_spillable_bytes(3 * Q);
    late.complete(Q);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(writing);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(root.stats().aborts, 0, "the query was aborted");
    assert!(late.spill_requested().is_some(), "b was not asked again");
    held.shrink(Q);
    late.set_spillable_bytes(2 * Q);
    late.complete(Q);
    want.await.unwrap().unwrap();
    assert_eq!(root.stats().aborts, 0);
}

/// Queries that take the memory of each aborted one before the requester
/// does not make it wait longer than one `abortReleaseTimeout` from the
/// first abort.
#[tokio::test(start_paused = true)]
async fn successive_aborts_share_one_timeout() {
    let root = root(Some(4 * Q), Q);
    let q1 = root.child_pool("q1", None);
    let a = SpillOwner::new();
    let ha = ConsumerHandle::register(
        Arc::clone(&q1) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let fill = || {
        let q = root.child_pool("other", None);
        let h = ConsumerHandle::register(Arc::clone(&q) as Arc<dyn MemoryPool>, "b", None);
        let mut held = h.reservation();
        held.try_grow(4 * Q).unwrap();
        (q, h, held)
    };
    let mut other = fill();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    for aborts in 1..=2 {
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(root.stats().aborts, aborts);
        assert!(!want.is_finished() || aborts == 2);
        // Released and taken again before the round runs.
        drop(other);
        other = fill();
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(want.is_finished(), "each abort got a timeout of its own");
    let e = want.await.unwrap().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert_eq!(root.stats().aborts, 2);
}

/// Once the time for aborted queries to release is over, no other query is
/// aborted: the request would fail at once, without the memory.
#[tokio::test(start_paused = true)]
async fn no_query_is_aborted_after_the_time_to_release_is_over() {
    let root = root(Some(4 * Q), Q);
    let q1 = root.child_pool("q1", None);
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q1) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let fill = |signal: Option<Arc<SpillSignal>>| {
        let q = root.child_pool("other", None);
        let h = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "b",
            signal.map(|s| s as Arc<dyn Spillable>),
        );
        let mut held = h.reservation();
        held.try_grow(4 * Q).unwrap();
        (q, h, held)
    };
    let first = fill(None);
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert_eq!(root.stats().aborts, 1);
    // Another query takes the memory 1 s before the time is over. It offers
    // it and does not answer, so asking it takes 2 s.
    let silent = b.signal();
    silent.set_spillable_bytes(4 * Q);
    drop(first);
    let _second = fill(Some(Arc::clone(&silent)));
    let e = want.await.unwrap().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(silent.spill_requested().is_some(), "it was not asked");
    assert_eq!(root.stats().aborts, 1, "a query was aborted for nothing");
}

/// Offers memory on every second read only, so a round never finds it at the
/// moment it asks.
struct Flicker(std::sync::atomic::AtomicUsize);

impl Spillable for Flicker {
    fn spillable_bytes(&self) -> usize {
        let read = self.0.fetch_add(1, Ordering::SeqCst);
        assert!(read < 1_000, "the round spins");
        if read.is_multiple_of(2) { 0 } else { 3 * Q }
    }

    fn request_spill(&self, _target: usize) -> SpillTicket {
        SpillTicket::ready(0)
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }
}

/// A consumer whose memory is offered when the round looks and gone when it
/// asks does not keep the round going for ever.
#[tokio::test(start_paused = true)]
async fn a_victim_gone_each_time_it_is_asked_ends_the_round() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", None);
    let a = SpillOwner::new();
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let flicker = Arc::new(Flicker(std::sync::atomic::AtomicUsize::new(0)));
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(Arc::clone(&flicker) as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    let e = a.reserve_for(&ha, 2 * Q, || async {}).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(
        flicker.0.load(Ordering::SeqCst) > 2,
        "the round looked once more before it failed"
    );
}

/// A spill write that ends without freeing anything (it failed, the rows
/// stay) ends the wait at once: the request fails then, not at
/// `abortReleaseTimeout`.
#[tokio::test(start_paused = true)]
async fn a_spill_write_that_frees_nothing_fails_the_wait_at_once() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", Some(4 * Q));
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(b.signal() as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    let writing = hb.spilling();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!want.is_finished());
    drop(writing);
    let e = want.await.unwrap().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "waited {:?} after the write ended",
        started.elapsed()
    );
    drop(rows);
}

/// Another driver's consumer holds memory as a member of a query cohort
/// (its seat holding: a sort's merge budget, freed without help), nothing is
/// spillable: a request that needs those bytes waits for the member to free
/// them and go idle, instead of aborting the query.
#[tokio::test(start_paused = true)]
async fn a_round_waits_for_another_drivers_holding_cohort_member() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", None);
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(b.signal() as Arc<dyn Spillable>),
    );
    let mut seat = hb.join_cohort("merges").unwrap();
    seat.set(SeatState::Holding);
    let mut budget = hb.reservation();
    budget.try_grow(3 * Q).unwrap();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !want.is_finished(),
        "the request ended while b's cohort member held its budget"
    );
    // The merge ends: the budget goes, then the seat.
    budget.shrink(3 * Q);
    seat.set(SeatState::Idle);
    want.await.unwrap().unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(root.stats().aborts, 0);
}

/// A cohort member that goes idle still holding its memory (it was not the
/// member's to free) ends the wait at once: the request fails then, not at
/// `abortReleaseTimeout`.
#[tokio::test(start_paused = true)]
async fn a_cohort_member_that_frees_nothing_fails_the_wait_at_once() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", Some(4 * Q));
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(b.signal() as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    rows.try_grow(3 * Q).unwrap();
    let mut seat = hb.join_cohort("merges").unwrap();
    seat.set(SeatState::Holding);
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!want.is_finished());
    seat.set(SeatState::Idle);
    let e = want.await.unwrap().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "waited {:?} after the member went idle",
        started.elapsed()
    );
    drop(rows);
}

/// Holding cohort members a round must not wait for end it at once (the
/// request fails or aborts as without them, never at `abortReleaseTimeout`):
/// one of the requester's own driver (which pulls it), one of a consumer
/// registered without a driver, any for a requester without one, and one of
/// another query.
#[tokio::test(start_paused = true)]
async fn holding_members_a_round_cannot_wait_for_end_it_at_once() {
    /// Asks `bytes` for `h` through `owner` (or straight from the pool
    /// without one) and returns the error class and the time it took.
    async fn ask(
        owner: Option<&Arc<SpillOwner>>,
        h: &Arc<ConsumerHandle>,
    ) -> (ErrorClass, Duration) {
        let started = tokio::time::Instant::now();
        let e = match owner {
            Some(o) => o.reserve_for(h, 2 * Q, || async {}).await.unwrap_err(),
            None => h.reservation().grow(2 * Q).await.unwrap_err(),
        };
        (e.error_class(), started.elapsed())
    }
    let register = |q: &Arc<TreePool>, owner: Option<&Arc<SpillOwner>>| {
        ConsumerHandle::register(
            Arc::clone(q) as Arc<dyn MemoryPool>,
            "c",
            owner.map(|o| o.signal() as Arc<dyn Spillable>),
        )
    };
    let fast = Duration::from_secs(1);
    // (holder's owner is the requester's, holder has an owner, requester
    // has an owner)
    for (same, holder_owned, requester_owned) in [
        (true, true, true),
        (false, false, true),
        (false, true, false),
    ] {
        let root = root(Some(4 * Q), Q);
        let q = root.child_pool("q", Some(4 * Q));
        let (a, b) = (SpillOwner::new(), SpillOwner::new());
        let holder_owner = if same { &a } else { &b };
        let hb = register(&q, holder_owned.then_some(holder_owner));
        let mut seat = hb.join_cohort("merges").unwrap();
        seat.set(SeatState::Holding);
        let mut held = hb.reservation();
        held.try_grow(3 * Q).unwrap();
        let ha = register(&q, requester_owned.then_some(&a));
        let (class, took) = ask(requester_owned.then_some(&a), &ha).await;
        assert_eq!(class, ErrorClass::UnableToAcquireMemory);
        assert!(
            took < fast,
            "same={same} holder_owned={holder_owned} requester_owned={requester_owned}: waited {took:?}"
        );
        drop((held, seat));
    }
    // Another query's member: the round aborts that query (the furthest
    // above its share) instead of waiting for it.
    let root = root(Some(4 * Q), Q);
    let (q1, q2) = (root.child_pool("q1", None), root.child_pool("q2", None));
    let (a, b) = (SpillOwner::new(), SpillOwner::new());
    let hb = register(&q2, Some(&b));
    let mut seat = hb.join_cohort("merges").unwrap();
    seat.set(SeatState::Holding);
    let mut held = hb.reservation();
    held.try_grow(3 * Q).unwrap();
    let ha = register(&q1, Some(&a));
    let started = tokio::time::Instant::now();
    let granted = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    // The abort waits for the aborted query's release.
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        root.stats().aborts,
        1,
        "another query's member was waited for"
    );
    drop(held);
    granted.await.unwrap().unwrap();
    assert!(started.elapsed() < fast);
    drop(seat);
}

/// Two drivers, each with a holding cohort member, both ask for memory only
/// the other's member would free: neither waits for the other (each one's
/// driver waits in a round), so the requests end at once instead of at
/// `abortReleaseTimeout`.
#[tokio::test(start_paused = true)]
async fn two_holding_drivers_asking_do_not_wait_for_each_other() {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", Some(4 * Q));
    let owners = [SpillOwner::new(), SpillOwner::new()];
    let mut kept = Vec::new();
    let mut asks = Vec::new();
    for o in &owners {
        let member = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "member",
            Some(o.signal() as Arc<dyn Spillable>),
        );
        let mut seat = member.join_cohort("merges").unwrap();
        seat.set(SeatState::Holding);
        let mut held = member.reservation();
        held.try_grow(2 * Q).unwrap();
        kept.push((held, seat, member));
        let asker = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "asker",
            Some(o.signal() as Arc<dyn Spillable>),
        );
        let o = Arc::clone(o);
        asks.push(tokio::spawn(async move {
            o.reserve_for(&asker, Q, || async {}).await
        }));
    }
    let started = tokio::time::Instant::now();
    // The first refusal aborts the shared query, so the other ask may see
    // that abort instead of its own refusal; both fail without waiting.
    for ask in asks {
        let class = ask.await.unwrap().unwrap_err().error_class();
        assert!(
            matches!(
                class,
                ErrorClass::UnableToAcquireMemory | ErrorClass::KrishivQueryAbortedOutOfMemory
            ),
            "{class:?}"
        );
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "waited {:?}",
        started.elapsed()
    );
    drop(kept);
}

/// A holding member whose driver waits in a round of a sibling pool (one
/// outside the requester's binding pool) is not waited for: that driver
/// cannot free it while it waits, so the request fails at once instead of
/// at `abortReleaseTimeout`.
#[tokio::test(start_paused = true)]
async fn a_member_whose_driver_waits_in_a_sibling_pool_is_not_waited_for() {
    let root = root(Some(16 * Q), Q);
    let q = root.child_pool("q", None);
    let (s1, s2) = (
        q.child_pool("s1", Some(4 * Q)),
        q.child_pool("s2", Some(2 * Q)),
    );
    let (a, b, c) = (SpillOwner::new(), SpillOwner::new(), SpillOwner::new());
    let register = |pool: &Arc<TreePool>, owner: &Arc<SpillOwner>| {
        ConsumerHandle::register(
            Arc::clone(pool) as Arc<dyn MemoryPool>,
            "c",
            Some(owner.signal() as Arc<dyn Spillable>),
        )
    };
    // In s2, c's member holds; b's request there waits for it.
    let hc = register(&s2, &c);
    let mut c_seat = hc.join_cohort("merges").unwrap();
    c_seat.set(SeatState::Holding);
    let mut c_held = hc.reservation();
    c_held.try_grow(Q).unwrap();
    let hb2 = register(&s2, &b);
    let b_waits = tokio::spawn({
        let (b, hb2) = (Arc::clone(&b), Arc::clone(&hb2));
        async move { b.reserve_for(&hb2, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !b_waits.is_finished(),
        "b's request should wait for c's member"
    );
    // In s1, b's member holds what a's request needs.
    let hb = register(&s1, &b);
    let mut b_seat = hb.join_cohort("merges").unwrap();
    b_seat.set(SeatState::Holding);
    let mut b_held = hb.reservation();
    b_held.try_grow(3 * Q).unwrap();
    let ha = register(&s1, &a);
    let started = tokio::time::Instant::now();
    let e = a.reserve_for(&ha, 2 * Q, || async {}).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "waited {:?} for a member whose driver waits",
        started.elapsed()
    );
    drop((b_held, b_seat));
    c_held.shrink(Q);
    c_seat.set(SeatState::Idle);
    b_waits.await.unwrap().unwrap();
}

/// A finished output whose memory is unspillable until its finalize ends
/// (a hash join build making its tables), then frees what it is asked.
struct Finishing {
    ready: AtomicBool,
    held: std::sync::Mutex<Option<Reservation>>,
}

impl Finishing {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Reservation>> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Spillable for Finishing {
    fn spillable_bytes(&self) -> usize {
        if !self.ready.load(Ordering::Acquire) {
            return 0;
        }
        self.lock().as_ref().map_or(0, Reservation::size)
    }

    fn request_spill(&self, target: usize) -> SpillTicket {
        let mut held = self.lock();
        let freed = match held.as_mut() {
            Some(r) if self.ready.load(Ordering::Acquire) => {
                let n = target.min(r.size());
                r.shrink(n);
                n
            }
            _ => 0,
        };
        SpillTicket::ready(freed)
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }

    fn idle(&self) -> bool {
        true
    }
}

/// The root pool, the requester `a` (handle and owner), and `b`'s output and handle.
type FinishingCase = (
    Arc<TreePool>,
    Arc<ConsumerHandle>,
    Arc<SpillOwner>,
    Arc<Finishing>,
    Arc<ConsumerHandle>,
);

/// A 4-quantum query pool where `b` holds 3 quanta of a finished output
/// that is not spillable yet; `a` is the requester.
fn finishing_case() -> FinishingCase {
    let root = root(Some(4 * Q), Q);
    let q = root.child_pool("q", Some(4 * Q));
    let a = SpillOwner::new();
    let ha = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "a",
        Some(a.signal() as Arc<dyn Spillable>),
    );
    let out = Arc::new(Finishing {
        ready: AtomicBool::new(false),
        held: std::sync::Mutex::new(None),
    });
    let hb = ConsumerHandle::register(
        Arc::clone(&q) as Arc<dyn MemoryPool>,
        "b",
        Some(Arc::clone(&out) as Arc<dyn Spillable>),
    );
    let mut rows = hb.reservation();
    assert!(rows.try_grow(3 * Q).is_ok());
    *out.lock() = Some(rows);
    (root, ha, a, out, hb)
}

/// Another driver's breaker is in its finalize (its memory unspillable until
/// it ends, then an idle finished output): a request that needs those bytes
/// waits for the finalize, then has the output spill, instead of failing
/// while nothing is spillable (the `HashJoinBuild` refusal of
/// `profile_json_tpch::spilling_profile_validates_and_matches_its_text`).
#[tokio::test(start_paused = true)]
async fn a_round_waits_for_another_consumers_finalize_then_spills_it() {
    let (root, ha, a, out, hb) = finishing_case();
    let finishing = hb.finishing();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !want.is_finished(),
        "the request failed while b's finalize was in progress"
    );
    // The finalize ends: the memory is spillable first, then the guard goes.
    out.ready.store(true, Ordering::Release);
    drop(finishing);
    want.await.unwrap().unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    // The output spilled the shortfall only (one quantum was free).
    assert_eq!(out.lock().as_ref().map_or(0, Reservation::size), 2 * Q);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(root.stats().aborts, 0);
}

/// A finalize that ends with its memory still unspillable (no idle output)
/// ends the wait at once: the request fails then, not at
/// `abortReleaseTimeout`.
#[tokio::test(start_paused = true)]
async fn a_finalize_that_leaves_nothing_spillable_fails_the_wait_at_once() {
    let (_root, ha, a, out, hb) = finishing_case();
    let finishing = hb.finishing();
    let started = tokio::time::Instant::now();
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(!want.is_finished());
    drop(finishing);
    let e = want.await.unwrap().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "waited {:?} after the finalize ended",
        started.elapsed()
    );
    drop(out.lock().take());
}

/// Rows about to be released move from one consumer to another, both marked
/// as finishing (the nested-loop join's `finalize` takes its ended drivers'
/// rows over): a round that plans between the two halves of the transfer
/// waits for the finalize. It must not find both consumers empty and a full
/// pool, and fail the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_in_the_middle_of_a_transfer_sees_the_rows_that_move() {
    let (root, ha, a, out, hb) = finishing_case();
    let hc = ConsumerHandle::register(Arc::clone(hb.pool()), "c", None);
    let mut rows = out.lock().take().unwrap();
    let (from, to) = (hb.finishing(), hc.finishing());
    let (sent, request) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    let shared = Arc::clone(&root.node().shared);
    *sync::lock(&root.node().shared.probe.halfway) = Some(Box::new(move || {
        let request = runtime.spawn(async move {
            let granted = a.reserve_for(&ha, 2 * Q, || async {}).await;
            (ha, granted)
        });
        // The round either plans from what it sees now, and fails, or is
        // held up until the transfer ends.
        while !request.is_finished() && shared.probe.blocked.load(Ordering::SeqCst) == 0 {
            std::thread::yield_now();
        }
        sent.send(request).unwrap();
    }));
    rows.transfer_to(&hc).unwrap();
    let request = request.recv().unwrap();
    drop(from);
    // The finalize ends: its rows are written and released.
    drop(rows);
    drop(to);
    let (ha, granted) = request.await.unwrap();
    granted.unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    assert_eq!(root.stats().aborts, 0);
}

/// A consumer goes from its finalize to the spill write of its rows and back
/// (the second guard taken before the first one goes) after every read of
/// what it is marked as doing: a round that reads the finalize and the write
/// at two moments finds neither, and fails the request. The round reads them
/// at one, and waits.
#[tokio::test(start_paused = true)]
async fn a_round_sees_a_finalize_that_becomes_a_spill_write_while_it_plans() {
    /// Enough for every plan up to the first wait, at several reads each.
    const SWITCHES: usize = 40;
    let (root, ha, a, out, hb) = finishing_case();
    let guard: Arc<sync::Mutex<Option<Box<dyn std::any::Any + Send>>>> =
        Arc::new(sync::Mutex::new(Some(Box::new(hb.finishing()))));
    let switches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    hb.grant_credit().after_read(Some(Box::new({
        let (hb, guard, switches) = (
            Arc::downgrade(&hb),
            Arc::clone(&guard),
            Arc::clone(&switches),
        );
        move || {
            let Some(hb) = hb.upgrade() else { return };
            let n = switches.load(Ordering::SeqCst);
            if n == SWITCHES {
                return;
            }
            switches.store(n + 1, Ordering::SeqCst);
            let next: Box<dyn std::any::Any + Send> = if n.is_multiple_of(2) {
                Box::new(hb.spilling())
            } else {
                Box::new(hb.finishing())
            };
            // The next guard is held before the last one goes.
            drop(sync::lock(&guard).replace(next));
        }
    })));
    let want = tokio::spawn({
        let ha = Arc::clone(&ha);
        async move { a.reserve_for(&ha, 2 * Q, || async {}).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        !want.is_finished(),
        "the request failed while b's rows were about to be released"
    );
    assert_eq!(switches.load(Ordering::SeqCst), SWITCHES);
    hb.grant_credit().after_read(None);
    // The rows are written and released.
    drop(out.lock().take());
    drop(sync::lock(&guard).take());
    want.await.unwrap().unwrap();
    assert_eq!(ha.credit(), 2 * Q);
    assert_eq!(root.stats().aborts, 0);
}

/// What a `SpillOnly` request waits for: another driver's spill write, or
/// its holding cohort member.
#[derive(Clone, Copy, Debug)]
enum Awaited {
    Write,
    Member,
}

/// Makes `h` hold `3 * Q` while `what` is in progress; the guard ends it
/// (none if the pool refused the bytes or has no cohorts).
fn hold(
    h: &Arc<ConsumerHandle>,
    what: Awaited,
) -> Option<(Reservation, Box<dyn std::any::Any + Send>)> {
    let mut held = h.reservation();
    held.try_grow(3 * Q).ok()?;
    let guard: Box<dyn std::any::Any + Send> = match what {
        Awaited::Write => Box::new(h.spilling()),
        Awaited::Member => {
            let mut seat = h.join_cohort("merges")?;
            seat.set(SeatState::Holding);
            Box::new(seat)
        }
    };
    Some((held, guard))
}

/// A request made without abort (`reserve_for_without_abort`, the sort's
/// intermediate merge) whose binding is outside its query group (the
/// root's limit, the query has none) waits for another driver's spill
/// write or holding cohort member like a plain request, and succeeds once
/// it frees the memory; no query is aborted.
#[tokio::test(start_paused = true)]
async fn a_request_without_abort_waits_for_a_write_or_a_holding_member() {
    for what in [Awaited::Write, Awaited::Member] {
        let root = root(Some(4 * Q), Q);
        let q = root.child_pool("q", None);
        let (a, b) = (SpillOwner::new(), SpillOwner::new());
        let ha = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "a",
            Some(a.signal() as Arc<dyn Spillable>),
        );
        let hb = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "b",
            Some(b.signal() as Arc<dyn Spillable>),
        );
        let (mut held, guard) = hold(&hb, what).unwrap();
        let started = tokio::time::Instant::now();
        let want = tokio::spawn({
            let ha = Arc::clone(&ha);
            async move { a.reserve_for_without_abort(&ha, 2 * Q, || async {}).await }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!want.is_finished(), "{what:?}: the request did not wait");
        held.shrink(3 * Q);
        drop(guard);
        want.await.unwrap().unwrap();
        assert_eq!(ha.credit(), 2 * Q, "{what:?}");
        assert!(started.elapsed() < Duration::from_secs(1), "{what:?}");
        assert_eq!(root.stats().aborts, 0, "{what:?}");
    }
}

/// The same request fails at once, with no query aborted, when the write
/// ends or the member goes idle without freeing anything: where a plain
/// request with its binding outside the group would abort a query, the
/// `SpillOnly` exit refuses instead.
#[tokio::test(start_paused = true)]
async fn a_request_without_abort_fails_at_once_when_the_awaited_frees_nothing() {
    for what in [Awaited::Write, Awaited::Member] {
        let root = root(Some(4 * Q), Q);
        let q = root.child_pool("q", None);
        let (a, b) = (SpillOwner::new(), SpillOwner::new());
        let ha = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "a",
            Some(a.signal() as Arc<dyn Spillable>),
        );
        let hb = ConsumerHandle::register(
            Arc::clone(&q) as Arc<dyn MemoryPool>,
            "b",
            Some(b.signal() as Arc<dyn Spillable>),
        );
        let (held, guard) = hold(&hb, what).unwrap();
        let started = tokio::time::Instant::now();
        let want = tokio::spawn({
            let ha = Arc::clone(&ha);
            async move { a.reserve_for_without_abort(&ha, 2 * Q, || async {}).await }
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!want.is_finished(), "{what:?}: the request did not wait");
        drop(guard);
        let e = want.await.unwrap().unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnableToAcquireMemory,
            "{what:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{what:?}: waited {:?} after it ended",
            started.elapsed()
        );
        assert_eq!(root.stats().aborts, 0, "{what:?}: a query was aborted");
        drop(held);
    }
}
