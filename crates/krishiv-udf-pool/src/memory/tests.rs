// SPDX-License-Identifier: Apache-2.0
//! The accounts without an interpreter: the memory read is this test process's own, and the process a refusal
//! kills is a `sleep`.

use std::process::{Child, Command};

use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, TreePool};

use super::*;

const MIB: usize = 1 << 20;

/// What the test harness itself may allocate or free between two readings.
const SLACK: usize = 16 * MIB;

fn root(limit: usize) -> Arc<TreePool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_wait_timeout: Duration::from_millis(200),
        abort_release_timeout: Duration::from_millis(200),
        spill_scratch_reserve: 0,
        resident_guard: false,
    })
}

/// A process to kill, and its pidfd.
fn victim() -> (Child, Arc<OwnedFd>) {
    let child = Command::new("sleep").arg("600").spawn().expect("sleep");
    let pid = rustix::process::Pid::from_child(&child);
    let fd = rustix::process::pidfd_open(pid, rustix::process::PidfdFlags::empty()).expect("pidfd");
    (child, Arc::new(fd))
}

fn own_pid() -> i32 {
    i32::try_from(std::process::id()).expect("pid")
}

/// `bytes` of written, so resident, memory.
fn touched(bytes: usize) -> Vec<u8> {
    vec![1; bytes]
}

fn waker() -> Waker {
    Waker::from(Arc::new(Unpark(std::thread::current())))
}

#[test]
fn a_status_text_gives_anonymous_and_swapped_bytes() {
    let status = "Name:\tpython\nVmRSS:\t  900 kB\nRssAnon:\t     512 kB\nRssFile:\t 388 kB\nVmSwap:\t  8 kB\n";
    assert_eq!(anonymous_bytes(status), Some(520 * 1024));
    // A kernel without swap has no such line; a zombie has no memory lines at all.
    assert_eq!(anonymous_bytes("RssAnon:\t4 kB\n"), Some(4096));
    assert_eq!(anonymous_bytes("Name:\tpython\nState:\tZ (zombie)\n"), None);
}

#[test]
fn a_process_that_is_gone_has_no_reading() {
    let (mut child, _) = victim();
    let pid = i32::try_from(child.id()).expect("pid");
    assert!(resident_bytes(pid, true).is_some());
    child.kill().expect("kill");
    child.wait().expect("wait");
    assert_eq!(resident_bytes(pid, true), None);
}

#[test]
fn descendants_are_counted_only_when_asked_for() {
    let (mut child, _) = victim();
    let pid = i32::try_from(child.id()).expect("pid");
    assert!(children(own_pid()).contains(&pid));
    let own = resident_bytes(own_pid(), false).expect("own");
    let below = resident_bytes(pid, false).expect("child");
    let all = resident_bytes(own_pid(), true).expect("all");
    assert!(below > 0);
    assert!(all + SLACK >= own + below, "{all} {own} {below}");
    child.kill().expect("kill");
    child.wait().expect("wait");
}

#[test]
fn a_lease_follows_the_worker_and_gives_its_bytes_back() {
    let (mut child, fd) = victim();
    let root = root(8 << 30);
    let query = root.child("q", None);
    let memory = Memory::new(false);
    let meter = memory
        .lease(own_pid(), fd, Some(&query), &mut None, &mut None)
        .expect("lease");
    let start = query.reserved();
    assert!(start > 0, "the bytes held before the call are charged");

    let block = touched(128 * MIB);
    memory.read(&waker());
    let grown = query.reserved();
    assert!(grown + SLACK >= start + 128 * MIB, "{start} {grown}");
    assert_eq!(memory.resident(), grown);

    drop(block);
    meter.settle().expect("settles");
    assert!(query.reserved() + 100 * MIB <= grown, "{grown}");

    memory.end(&meter);
    drop(meter);
    assert_eq!(query.reserved(), 0);
    assert_eq!(memory.resident(), 0);
    child.kill().expect("the worker is still alive");
    child.wait().expect("wait");
}

#[test]
fn an_unbilled_lease_is_read_but_charged_to_nobody() {
    let (mut child, fd) = victim();
    let memory = Memory::new(false);
    let meter = memory
        .lease(own_pid(), fd, None, &mut None, &mut None)
        .expect("lease");
    memory.read(&waker());
    meter.settle().expect("settles");
    assert!(meter.charge().is_none());
    assert!(memory.resident() > 0);
    child.kill().expect("alive");
    child.wait().expect("wait");
}

/// Leases this process in a query with room for 64 MiB more than it holds, then outgrows that.
fn outgrown() -> (Child, Memory, Arc<Meter>, Vec<u8>) {
    let (child, fd) = victim();
    let now = resident_bytes(own_pid(), false).expect("own");
    let query = root(8 << 30).child("q", Some(now + 64 * MIB));
    let memory = Memory::new(false);
    let meter = memory
        .lease(own_pid(), fd, Some(&query), &mut None, &mut None)
        .expect("lease");
    (child, memory, meter, touched(160 * MIB))
}

/// The reservation of a refused worker, which is given back with its account only.
fn kept(meter: &Meter) -> usize {
    match &*lock(&meter.holding) {
        Holding::Refused(_, held) => held.size(),
        _ => 0,
    }
}

fn assert_refused(e: &KrishivError) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivPythonWorkerMemory,
        "{e}"
    );
}

#[test]
fn growth_the_query_has_no_room_for_kills_the_worker_when_the_call_ends() {
    let (mut child, memory, meter, block) = outgrown();
    assert_refused(&meter.settle().expect_err("no room"));
    assert!(!child.wait().expect("wait").success(), "killed");
    // The reason stays for a call that only sees its worker die.
    assert_refused(&meter.refused().expect("kept"));
    assert_refused(&meter.settle().expect_err("kept"));
    assert!(kept(&meter) > 0, "charged until the worker is reaped");
    memory.end(&meter);
    drop(block);
}

#[test]
fn growth_the_query_has_no_room_for_kills_the_worker_during_the_call() {
    let (mut child, memory, meter, block) = outgrown();
    let waker = waker();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while meter.refused().is_none() && std::time::Instant::now() < deadline {
        std::thread::park_timeout(memory.read(&waker));
    }
    assert_refused(&meter.refused().expect("refused"));
    assert!(kept(&meter) > 0, "charged until the worker is reaped");
    assert!(!child.wait().expect("wait").success(), "killed");
    drop(block);
}

#[test]
fn a_reading_after_the_lease_ended_leaves_the_worker_alone() {
    let (mut child, memory, meter, block) = outgrown();
    memory.end(&meter);
    // The thread took its list of meters before the lease ended.
    meter.tick(&waker());
    assert!(meter.refused().is_none());
    assert!(child.try_wait().expect("wait").is_none(), "still alive");
    child.kill().expect("kill");
    child.wait().expect("wait");
    drop(block);
}

#[test]
fn a_copy_the_query_has_no_room_for_fails_without_a_worker() {
    let query = root(8 << 30).child("q", Some(MIB));
    let charge = ConsumerHandle::register(Arc::clone(&query), "python-worker", None);
    assert!(
        reserve(None, usize::MAX)
            .expect("nobody to charge")
            .is_none()
    );
    let held = reserve(Some(&charge), MIB / 2).expect("fits");
    assert_eq!(query.reserved(), MIB / 2);
    reserve(Some(&charge), MIB).expect_err("does not fit");
    drop(held);
    assert_eq!(query.reserved(), 0);
}

#[test]
fn idle_bytes_are_the_process_pools_until_dropped() {
    let (mut child, fd) = victim();
    let now = resident_bytes(own_pid(), false).expect("own");
    // Room for one idle worker of this size, not for two.
    let root = root(now + now / 2 + SLACK);
    let memory = Memory::new(false);
    memory
        .thread
        .set(std::thread::current())
        .expect("not started");
    memory.attach(Arc::clone(&root) as Arc<dyn MemoryPool>);
    let meter = memory
        .lease(own_pid(), fd, None, &mut None, &mut None)
        .expect("lease");
    // Large enough that two do not fit, whatever the harness holds.
    let bytes = now + SLACK;
    meter.resident.store(bytes, Ordering::Relaxed);
    memory.end(&meter);

    let idle = memory.idle(&meter).expect("one fits");
    assert_eq!(idle.bytes(), bytes);
    assert_eq!(root.reserved(), bytes);
    assert_eq!(memory.resident(), bytes);
    assert!(memory.idle(&meter).is_none(), "a second does not");
    assert_eq!(memory.resident(), bytes, "and is not counted");

    drop(idle);
    assert_eq!(memory.resident(), 0);
    // What the refused second one had reserved stays with its account.
    drop(meter);
    assert_eq!(root.reserved(), 0);
    child.kill().expect("kill");
    child.wait().expect("wait");
}

/// A process pool of 96 MiB without rounding, and worker accounts attached to it.
fn tight() -> (Arc<TreePool>, Memory) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(96 * MIB),
        quantum: 1,
        spill_wait_timeout: Duration::from_millis(200),
        abort_release_timeout: Duration::from_millis(200),
        spill_scratch_reserve: 0,
        resident_guard: false,
    });
    let memory = Memory::new(false);
    memory
        .thread
        .set(std::thread::current())
        .expect("not started");
    memory.attach(Arc::clone(&root) as Arc<dyn MemoryPool>);
    (root, memory)
}

/// The account of `child` as a worker of `query` that holds 64 MiB, whatever it really holds.
fn leased(
    memory: &Memory,
    child: &Child,
    fd: Arc<OwnedFd>,
    query: &Arc<dyn MemoryPool>,
) -> Arc<Meter> {
    let pid = i32::try_from(child.id()).expect("pid");
    let meter = memory
        .lease(pid, fd, Some(query), &mut None, &mut None)
        .expect("lease");
    let mut held = meter.charge().expect("billed").reservation();
    held.try_grow(64 * MIB).expect("fits");
    *lock(&meter.holding) = Holding::Covered(held);
    meter.resident.store(64 * MIB, Ordering::Relaxed);
    memory.end(&meter);
    meter
}

/// The query's pool is under the process's: a worker that takes more than half of it still goes from the one account
/// to the other and back, with room for one step only.
#[test]
fn a_worker_changes_its_account_without_room_for_it_twice() {
    let (mut child, fd) = victim();
    let (root, memory) = tight();
    let query = root.child("q", None);
    let meter = leased(&memory, &child, fd, &query);
    let others = ConsumerHandle::register(root.child("others", None), "sort", None);
    let mut others = others.reservation();
    others.try_grow(32 * MIB - STEP).expect("fits");

    let idle = memory.idle(&meter).expect("one step is free");
    assert_eq!(idle.bytes(), 64 * MIB);
    assert_eq!(query.reserved(), 0);
    assert_eq!(root.reserved(), 96 * MIB - STEP, "charged once");

    let charge = ConsumerHandle::register(Arc::clone(&query), "python-worker", None);
    let mut held = charge.reservation();
    let mut idle = Some(idle);
    take_over(&mut held, 64 * MIB, &mut idle).expect("one step is free");
    assert!(idle.is_none());
    assert_eq!(query.reserved(), 64 * MIB);
    assert_eq!(root.reserved(), 96 * MIB - STEP, "charged once");
    assert_eq!(memory.resident(), 0, "no longer counted as idle");
    assert!(child.try_wait().expect("wait").is_none(), "still alive");
    child.kill().expect("kill");
    child.wait().expect("wait");
}

/// A query that has room for a part of the worker only: until the worker is stopped, the two accounts cover it.
#[test]
fn a_refused_worker_stays_charged_in_full() {
    let (mut child, fd) = victim();
    let (root, memory) = tight();
    let meter = leased(&memory, &child, fd, &root.child("first", None));
    let mut idle = Some(memory.idle(&meter).expect("fits"));

    let small = root.child("small", Some(16 * MIB));
    let charge = ConsumerHandle::register(Arc::clone(&small), "python-worker", None);
    let mut held = charge.reservation();
    take_over(&mut held, 64 * MIB, &mut idle).expect_err("too large for this query");
    let left = idle.as_ref().expect("the rest is still idle").bytes();
    assert!(held.size() > 0, "a part moved");
    assert_eq!(held.size() + left, 64 * MIB);
    assert_eq!(root.reserved(), 64 * MIB);
    drop((held, idle));
    assert_eq!(root.reserved(), 0);
    child.kill().expect("kill");
    child.wait().expect("wait");
}

/// Without room for a step, a worker that would become idle is killed before its bytes go back to the query's pool.
#[test]
fn a_worker_without_room_to_be_idle_is_killed() {
    let (mut child, fd) = victim();
    let (root, memory) = tight();
    let query = root.child("q", None);
    let meter = leased(&memory, &child, fd, &query);
    let others = ConsumerHandle::register(root.child("others", None), "sort", None);
    let mut others = others.reservation();
    others.try_grow(32 * MIB).expect("fits");

    assert!(memory.idle(&meter).is_none());
    assert_eq!(
        query.reserved(),
        64 * MIB,
        "the query's until the worker is gone"
    );
    assert!(!child.wait().expect("wait").success(), "killed");
    drop(meter);
    assert_eq!(query.reserved(), 0);
}

/// The process runs out of room after a part of the worker went to the idle account: both parts stay charged until the
/// account is dropped, which its lease does once the killed worker is reaped.
#[test]
fn a_worker_refused_halfway_to_idle_stays_charged_until_it_is_reaped() {
    let (mut child, fd) = victim();
    let (root, memory) = tight();
    let query = root.child("q", None);
    let meter = leased(&memory, &child, fd, &query);
    // The query covers a quarter of the worker, and 8 MiB are free: 24 of its 64 MiB can move.
    if let Holding::Covered(held) = &mut *lock(&meter.holding) {
        held.shrink(48 * MIB);
    }
    let others = ConsumerHandle::register(root.child("others", None), "sort", None);
    let mut others = others.reservation();
    others.try_grow(72 * MIB).expect("fits");

    assert!(memory.idle(&meter).is_none());
    assert_eq!(query.reserved(), 0, "moved");
    assert_eq!(root.reserved(), 96 * MIB, "nothing is free for others yet");
    assert_eq!(memory.resident(), 0, "not counted as idle");
    assert!(!child.wait().expect("wait").success(), "killed");
    drop(meter);
    assert_eq!(root.reserved(), 72 * MIB);
}

/// A query without room for the whole worker: what it had reserved is the caller's to keep until the worker is reaped.
#[test]
fn a_lease_refused_halfway_leaves_its_part_to_the_caller() {
    let (mut child, fd) = victim();
    let block = touched(64 * MIB);
    let query = root(8 << 30).child("q", Some(16 * MIB));
    let mut part = None;
    let refused = Memory::new(false).lease(own_pid(), fd, Some(&query), &mut None, &mut part);
    assert_refused(&refused.err().expect("too large for this query"));
    assert!(!child.wait().expect("wait").success(), "killed");
    let part = part.expect("the part it had room for");
    assert!(part.size() > 0);
    assert!(query.reserved() >= part.size(), "still charged");
    drop(part);
    assert_eq!(query.reserved(), 0);
    drop(block);
}

/// A query that needs the room of an idle worker asks for it, and gets it once the worker is stopped.
#[test]
fn a_query_asks_the_idle_workers_for_room() {
    let (mut child, fd) = victim();
    let bytes = 64 * MIB;
    let root = TreePool::new(&MemoryConfig {
        limit: Some(bytes + bytes / 2),
        quantum: 1,
        spill_wait_timeout: Duration::from_secs(60),
        abort_release_timeout: Duration::from_millis(200),
        spill_scratch_reserve: 0,
        resident_guard: false,
    });
    let memory = Memory::new(false);
    memory
        .thread
        .set(std::thread::current())
        .expect("not started");
    memory.attach(Arc::clone(&root) as Arc<dyn MemoryPool>);
    let meter = memory
        .lease(own_pid(), fd, None, &mut None, &mut None)
        .expect("lease");
    meter.resident.store(bytes, Ordering::Relaxed);
    memory.end(&meter);
    let idle = memory.idle(&meter).expect("fits");

    let query = root.child("q", None);
    let asking = std::thread::spawn(move || {
        let charge = ConsumerHandle::register(query, "sort", None);
        let mut held = charge.reservation();
        block_on(held.grow_without_abort(bytes)).map(|()| held.size())
    });
    let signal = &memory.idle.get().expect("attached").signal;
    // The pool's thread, which this test stands in for.
    let service = loop {
        if let Some(service) = signal.begin() {
            break service;
        }
        assert!(!asking.is_finished(), "the query never asked");
        std::thread::park_timeout(Duration::from_millis(10));
    };
    assert!(service.target() > 0);
    drop(idle);
    service.complete(bytes);
    assert_eq!(asking.join().expect("thread").expect("room"), bytes);
    child.kill().expect("kill");
    child.wait().expect("wait");
}
