// SPDX-License-Identifier: Apache-2.0
//! 0.4 S8 §3, items 1 and 2, under crashes: a host that keeps wide keys (`krishiv_state::wide`)
//! over SlateDb is killed before and after each step of an epoch's barriers, and at every
//! simulated millisecond of a commit, then restarts from a retained epoch. After every restore,
//! and at the end from every retained epoch, the keys equal a plain model of the same operations.
//! Each case runs twice: with the epoch's writes in memory, and with spill runs on local disk
//! (`OverlaySpill`), one after every barrier; a killed host leaves none of their files.
//!
//! Only the object store and [`Observer`] outlive a crash. `Observer` stands in for the epoch
//! manifest: an epoch counts as committed once its snapshot is recorded there.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path as FsPath;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use krishiv_memory::{
    MemoryConfig, MemoryPool as _, Reservation, SpillConfig, SpillManager, TreePool,
};
use krishiv_state::wide::encode::{sort_bytes, sort_i64};
use krishiv_state::wide::{OverlaySpill, Row, RowValue, WideKeyLimits, WideKeyState};
use krishiv_state::{
    KeyGroup, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle, StateNamespace,
    StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};

/// Epochs each run commits.
const EPOCHS: u64 = 7;
/// The first two are lists (`append`, evicted by time), the others maps (`upsert`).
const KEYS: [&[u8]; 4] = [b"list-a", b"list-b", b"map-a", b"map-b"];
/// Sorts longer than this are cut in the row key, so their rows need a sequence number.
const SORT_CUT: usize = 256;

fn g0() -> KeyGroup {
    KeyGroup::new(0).unwrap()
}

/// Limits small enough that keys move between the inline and rows forms.
fn limits() -> WideKeyLimits {
    WideKeyLimits {
        inline_bytes: 200,
        back_inline_bytes: 60,
        report_bytes: 400,
        report_rows: 12,
    }
}

// ---------------------------------------------------------------------------------------------
// The workload: a pure function of the seed and the epoch, so a replayed epoch is the same epoch.

#[derive(Debug, Clone)]
enum Op {
    /// `append` to a list key, `upsert` into a map key.
    Put(usize, Vec<u8>, Bytes),
    /// Delete the n-th row (modulo the row count).
    Delete(usize, usize),
    /// Mark the n-th row matched.
    Match(usize, usize),
    Evict(usize, Vec<u8>),
    Clear(usize),
}

/// `SplitMix64`.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap()
    }
}

/// Half of the map sorts are 300 bytes and differ only in the last one.
fn map_sort(n: u8) -> Vec<u8> {
    if n.is_multiple_of(2) {
        sort_bytes(&[n])
    } else {
        let mut raw = vec![b'x'; 299];
        raw.push(n);
        sort_bytes(&raw)
    }
}

/// The epoch's operations, one list per barrier. The first two lists end with evictions, so two
/// barriers in a row evict with writes between them.
fn ops(seed: u64, epoch: u64) -> [Vec<Op>; 3] {
    let mut rng = Rng(seed.wrapping_mul(1_000_003).wrapping_add(epoch));
    let start = i64::try_from(epoch).unwrap() * 4;
    std::array::from_fn(|section| {
        let mut out = Vec::new();
        for _ in 0..14 {
            let k = rng.index(KEYS.len());
            // Times of neighbouring epochs overlap: equal sorts before and after a restore.
            let sort = if k < 2 {
                sort_i64(start + i64::try_from(rng.below(8)).unwrap())
            } else {
                map_sort(u8::try_from(rng.below(12)).unwrap())
            };
            let len = rng.index(24);
            let fill = u8::try_from(rng.below(256)).unwrap();
            out.push(match rng.below(20) {
                0 | 1 => Op::Delete(k, rng.index(64)),
                2 | 3 => Op::Match(k, rng.index(64)),
                4 => Op::Clear(k),
                _ => Op::Put(k, sort, Bytes::from(vec![fill; len])),
            });
        }
        if section < 2 {
            let bound = start - 4 + i64::try_from(section).unwrap() * 4;
            out.push(Op::Evict(0, sort_i64(bound)));
            // The second list key keeps more rows, and now and then loses all of them.
            let all = rng.below(5) == 0;
            out.push(Op::Evict(
                1,
                sort_i64(if all { i64::MAX } else { bound - 6 }),
            ));
        }
        out
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ModelRow {
    sort: Vec<u8>,
    seq: u64,
    payload: Bytes,
    matched: bool,
}

#[derive(Debug, Clone)]
struct ModelKey {
    rows: Vec<ModelRow>,
    next_seq: u64,
}

struct Model([ModelKey; 4]);

impl Model {
    /// The state after `epoch` commits.
    fn at(seed: u64, epoch: u64) -> Self {
        let mut m = Self(std::array::from_fn(|_| ModelKey {
            rows: Vec::new(),
            next_seq: 1,
        }));
        for e in 1..=epoch {
            for section in ops(seed, e) {
                m.apply(&section);
            }
        }
        m
    }

    /// One section and its barrier.
    fn apply(&mut self, section: &[Op]) {
        for op in section {
            match op {
                Op::Put(k, sort, payload) => {
                    let key = &mut self.0[*k];
                    let old = (*k >= 2)
                        .then(|| key.rows.iter().position(|r| r.sort == *sort))
                        .flatten()
                        .map(|at| key.rows.remove(at).seq);
                    let seq = old.unwrap_or_else(|| {
                        if *k < 2 || sort.len() > SORT_CUT {
                            key.next_seq += 1;
                            key.next_seq - 1
                        } else {
                            0
                        }
                    });
                    key.rows.push(ModelRow {
                        sort: sort.clone(),
                        seq,
                        payload: payload.clone(),
                        matched: false,
                    });
                    key.rows.sort_by(|a, b| {
                        let cut = |r: &ModelRow| r.sort[..r.sort.len().min(SORT_CUT)].to_vec();
                        (cut(a), a.seq).cmp(&(cut(b), b.seq))
                    });
                }
                Op::Delete(k, n) => {
                    let rows = &mut self.0[*k].rows;
                    if !rows.is_empty() {
                        rows.remove(n % rows.len());
                    }
                }
                Op::Match(k, n) => {
                    let rows = &mut self.0[*k].rows;
                    if !rows.is_empty() {
                        let at = n % rows.len();
                        rows[at].matched = true;
                    }
                }
                Op::Evict(k, bound) => self.0[*k].rows.retain(|r| r.sort >= *bound),
                Op::Clear(k) => {
                    self.0[*k].rows.clear();
                    self.0[*k].next_seq = 1;
                }
            }
        }
        // The barrier drops an empty key's header, and its sequence numbers with it.
        for key in &mut self.0 {
            if key.rows.is_empty() {
                key.next_seq = 1;
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The host.

/// The state's slot.
const SLOT: StateSlot = StateSlot(3);

/// The operator: its handle and the one state in it.
struct Host {
    handle: Box<dyn StateHandle>,
    state: WideKeyState,
}

async fn load(s: &mut Host) {
    let keys: Vec<(KeyGroup, &[u8])> = KEYS.iter().map(|k| (g0(), *k)).collect();
    s.state.load_headers(&*s.handle, &keys).await.unwrap();
}

/// Every row of a key, read in small chunks.
async fn all_rows(s: &Host, key: &[u8]) -> Vec<Row> {
    let (mut out, mut cursor) = (Vec::new(), None);
    loop {
        let (rows, next) = s
            .state
            .rows(&*s.handle, g0(), key, None, cursor, 64)
            .await
            .unwrap();
        out.extend(rows);
        match next {
            Some(c) => cursor = Some(c),
            None => return out,
        }
    }
}

async fn apply(s: &mut Host, section: &[Op]) {
    load(s).await;
    for op in section {
        match op {
            Op::Put(k, sort, payload) if *k < 2 => {
                s.state
                    .append(
                        &mut *s.handle,
                        g0(),
                        KEYS[*k],
                        sort,
                        RowValue::new(payload.clone()),
                    )
                    .unwrap();
            }
            Op::Put(k, sort, payload) => {
                s.state
                    .upsert(
                        &mut *s.handle,
                        g0(),
                        KEYS[*k],
                        sort,
                        RowValue::new(payload.clone()),
                    )
                    .await
                    .unwrap();
            }
            Op::Delete(k, n) | Op::Match(k, n) => {
                let rows = all_rows(s, KEYS[*k]).await;
                if rows.is_empty() {
                    continue;
                }
                let row = &rows[n % rows.len()];
                if matches!(op, Op::Delete(..)) {
                    assert!(s.state.delete(&mut *s.handle, g0(), KEYS[*k], row).unwrap());
                } else {
                    s.state
                        .set_matched(&mut *s.handle, g0(), KEYS[*k], row)
                        .unwrap();
                }
            }
            Op::Evict(k, bound) => {
                s.state
                    .evict_below(&mut *s.handle, g0(), KEYS[*k], bound)
                    .await
                    .unwrap();
            }
            Op::Clear(k) => s.state.clear(&mut *s.handle, g0(), KEYS[*k]).unwrap(),
        }
    }
}

async fn check(s: &mut Host, model: &Model, what: &str) {
    load(s).await;
    for (key, want) in KEYS.iter().zip(&model.0) {
        let what = format!("{what}, key {}", String::from_utf8_lossy(key));
        let rows = all_rows(s, key).await;
        let got: Vec<ModelRow> = rows
            .iter()
            .map(|r| ModelRow {
                sort: r.full_sort().to_vec(),
                seq: r.seq,
                payload: r.value.payload.clone(),
                matched: r.value.matched,
            })
            .collect();
        assert_eq!(got, want.rows, "{what}: rows");
        let header = s.state.header(g0(), key).unwrap();
        assert_eq!(header.rows, want.rows.len() as u64, "{what}: header rows");
        let bytes: u64 = rows.iter().map(Row::size).sum();
        assert_eq!(header.bytes, bytes, "{what}: header bytes");
        assert_eq!(header.next_seq, want.next_seq, "{what}: next_seq");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Point {
    BeforeBarrier(usize),
    AfterBarrier(usize),
    /// The epoch's writes are in the instance, no commit started.
    AfterFlush,
    /// This many simulated milliseconds into the commit.
    MidCommit(u32),
    /// Committed in the store, unknown to the manifest.
    AfterCommit,
    AfterRecord,
}

#[derive(Debug, Clone, Copy)]
struct Kill {
    epoch: u64,
    point: Point,
    /// Restart from this many retained epochs before the newest.
    back: usize,
}

#[derive(Default)]
struct Observer {
    committed: BTreeMap<u64, StateSnapshot>,
    kills: Vec<Kill>,
    /// The host reached a kill point and waits for the crash.
    kill_now: bool,
    /// The commit that `Point::MidCommit` interrupts is running.
    in_commit: bool,
    /// Restores so far, as (epoch restored, newest retained epoch).
    restores: Vec<(u64, u64)>,
    restart_back: usize,
    /// Instances opened so far, over all crashes and restarts: the next one's id.
    opens: Arc<AtomicU64>,
    /// Set: the host spills after every barrier.
    spill: Option<OverlaySpill>,
    /// The most spill runs an epoch had at once.
    most_runs: usize,
    done: bool,
}

type Shared = Arc<Mutex<Observer>>;

fn lock(o: &Shared) -> MutexGuard<'_, Observer> {
    o.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn reach(o: &Shared, epoch: u64, point: Point) {
    let hit = lock(o)
        .kills
        .first()
        .is_some_and(|k| k.epoch == epoch && k.point == point);
    if hit {
        lock(o).kill_now = true;
        std::future::pending::<()>().await;
    }
}

async fn open(store: &Arc<dyn ObjectStore>, o: &Shared, from: Option<&StateSnapshot>) -> Host {
    let opens = Arc::clone(&lock(o).opens);
    let be = SlateDbBackend::new(
        StateStore::for_tests(Arc::clone(store)),
        Path::from("w"),
        &SlateDbOptions::default(),
    )
    .with_instance_ids(move || u128::from(opens.fetch_add(1, Ordering::Relaxed)));
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(9),
    };
    let spill = lock(o).spill.clone();
    let slots = StateSlots::new([SLOT], []);
    let from = from.map_or(&[][..], std::slice::from_ref);
    Host {
        handle: be
            .open(&ns, 1, 0..1, &slots, Restore::for_tests(from))
            .await
            .unwrap(),
        state: WideKeyState::with_spill(SLOT, limits(), spill),
    }
}

/// Runs epochs `from + 1 ..= to`, each recorded once its commit returns.
async fn run_epochs(s: &mut Host, o: &Shared, seed: u64, from: u64, to: u64) {
    let spills = lock(o).spill.is_some();
    for epoch in from + 1..=to {
        for (i, section) in ops(seed, epoch).iter().enumerate() {
            apply(s, section).await;
            reach(o, epoch, Point::BeforeBarrier(i)).await;
            s.state.barrier(&mut *s.handle).await.unwrap();
            if spills {
                s.state.spill().await.unwrap();
                s.handle.flush().await.unwrap();
                let mut o = lock(o);
                o.most_runs = o.most_runs.max(s.state.spill_runs());
            }
            reach(o, epoch, Point::AfterBarrier(i)).await;
        }
        s.state.spill().await.unwrap();
        s.handle.flush().await.unwrap();
        reach(o, epoch, Point::AfterFlush).await;
        let interrupted = lock(o)
            .kills
            .first()
            .is_some_and(|k| k.epoch == epoch && matches!(k.point, Point::MidCommit(_)));
        lock(o).in_commit = interrupted;
        s.state.barrier(&mut *s.handle).await.unwrap();
        let snapshot = s.handle.commit_epoch(EpochId(epoch)).await.unwrap();
        s.state.committed();
        reach(o, epoch, Point::AfterCommit).await;
        lock(o).committed.insert(epoch, snapshot);
        reach(o, epoch, Point::AfterRecord).await;
        check(s, &Model::at(seed, epoch), &format!("epoch {epoch}")).await;
    }
}

async fn host(store: Arc<dyn ObjectStore>, o: Shared, seed: u64) {
    let from = {
        let mut o = lock(&o);
        let newest = o.committed.keys().next_back().copied().unwrap_or(0);
        let back = std::mem::take(&mut o.restart_back);
        let from = o.committed.keys().rev().nth(back).copied().unwrap_or(0);
        // A query restarted from an older epoch commits the later ones again.
        o.committed.retain(|e, _| *e <= from);
        o.restores.push((from, newest));
        from
    };
    let snapshot = lock(&o).committed.get(&from).cloned();
    let mut s = open(&store, &o, snapshot.as_ref()).await;
    check(&mut s, &Model::at(seed, from), &format!("restored {from}")).await;
    run_epochs(&mut s, &o, seed, from, EPOCHS).await;
    drop(s);

    // Every retained epoch restores, and goes on as the original did.
    let retained = lock(&o).committed.clone();
    assert_eq!(retained.len() as u64, EPOCHS);
    for (epoch, snapshot) in &retained {
        let mut s = open(&store, &o, Some(snapshot)).await;
        let what = format!("retained {epoch}");
        check(&mut s, &Model::at(seed, *epoch), &what).await;
        let quiet = Arc::new(Mutex::new(Observer {
            spill: lock(&o).spill.clone(),
            ..Observer::default()
        }));
        run_epochs(&mut s, &quiet, seed, *epoch, epoch + 2).await;
    }
    lock(&o).done = true;
}

/// The host's local disk, which outlives a crash.
struct Disk {
    spill: OverlaySpill,
    _manager: SpillManager,
    dir: tempfile::TempDir,
}

impl Disk {
    fn new() -> Self {
        // Private, as the spill manager requires, whatever the umask.
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let manager = SpillManager::open(&SpillConfig {
            // Missing, so the manager creates it private whatever the umask is.
            dir: dir.path().join("spill"),
            ..SpillConfig::default()
        })
        .unwrap();
        let pool = TreePool::new(&MemoryConfig::default()).child("query", None);
        let id = pool.register("state", None);
        // Blocking work runs in place, so a run of the simulation repeats exactly.
        let spill = OverlaySpill::new(
            manager.scope().unwrap(),
            1,
            move || Reservation::new(Arc::clone(&pool), id),
            |work| work(),
        );
        Self {
            spill,
            _manager: manager,
            dir,
        }
    }

    fn files(&self) -> usize {
        fn count(dir: &FsPath) -> usize {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .map(|p| {
                    if p.is_dir() {
                        count(&p)
                    } else {
                        usize::from(p.extension().is_some_and(|x| x == "spill"))
                    }
                })
                .sum()
        }
        count(self.dir.path())
    }
}

/// Runs the host to the end through `kills`, spilling to `disk` if there is one. Returns the restores, or `None` when a commit ended
/// before the `Point::MidCommit` kill that was to interrupt it.
fn simulate(seed: u64, disk: Option<&Disk>, kills: Vec<Kill>) -> Option<Vec<(u64, u64)>> {
    let expected = kills.len();
    let latency = ThrottleConfig {
        wait_put_per_call: Duration::from_millis(2),
        wait_get_per_call: Duration::from_millis(1),
        ..ThrottleConfig::default()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(InMemory::new(), latency));
    let o: Shared = Arc::new(Mutex::new(Observer {
        kills,
        spill: disk.map(|d| d.spill.clone()),
        ..Observer::default()
    }));
    let mut sim = turmoil::Builder::new()
        .rng_seed(seed)
        .simulation_duration(Duration::from_secs(600))
        .build();
    {
        let (store, o) = (Arc::clone(&store), Arc::clone(&o));
        sim.host("state", move || {
            let (store, o) = (Arc::clone(&store), Arc::clone(&o));
            async move {
                host(store, o, seed).await;
                Ok(())
            }
        });
    }
    let mut commit_ms = 0;
    while !lock(&o).done {
        sim.step().unwrap();
        let kill = {
            let mut o = lock(&o);
            let Some(kill) = o.kills.first().copied() else {
                continue;
            };
            if let Point::MidCommit(after) = kill.point {
                // Before `in_commit`, which a later epoch's commit in the same step has reset.
                if o.committed.contains_key(&kill.epoch) {
                    return None;
                }
                if !o.in_commit {
                    continue;
                }
                commit_ms += 1;
                if commit_ms < after {
                    continue;
                }
                commit_ms = 0;
            } else if !o.kill_now {
                continue;
            }
            o.kill_now = false;
            o.in_commit = false;
            o.restart_back = kill.back;
            o.kills.remove(0);
            kill
        };
        sim.crash("state");
        if let Some(disk) = disk {
            assert_eq!(disk.files(), 0, "a killed host leaves no run: {kill:?}");
        }
        assert_eq!(
            lock(&o).committed.contains_key(&kill.epoch),
            kill.point == Point::AfterRecord,
            "{kill:?}"
        );
        sim.bounce("state");
    }
    let restores = std::mem::take(&mut lock(&o).restores);
    assert_eq!(restores.len(), expected + 1, "every kill happened");
    // Three barriers an epoch, a run each.
    let most_runs = lock(&o).most_runs;
    assert_eq!(most_runs, if disk.is_some() { 3 } else { 0 });
    Some(restores)
}

/// Kills at epochs 2, 4 and 6: restart from the newest retained epoch, the one before it, and the
/// one three before it.
#[test]
fn killed_around_every_barrier_step() {
    kill_around_every_barrier_step(None);
}

#[test]
fn killed_around_every_barrier_step_with_spill_runs() {
    kill_around_every_barrier_step(Some(&Disk::new()));
}

fn kill_around_every_barrier_step(disk: Option<&Disk>) {
    let points = [
        Point::BeforeBarrier(0),
        Point::AfterBarrier(0),
        Point::BeforeBarrier(1),
        Point::AfterBarrier(1),
        Point::BeforeBarrier(2),
        Point::AfterBarrier(2),
        Point::AfterFlush,
        Point::AfterCommit,
        Point::AfterRecord,
    ];
    for (seed, point) in (1..).zip(points) {
        let kills = [(2, 0), (4, 1), (6, 3)]
            .map(|(epoch, back)| Kill { epoch, point, back })
            .to_vec();
        let restores = simulate(seed, disk, kills).unwrap();
        let want = if point == Point::AfterRecord {
            vec![(0, 0), (2, 2), (3, 4), (3, 6)]
        } else {
            vec![(0, 0), (1, 1), (2, 3), (2, 5)]
        };
        assert_eq!(restores, want, "{point:?}");
    }
}

/// A commit of epoch 3 interrupted after 1 ms, 2 ms, ... until it is over before the kill.
#[test]
fn killed_at_every_step_of_a_commit() {
    kill_at_every_step_of_a_commit(None);
}

#[test]
fn killed_at_every_step_of_a_commit_with_spill_runs() {
    kill_at_every_step_of_a_commit(Some(&Disk::new()));
}

fn kill_at_every_step_of_a_commit(disk: Option<&Disk>) {
    let mut interrupted = 0;
    for ms in 1.. {
        let kill = Kill {
            epoch: 3,
            point: Point::MidCommit(ms),
            back: 0,
        };
        let Some(restores) = simulate(11, disk, vec![kill]) else {
            break;
        };
        assert_eq!(restores, [(0, 0), (2, 2)], "{ms} ms");
        interrupted += 1;
    }
    // Several puts at 2 ms each: the kills fall before, between and after them.
    assert!(interrupted >= 6, "{interrupted} kills inside the commit");
}

/// The workload covers what the kills are to be tested against.
#[test]
fn the_workload_reaches_the_cases() {
    let (mut equal_across_epochs, mut long_pairs, mut wide, mut emptied) = (false, false, false, 0);
    for seed in 1..=11 {
        for epoch in 1..EPOCHS {
            let (a, b) = (Model::at(seed, epoch), Model::at(seed, epoch + 1));
            for (ka, kb) in a.0.iter().zip(&b.0).take(2) {
                equal_across_epochs |= ka.rows.iter().any(|r| {
                    kb.rows.contains(r) && kb.rows.iter().any(|n| n.sort == r.sort && n.seq > r.seq)
                });
                emptied += usize::from(!ka.rows.is_empty() && kb.next_seq < ka.next_seq);
            }
            for k in &a.0[2..] {
                long_pairs |= k.rows.iter().filter(|r| r.sort.len() > SORT_CUT).count() > 1;
            }
            wide |= a.0.iter().any(|k| {
                k.rows.iter().map(|r| r.payload.len() as u64).sum::<u64>() > limits().inline_bytes
            });
        }
    }
    assert!(equal_across_epochs && long_pairs && wide && emptied > 0);
}
