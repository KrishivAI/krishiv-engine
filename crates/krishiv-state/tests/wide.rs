// SPDX-License-Identifier: Apache-2.0
//! `krishiv_state::wide` (0.4 S8) over every backend (Memory and, with `slatedb`, SlateDb): a proptest against a
//! plain model, through `EpochOnly` barriers, commits and restores, with limits small enough that
//! keys move between the inline and rows forms; and the S8 §3 acceptance cases.

#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_state::key::{KEY_HEAD_BYTES, MAX_KEY_BYTES, slot_end, slot_start};
use krishiv_state::wide::encode::{
    header_key, key_prefix, marker_key, row_key, sort_bytes, sort_i64, take_escaped,
};
use krishiv_state::wide::{
    BarrierReport, Expired, ExpiryIndex, Form, Header, HotKey, Overlay, OverlaySpill, Row,
    RowValue, WideKey, WideKeyLimits, WideKeyState,
};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, Restore, StateBackend, StateHandle, StateNamespace,
    StateOperatorId, StateSlot, StateSlots, StateSnapshot,
};
use krishiv_types::stream::{EpochId, QueryId};
use proptest::prelude::*;

#[path = "wide/owned.rs"]
mod owned;
#[path = "wide/spill.rs"]
mod spill;

use owned::{Index, Over, Wide};

/// The binaries' allocator, counting live bytes for the bounded-memory tests.
#[global_allocator]
static GLOBAL: krishiv_alloc::heap::Counting<mimalloc::MiMalloc> =
    krishiv_alloc::heap::Counting(mimalloc::MiMalloc);

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// The slot of every state under test: each has an operator of its own.
const S: StateSlot = StateSlot(7);

fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

/// The operator of the state `name`: its bytes as a number.
fn ns(name: &str) -> StateNamespace {
    let id = |n: u32, b: u8| n.wrapping_mul(31).wrapping_add(b.into());
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(name.bytes().fold(0, id)),
    }
}

fn g0() -> KeyGroup {
    KeyGroup::new(0).unwrap_or_else(|| unreachable!("valid key group"))
}

fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
    let mut all: Vec<(&'static str, Arc<dyn StateBackend>)> =
        vec![("memory", Arc::new(MemoryBackend::new()))];
    all.extend(durable::backends());
    all
}

/// The durable backends this build has: none.
#[cfg(not(feature = "slatedb"))]
mod durable {
    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        Vec::new()
    }

    pub(super) fn local(_: &std::path::Path) -> Result<Arc<dyn StateBackend>> {
        panic!("KRISHIV_WIDE_KEY_MB needs the `slatedb` feature")
    }
}

/// The durable backends this build has.
#[cfg(feature = "slatedb")]
mod durable {
    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        let slate = |range_deletes_per_commit| {
            let options = SlateDbOptions {
                range_deletes_per_commit,
                ..SlateDbOptions::default()
            };
            let store = StateStore::for_tests(Arc::new(InMemory::new()));
            Arc::new(SlateDbBackend::new(store, Path::from("w"), &options))
        };
        vec![
            ("slatedb", slate(SlateDbOptions::RANGE_DELETES_PER_COMMIT)),
            ("slatedb, one range delete per commit", slate(1)),
        ]
    }

    /// The backend of the full-size runs: local files, with a 32 MiB block cache.
    pub(super) fn local(dir: &std::path::Path) -> Result<Arc<dyn StateBackend>> {
        let options = SlateDbOptions {
            block_cache_bytes: 32 << 20,
            ..SlateDbOptions::default()
        };
        Ok(Arc::new(SlateDbBackend::local(dir, &options)?))
    }
}

async fn open(
    be: &dyn StateBackend,
    name: &str,
    from: Option<&StateSnapshot>,
) -> Box<dyn StateHandle> {
    be.open(
        &ns(name),
        1,
        0..1,
        &slots(),
        from.map(std::slice::from_ref).and_then(Restore::for_tests),
    )
    .await
    .unwrap_or_else(|e| panic!("open: {e}"))
}

fn small() -> WideKeyLimits {
    WideKeyLimits {
        inline_bytes: 200,
        back_inline_bytes: 60,
        report_bytes: 400,
        report_rows: 12,
    }
}

const KEYS: [&[u8]; 4] = [b"list-a", b"list-b", b"map-a", b"map-b"];

async fn load(s: &mut Wide) {
    let keys: Vec<(KeyGroup, &[u8])> = KEYS.iter().map(|k| (g0(), *k)).collect();
    s.load_headers(&keys)
        .await
        .unwrap_or_else(|e| panic!("load: {e}"));
}

/// Every row of a key, read in chunks of `budget` bytes.
async fn all_rows(s: &Wide, key: &[u8], budget: usize) -> Vec<Row> {
    let mut out = Vec::new();
    let mut cursor = None;
    loop {
        let (rows, next) = s
            .rows(g0(), key, None, cursor, budget)
            .await
            .unwrap_or_else(|e| panic!("rows: {e}"));
        out.extend(rows);
        match next {
            Some(n) => cursor = Some(n),
            None => return out,
        }
    }
}

fn payload(n: u8) -> RowValue {
    RowValue::new(Bytes::from(vec![n; usize::from(n % 23)]))
}

/// A map entry's sort: short, or 300 bytes that differ only in the last byte (the cut case).
fn map_sort(n: u8) -> Vec<u8> {
    if n.is_multiple_of(2) {
        sort_bytes(&[n])
    } else {
        let mut long = vec![b'x'; 299];
        long.push(n);
        sort_bytes(&long)
    }
}

#[derive(Debug, Clone)]
enum Step {
    /// Append to list key `k` at event time `t`.
    Append(usize, i8, u8),
    /// Put map entry `n` of map key `k`.
    Upsert(usize, u8, u8),
    /// Delete the `i`-th row of key `k`.
    Delete(usize, u8),
    /// Mark the `i`-th row of list key `k` matched.
    Match(usize, u8),
    /// Evict list key `k`'s rows below event time `t`.
    Evict(usize, i8),
    /// Clear key `k`.
    Clear(usize),
    /// Flush: with a spill, the epoch's writes become a run.
    Flush,
    /// Forget the loaded headers inside the epoch.
    Unload,
    /// An `EpochOnly` barrier (no commit).
    Barrier,
    /// Commit the epoch.
    Commit,
    /// Commit, then reopen from the snapshot.
    Restore,
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        5 => (0..2usize, any::<i8>(), any::<u8>()).prop_map(|(k, t, n)| Step::Append(k, t, n)),
        4 => (2..4usize, 0..12u8, any::<u8>()).prop_map(|(k, s, n)| Step::Upsert(k, s, n)),
        2 => (0..4usize, any::<u8>()).prop_map(|(k, i)| Step::Delete(k, i)),
        2 => (0..2usize, any::<u8>()).prop_map(|(k, i)| Step::Match(k, i)),
        1 => (0..2usize, any::<i8>()).prop_map(|(k, t)| Step::Evict(k, t)),
        1 => (0..4usize).prop_map(Step::Clear),
        3 => Just(Step::Flush),
        2 => Just(Step::Unload),
        1 => Just(Step::Barrier),
        1 => Just(Step::Commit),
        1 => Just(Step::Restore),
    ]
}

/// The model: per key, its rows as `(full sort, seq, payload, matched)`, and its `next_seq`.
#[derive(Debug, Clone, Default, PartialEq)]
struct KeyModel {
    rows: Vec<(Vec<u8>, u64, Bytes, bool)>,
    next_seq: u64,
}

type Model = [KeyModel; 4];

fn new_model() -> Model {
    std::array::from_fn(|_| KeyModel {
        rows: Vec::new(),
        next_seq: 1,
    })
}

fn view(rows: &[Row]) -> Vec<(Vec<u8>, u64, Bytes, bool)> {
    rows.iter()
        .map(|r| {
            (
                r.full_sort().to_vec(),
                r.seq,
                r.value.payload.clone(),
                r.value.matched,
            )
        })
        .collect()
}

fn sorted(mut v: Vec<(Vec<u8>, u64, Bytes, bool)>) -> Vec<(Vec<u8>, u64, Bytes, bool)> {
    v.sort();
    v
}

async fn check(s: &mut Wide, model: &Model, at: &str) -> Result<(), String> {
    load(s).await;
    for (i, key) in KEYS.iter().enumerate() {
        for budget in [1, 37, 1 << 20] {
            let got = all_rows(s, key, budget).await;
            let (gv, mv) = (sorted(view(&got)), sorted(model[i].rows.clone()));
            if gv != mv {
                return Err(format!("{at}: key {i} budget {budget}: {gv:?} != {mv:?}"));
            }
            // Rows come in (cut sort, seq) order.
            let order: Vec<(Bytes, u64)> = got.iter().map(|r| (r.sort.clone(), r.seq)).collect();
            if !order.is_sorted() {
                return Err(format!("{at}: key {i}: out of order {order:?}"));
            }
        }
        let got = all_rows(s, key, 1 << 20).await;
        let h = s.header(g0(), key).map_err(|e| e.to_string())?;
        let bytes: u64 = got.iter().map(Row::size).sum();
        if h.rows != got.len() as u64 || h.bytes != bytes {
            return Err(format!(
                "{at}: key {i}: header {}/{} != rows {}/{bytes}",
                h.rows,
                h.bytes,
                got.len()
            ));
        }
        if i < 2 && h.next_seq != model[i].next_seq {
            return Err(format!(
                "{at}: key {i}: next_seq {} != {}",
                h.next_seq, model[i].next_seq
            ));
        }
    }
    Ok(())
}

async fn run_model(
    be: &dyn StateBackend,
    steps: &[Step],
    spill: Option<&OverlaySpill>,
) -> Result<(), String> {
    // Opening empty forgets what an earlier run under this name left.
    let mut s = Wide::with_spill(open(be, "m", None).await, small(), spill.cloned());
    let mut model = new_model();
    let mut epoch = 0;
    for (n, st) in steps.iter().enumerate() {
        load(&mut s).await;
        let at = format!("step {n} {st:?}");
        match *st {
            Step::Append(k, t, p) => {
                let seq = s
                    .append(g0(), KEYS[k], &sort_i64(t.into()), payload(p))
                    .map_err(|e| e.to_string())?;
                let m = &mut model[k];
                if seq != m.next_seq {
                    return Err(format!("{at}: seq {seq} != {}", m.next_seq));
                }
                m.next_seq += 1;
                m.rows
                    .push((sort_i64(t.into()), seq, payload(p).payload, false));
            }
            Step::Upsert(k, e, p) => {
                let sort = map_sort(e);
                let old = s
                    .upsert(g0(), KEYS[k], &sort, payload(p))
                    .await
                    .map_err(|e| e.to_string())?;
                let m = &mut model[k];
                let had = m.rows.iter().position(|r| r.0 == sort);
                let was = had.and_then(|i| m.rows.get(i).cloned());
                let got = old
                    .as_ref()
                    .and_then(|r| view(std::slice::from_ref(r)).pop());
                if got != was {
                    return Err(format!("{at}: old {got:?} vs model {was:?}"));
                }
                let seq = match had {
                    Some(i) => m.rows.remove(i).1,
                    None if sort.len() > 256 => {
                        m.next_seq += 1;
                        m.next_seq - 1
                    }
                    None => 0,
                };
                m.rows.push((sort, seq, payload(p).payload, false));
            }
            Step::Delete(k, i) => {
                let rows = all_rows(&s, KEYS[k], 1 << 20).await;
                if !rows.is_empty() {
                    let mut r = rows[usize::from(i) % rows.len()].clone();
                    // Half of them as a read before the row's match returned it.
                    r.value.matched &= i.is_multiple_of(2);
                    s.delete(g0(), KEYS[k], &r).map_err(|e| e.to_string())?;
                    model[k]
                        .rows
                        .retain(|m| !(m.0 == r.full_sort() && m.1 == r.seq));
                }
            }
            Step::Match(k, i) => {
                let rows = all_rows(&s, KEYS[k], 1 << 20).await;
                if !rows.is_empty() {
                    let r = &rows[usize::from(i) % rows.len()];
                    s.set_matched(g0(), KEYS[k], r).map_err(|e| e.to_string())?;
                    for m in &mut model[k].rows {
                        if m.0 == r.full_sort() && m.1 == r.seq {
                            m.3 = true;
                        }
                    }
                }
            }
            Step::Evict(k, t) => {
                let bound = sort_i64(t.into());
                let gone = s
                    .evict_below(g0(), KEYS[k], &bound)
                    .await
                    .map_err(|e| e.to_string())?;
                let before = model[k].rows.len();
                model[k].rows.retain(|m| m.0 >= bound);
                if gone != (before - model[k].rows.len()) as u64 {
                    return Err(format!("{at}: evicted {gone}"));
                }
            }
            Step::Clear(k) => {
                s.clear(g0(), KEYS[k]).map_err(|e| e.to_string())?;
                model[k] = KeyModel {
                    rows: Vec::new(),
                    next_seq: 1,
                };
            }
            Step::Flush => s.flush().await.map_err(|e| e.to_string())?,
            Step::Unload => s.unload_headers(),
            Step::Barrier => {
                s.barrier().await.map_err(|e| e.to_string())?;
            }
            Step::Commit | Step::Restore => {
                epoch += 1;
                let (snap, _) = s
                    .commit_epoch(EpochId(epoch))
                    .await
                    .map_err(|e| e.to_string())?;
                if matches!(st, Step::Restore) {
                    drop(s);
                    let handle = open(be, "m", Some(&snap)).await;
                    s = Wide::with_spill(handle, small(), spill.cloned());
                }
            }
        }
        if matches!(st, Step::Barrier | Step::Commit | Step::Restore) {
            // A barrier deletes an empty key's header, so its seqs start over.
            for m in &mut model {
                if m.rows.is_empty() {
                    m.next_seq = 1;
                }
            }
        }
        check(&mut s, &model, &at).await?;
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn wide_keys_match_a_model(steps in proptest::collection::vec(step(), 1..60)) {
        let rt = tokio::runtime::Runtime::new().unwrap_or_else(|e| panic!("{e}"));
        // With the spill, every flush makes a run.
        let disk = spill::Disk::new(None, u64::MAX);
        for spill in [None, Some(&disk.overlay(1))] {
            for (name, be) in backends() {
                let r = rt.block_on(run_model(&*be, &steps, spill));
                prop_assert!(r.is_ok(), "{}, spill {}: {:?}", name, spill.is_some(), r);
            }
        }
    }
}

fn form(s: &Wide, key: &[u8]) -> &'static str {
    match s.header(g0(), key).map(|h| &h.form) {
        Ok(Form::Inline(_)) => "inline",
        Ok(Form::Rows) => "rows",
        Err(_) => "not loaded",
    }
}

/// Design D2: rows move out at `inline_bytes` inside the epoch, back only at a barrier and only
/// under `back_inline_bytes`.
#[tokio::test(flavor = "multi_thread")]
async fn inline_and_rows_forms_have_hysteresis() {
    for (name, be) in backends() {
        let mut s = Wide::new(open(&*be, "h", None).await, small());
        let k: &[u8] = b"list-a";
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut n = 0;
        while form(&s, k) == "inline" {
            s.append(g0(), k, &sort_i64(n), payload(20))
                .unwrap_or_else(|e| panic!("{e}"));
            n += 1;
        }
        // Shrink to just under the move-out limit: still rows at the barrier.
        s.evict_below(g0(), k, &sort_i64(1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let r = s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(r.moved_inline, 0, "{name}");
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(form(&s, k), "rows", "{name}");
        // Under the move-back limit: inline after the next barrier.
        s.evict_below(g0(), k, &sort_i64(n - 1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(form(&s, k), "rows", "{name}: no move inside the epoch");
        let (_, r) = s
            .commit_epoch(EpochId(1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(r.moved_inline, 1, "{name}");
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(form(&s, k), "inline", "{name}");
        assert_eq!(all_rows(&s, k, 1).await.len(), 1, "{name}");
    }
}

/// Design D5: two `EpochOnly` barriers with eviction between them, then a restore that continues
/// `next_seq`.
#[tokio::test(flavor = "multi_thread")]
async fn eviction_across_epoch_only_barriers_and_restore() {
    for (name, be) in backends() {
        let mut s = Wide::new(open(&*be, "e", None).await, small());
        let k: &[u8] = b"side";
        for round in 0..2i64 {
            s.load_headers(&[(g0(), k)])
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            for t in 0..20 {
                s.append(g0(), k, &sort_i64(round * 100 + t), payload(9))
                    .unwrap_or_else(|e| panic!("{e}"));
            }
            s.evict_below(g0(), k, &sort_i64(round * 100 + 10))
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
        }
        let (snap, _) = s
            .commit_epoch(EpochId(1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let mut s = Wide::new(open(&*be, "e", Some(&snap)).await, small());
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let rows = all_rows(&s, k, 50).await;
        let times: Vec<Vec<u8>> = rows.iter().map(|r| r.full_sort().to_vec()).collect();
        let want: Vec<Vec<u8>> = (110..120).map(sort_i64).collect();
        assert_eq!(times, want, "{name}");
        let seq = s
            .append(g0(), k, &sort_i64(500), payload(1))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(seq, 41, "{name}: next_seq survives the restore");
    }
}

/// Design D1: map entries with 300-byte sorts that differ only in the last byte stay apart.
#[tokio::test(flavor = "multi_thread")]
async fn cut_sorts_differing_in_the_last_byte() {
    for (name, be) in backends() {
        let mut s = Wide::new(
            open(&*be, "c", None).await,
            WideKeyLimits {
                inline_bytes: 1,
                ..small()
            },
        );
        let k: &[u8] = b"map";
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        for n in 0..5u8 {
            let sort = map_sort(2 * n + 1);
            assert!(
                s.upsert(g0(), k, &sort, payload(n))
                    .await
                    .unwrap_or_else(|e| panic!("{e}"))
                    .is_none(),
                "{name}"
            );
        }
        let again = s
            .upsert(g0(), k, &map_sort(5), payload(99))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            again.map(|r| r.value.payload),
            Some(payload(2).payload),
            "{name}"
        );
        let got = s
            .get(g0(), k, &map_sort(5))
            .await
            .unwrap_or_else(|e| panic!("{e}"))
            .map(|r| r.value.payload);
        assert_eq!(got, Some(payload(99).payload), "{name}");
        assert_eq!(all_rows(&s, k, 1).await.len(), 5, "{name}");
        assert_eq!(s.header(g0(), k).map(|h| h.rows).ok(), Some(5), "{name}");
    }
}

/// Design D3, D6: the barrier reports keys at a report limit, and the most written keys.
#[tokio::test(flavor = "multi_thread")]
async fn barrier_reports_wide_and_hot_keys() {
    let be = MemoryBackend::new();
    let mut s = Wide::new(open(&be, "r", None).await, small());
    let hot: &[u8] = b"hot";
    let cold: &[u8] = b"cold";
    s.load_headers(&[(g0(), hot), (g0(), cold)])
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for t in 0..12 {
        s.append(g0(), hot, &sort_i64(t), payload(0))
            .unwrap_or_else(|e| panic!("{e}"));
    }
    s.append(g0(), cold, &sort_i64(0), payload(0))
        .unwrap_or_else(|e| panic!("{e}"));
    let bytes = all_rows(&s, hot, 1 << 20).await.iter().map(Row::size).sum();
    let r = s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
    let prefix = |key| Bytes::from(key_prefix(g0(), S, key));
    let wide = WideKey {
        prefix: prefix(hot),
        rows: 12,
        bytes,
    };
    assert_eq!(r.wide, [wide]);
    let count = |key, count| HotKey {
        key: prefix(key),
        count,
        error: 0,
    };
    assert_eq!(r.hot, [count(hot, 12), count(cold, 1)]);
    assert_eq!(r.rows, 13);
    let r = s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
    assert!(
        r.hot.is_empty() && r.wide.is_empty(),
        "counters reset per barrier"
    );
    assert_eq!(r.rows, 0);
}

/// Headers unloaded inside an epoch free their memory and lose neither the key's `seq`s nor the barrier's report.
#[tokio::test(flavor = "multi_thread")]
async fn unloaded_headers_free_memory_and_are_still_reported() -> Result<()> {
    let be = MemoryBackend::new();
    let mut s = Wide::new(open(&be, "r", None).await, small());
    let (wide, narrow, empty): (&[u8], &[u8], &[u8]) = (b"wide", b"narrow", b"empty");
    let keys = [(g0(), wide), (g0(), narrow), (g0(), empty)];
    s.load_headers(&keys).await?;
    for t in 0..12 {
        s.append(g0(), wide, &sort_i64(t), payload(0))?;
    }
    s.append(g0(), narrow, &sort_i64(0), payload(0))?;
    s.append(g0(), empty, &sort_i64(0), payload(0))?;
    for row in all_rows(&s, empty, 1 << 20).await {
        s.delete(g0(), empty, &row)?;
    }
    let next = s.header(g0(), empty)?.next_seq;
    s.unload_headers();
    assert!(s.header(g0(), wide).is_err() && s.header(g0(), narrow).is_err());
    assert_eq!(s.header(g0(), empty)?.next_seq, next);
    // A key that is loaded again and only read is still reported.
    s.load_headers(&keys).await?;
    assert_eq!(all_rows(&s, wide, 1 << 20).await.len(), 12);
    let report = s.barrier().await?;
    assert_eq!(report.wide.len(), 1);
    assert_eq!(
        report.wide[0].prefix,
        Bytes::from(key_prefix(g0(), S, wide))
    );
    assert!(s.barrier().await?.wide.is_empty());
    Ok(())
}

/// The range that deletes the longest key ends one byte past what a key may have, and the next take starts there.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_index_takes_the_longest_key() -> Result<()> {
    let rest = vec![0xff; MAX_KEY_BYTES - KEY_HEAD_BYTES - 8];
    for (name, be) in backends() {
        let mut x = Index::new(open(&*be, "longest", None).await, 0..1);
        x.put(g0(), 1, &rest);
        x.put(g0(), 2, b"b");
        x.put(g0(), 3, b"kept");
        x.commit_epoch(EpochId(1)).await?;
        for want in [&rest[..], b"b"] {
            let got = x.take_expired(2, 1).await?;
            assert_eq!(got.len(), 1, "{name}");
            assert_eq!(&got[0].rest[..], want, "{name}");
        }
        assert!(x.take_expired(2, 1).await?.is_empty(), "{name}");
        let at = x.commit_epoch(EpochId(2)).await?;
        drop(x);
        let mut x = Index::new(open(&*be, "longest", Some(&at)).await, 0..1);
        let left = x.take_expired(i64::MAX, 9).await?;
        assert_eq!(left.len(), 1, "{name}");
        assert_eq!(&left[0].rest[..], b"kept", "{name}");
    }
    Ok(())
}

/// Design D5: taking what is due from the expiry index removes it, in steps, with entries renewed
/// or put back in between, and across a commit and restore.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_index_takes_due_keys() -> Result<()> {
    let due = |v: Vec<Expired>| -> Vec<(i64, Vec<u8>)> {
        v.into_iter().map(|e| (e.expiry, e.rest.to_vec())).collect()
    };
    for (name, be) in backends() {
        let mut x = Index::new(open(&*be, "x", None).await, 0..1);
        for (at, key) in [(-5, b"a"), (10, b"b"), (20, b"c"), (40, b"d"), (50, b"e")] {
            x.put(g0(), at, key);
        }
        // TTL renewal: b's expiry moves from 10 to 30.
        x.delete(g0(), 10, b"b");
        x.put(g0(), 30, b"b");
        let first = x.commit_epoch(EpochId(1)).await?;

        // One at a time; an entry put back below what was taken is due again.
        assert_eq!(due(x.take_expired(20, 1).await?), [(-5, b"a".to_vec())]);
        assert_eq!(due(x.take_expired(20, 1).await?), [(20, b"c".to_vec())]);
        assert_eq!(due(x.take_expired(20, 1).await?), [], "{name}: drained");
        x.put(g0(), 0, b"a");
        assert_eq!(due(x.take_expired(20, 9).await?), [(0, b"a".to_vec())]);
        assert_eq!(due(x.take_expired(20, 9).await?), [], "{name}: taken twice");
        // Put back and kept: the commit deletes the range before it writes the entry.
        x.put(g0(), 5, b"f");
        assert_eq!(due(x.take_expired(4, 9).await?), []);
        let second = x.commit_epoch(EpochId(2)).await?;

        let mut x = Index::new(open(&*be, "x", Some(&second)).await, 0..1);
        assert_eq!(
            due(x.take_expired(i64::MAX, 3).await?),
            [(5, b"f".to_vec()), (30, b"b".to_vec()), (40, b"d".to_vec())],
            "{name}: restored"
        );
        assert_eq!(
            due(x.take_expired(i64::MAX, 3).await?),
            [(50, b"e".to_vec())]
        );
        drop(x);

        // Uncommitted takes are undone by a restore from the epoch before.
        let mut x = Index::new(open(&*be, "x", Some(&first)).await, 0..1);
        assert_eq!(due(x.take_expired(i64::MAX, 9).await?).len(), 5, "{name}");
    }
    Ok(())
}

/// A row's matched marker is part of the row: `get` returns it, and replacing the row drops it, in
/// the epoch that wrote it and after a commit, for a whole and a cut sort.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_row_is_not_matched() -> Result<()> {
    let key: &[u8] = b"k";
    for (name, be) in backends() {
        for (len, committed) in [(4, false), (4, true), (300, false), (300, true)] {
            let what = format!("{name}, sort of {len} bytes, committed {committed}");
            let ns = format!("m{len}{committed}");
            let limits = WideKeyLimits {
                inline_bytes: 0,
                back_inline_bytes: 0,
                ..small()
            };
            let mut s = Wide::new(open(&*be, &ns, None).await, limits);
            s.load_headers(&[(g0(), key)]).await?;
            // A second row whose sort shares the first 256 bytes, so the cut keys differ by `seq`.
            let mut other = vec![b'x'; len];
            let sort = sort_bytes(&other);
            other[len - 1] = b'y';
            let other = sort_bytes(&other);
            for sort in [&sort, &other] {
                s.upsert(g0(), key, sort, payload(1)).await?;
            }
            if committed {
                s.barrier().await?;
                s.commit_epoch(EpochId(1)).await?;
                s.load_headers(&[(g0(), key)]).await?;
            }
            let row = s.get(g0(), key, &sort).await?;
            let row = row.unwrap_or_else(|| panic!("{what}: row"));
            assert!(!row.value.matched, "{what}: before the mark");
            s.set_matched(g0(), key, &row)?;
            if committed {
                s.commit_epoch(EpochId(2)).await?;
                s.load_headers(&[(g0(), key)]).await?;
            }
            let matched = |r: Option<Row>| r.map(|r| r.value.matched);
            assert_eq!(
                matched(s.get(g0(), key, &sort).await?),
                Some(true),
                "{what}"
            );
            assert_eq!(
                matched(s.get(g0(), key, &other).await?),
                Some(false),
                "{what}"
            );
            let old = s.upsert(g0(), key, &sort, payload(2)).await?;
            assert_eq!(matched(old), Some(true), "{what}: the replaced row");
            assert_eq!(
                matched(s.get(g0(), key, &sort).await?),
                Some(false),
                "{what}"
            );
            let rows = all_rows(&s, key, 1 << 20).await;
            assert_eq!(rows.len(), 2, "{what}");
            assert!(rows.iter().all(|r| !r.value.matched), "{what}: rows");
        }
    }
    Ok(())
}

/// A header of format v1 with every field set: inline rows, a cut sort, an expiry, a matched row.
fn fixture_header() -> Header {
    let long = sort_bytes(&[b'z'; 300]);
    let rows = vec![
        Row {
            sort: Bytes::from(sort_i64(-3)),
            seq: 1,
            value: RowValue {
                expiry: Some(-7),
                matched: true,
                ..RowValue::new(Bytes::from_static(b"p1"))
            },
        },
        Row {
            sort: Bytes::copy_from_slice(&long[..256]),
            seq: 2,
            value: RowValue {
                full_sort: Some(Bytes::from(long)),
                ..RowValue::new(Bytes::new())
            },
        },
    ];
    Header {
        rows: 2,
        bytes: rows.iter().map(Row::size).sum(),
        next_seq: 3,
        expiry: Some(-7),
        form: Form::Inline(rows),
    }
}

/// Design §3 item 6: the header format is versioned and pinned by a committed v1 fixture; a newer
/// version is refused. `KRISHIV_BLESS=1` rewrites the fixture.
#[test]
fn header_v1_fixture_and_newer_version() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/wide-header-v1.hex"
    );
    let h = fixture_header();
    let enc = h.encode();
    let hex = hex(&enc);
    if std::env::var_os("KRISHIV_BLESS").is_some() {
        std::fs::write(path, format!("{hex}\n")).unwrap_or_else(|e| panic!("{e}"));
    }
    let want = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path}: {e}"));
    assert_eq!(hex, want.trim(), "header v1 encoding changed");
    assert_eq!(Header::decode(&enc).ok(), Some(h));
    assert_eq!(enc.first(), Some(&1), "version byte");
    let mut newer = enc.to_vec();
    if let Some(v) = newer.first_mut() {
        *v = 2;
    }
    let e = Header::decode(&Bytes::from(newer))
        .err()
        .map(|e| e.to_string());
    assert!(
        e.as_deref()
            .is_some_and(|e| e.contains("UNEXPECTED_VERSION")),
        "{e:?}"
    );
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

/// Design D1, §3 item 6: the key layout is on disk too; these bytes are pinned.
#[test]
fn key_layout_bytes() {
    let g = KeyGroup::new(3).unwrap_or_else(|| unreachable!("valid key group"));
    let prefix = key_prefix(g, S, b"a\0b");
    assert_eq!(hex(&prefix), "000300076100ff620001");
    assert_eq!(hex(&header_key(g, S, b"a\0b")), "000300076100ff62000100");
    let row = row_key(&prefix, &sort_i64(1), 5);
    assert_eq!(
        hex(&row),
        "000300076100ff6200010180000000000000010000000000000005"
    );
    assert_eq!(
        hex(&marker_key(&row)),
        "000300076100ff620001018000000000000001000000000000000501"
    );
    let long = row_key(&prefix, &[7; 300], 9);
    assert_eq!(
        long.len(),
        prefix.len() + 1 + 256 + 8,
        "sort cut at 256 bytes"
    );
}

/// Design §3 item 3, the state layer's part: one key grows over many epochs while the state holds
/// only the epoch's own writes; a chunked read of the whole key stays within its budget plus one
/// row, and so does the eviction of the whole key.
///
/// 20 MB on `Memory` by default. `KRISHIV_WIDE_KEY_MB=2048` runs that size on SlateDb over local
/// files (under `TMPDIR`), with a 32 MiB block cache, and holds the process's live heap under
/// 256 MiB. The resident set is printed beside it: it adds what the allocator keeps of freed blocks.
#[tokio::test(flavor = "multi_thread")]
async fn one_wide_key_in_bounded_memory() {
    const PER_EPOCH: i64 = 5_000;
    const BUDGET: usize = 64 * 1024;
    let mb: Option<i64> = std::env::var("KRISHIV_WIDE_KEY_MB")
        .ok()
        .map(|v| v.parse().unwrap_or_else(|e| panic!("{e}")));
    // 200-byte values: an epoch is 1 MB of them.
    let epochs = mb.unwrap_or(20);
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let be: Arc<dyn StateBackend> = if mb.is_some() {
        durable::local(dir.path()).unwrap_or_else(|e| panic!("{e}"))
    } else {
        Arc::new(MemoryBackend::new())
    };
    let mut s = Wide::new(open(&*be, "big", None).await, WideKeyLimits::default());
    let k: &[u8] = b"hot";
    let value = Bytes::from(vec![5u8; 200]);
    let mut peak = 0;
    for e in 0..epochs {
        s.load_headers(&[(g0(), k)])
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        for t in 0..PER_EPOCH {
            s.append(
                g0(),
                k,
                &sort_i64(e * PER_EPOCH + t),
                RowValue::new(value.clone()),
            )
            .unwrap_or_else(|e| panic!("{e}"));
        }
        peak = peak.max(s.memory_bytes());
        s.commit_epoch(EpochId(u64::try_from(e + 1).unwrap_or_default()))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            s.memory_bytes(),
            0,
            "epoch {e}: nothing held after the commit"
        );
    }
    println!("after appends: {}", memory());
    let total = epochs * PER_EPOCH;
    let epoch_bytes = usize::try_from(PER_EPOCH).unwrap_or_default() * 260;
    assert!(
        peak < 2 * epoch_bytes,
        "peak {peak} vs one epoch ~{epoch_bytes}"
    );
    s.load_headers(&[(g0(), k)])
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        s.header(g0(), k).map(|h| h.rows).ok(),
        Some(total.cast_unsigned())
    );
    let (mut cursor, mut n, mut last) = (None, 0, None);
    loop {
        let (rows, next) = s
            .rows(g0(), k, None, cursor, BUDGET)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let bytes: u64 = rows.iter().map(Row::size).sum();
        assert!(bytes <= (BUDGET + 300) as u64, "chunk {bytes}");
        for r in &rows {
            assert!(last.as_ref() < Some(&r.sort), "order");
            last = Some(r.sort.clone());
        }
        n += rows.len();
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(n, usize::try_from(total).unwrap_or_default());
    println!("after reads: {}", memory());
    let evict = std::time::Instant::now();
    let gone = s.evict_below(g0(), k, &sort_i64(total)).await;
    let counted = evict.elapsed();
    assert_eq!(gone.ok(), Some(total.cast_unsigned()));
    let header = s.header(g0(), k).map(|h| (h.rows, h.bytes));
    assert_eq!(header.ok(), Some((0, 0)));
    // The backend does its part of the eviction here: `SlateDb` reads the range and deletes each
    // row by itself.
    s.commit_epoch(EpochId(u64::try_from(epochs + 1).unwrap_or_default()))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let evicted = evict.elapsed();
    println!("after eviction: {}", memory());
    if mb.is_some() {
        let per_row = |d: std::time::Duration| d.as_nanos() / u128::from(total.cast_unsigned());
        println!(
            "{epochs} MB in one key: eviction {} ns/row, {} ns/row with its commit",
            per_row(counted),
            per_row(evicted)
        );
        let peak = krishiv_alloc::heap::peak();
        assert!(peak < 256 << 20, "peak live heap {peak} bytes");
    }
}

/// The live heap now and at its peak, and the resident set likewise.
fn memory() -> String {
    let resident = std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .filter(|l| l.starts_with("VmHWM:") || l.starts_with("VmRSS:"))
        .collect::<Vec<_>>()
        .join(" ");
    let mib = |b: usize| b >> 20;
    let (live, peak) = (krishiv_alloc::heap::live(), krishiv_alloc::heap::peak());
    format!("live {} MiB, peak {} MiB; {resident}", mib(live), mib(peak))
}

/// What a [`Counting`] handle was asked for.
#[derive(Debug, Default)]
struct Calls {
    gets: AtomicUsize,
    /// Entries the backend's scans returned.
    scanned: AtomicUsize,
    deletes: AtomicUsize,
    range_deletes: AtomicUsize,
    /// Scans fail while set, after `good_scans` more.
    fail_scans: AtomicBool,
    good_scans: AtomicUsize,
}

impl Calls {
    /// The counts since the last call: gets, entries scanned, deletes, range deletes.
    fn take(&self) -> [usize; 4] {
        [
            &self.gets,
            &self.scanned,
            &self.deletes,
            &self.range_deletes,
        ]
        .map(|c| c.swap(0, Ordering::Relaxed))
    }
}

fn scan_error() -> KrishivError {
    let message = "scan refused by the test".to_owned();
    InternalError { message }.into()
}

/// A handle that counts what reaches the backend.
struct Counting {
    inner: Box<dyn StateHandle>,
    calls: Arc<Calls>,
}

impl StateHandle for Counting {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.calls.gets.fetch_add(keys.len(), Ordering::Relaxed);
        self.inner.multi_get(keys, at)
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let calls = Arc::clone(&self.calls);
        let good = |n: usize| n.checked_sub(1);
        if calls.fail_scans.load(Ordering::Relaxed)
            && calls
                .good_scans
                .try_update(Ordering::Relaxed, Ordering::Relaxed, good)
                .is_err()
        {
            return futures::stream::iter([Err(scan_error())]).boxed();
        }
        self.inner
            .scan_range(from, to, at)
            .inspect(move |_| {
                calls.scanned.fetch_add(1, Ordering::Relaxed);
            })
            .boxed()
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.calls.deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.calls.range_deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.inner.commit_epoch(epoch)
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}

async fn counting(be: &dyn StateBackend, name: &str) -> (Box<dyn StateHandle>, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    let handle = Counting {
        inner: open(be, name, None).await,
        calls: Arc::clone(&calls),
    };
    (Box::new(handle), calls)
}

/// Design §3 item 4: an eviction is one `delete_range` and no delete per row, whatever the
/// backend; its cost per evicted row, commit included, is printed.
#[tokio::test(flavor = "multi_thread")]
async fn eviction_is_one_range_delete() -> Result<()> {
    const ROWS: i64 = 20_000;
    for (be_name, be) in backends() {
        let (handle, calls) = counting(&*be, "evict").await;
        let mut s = Wide::new(handle, WideKeyLimits::default());
        let k: &[u8] = b"k";
        s.load_headers(&[(g0(), k)]).await?;
        for t in 0..ROWS {
            s.append(g0(), k, &sort_i64(t), payload(9))?;
        }
        s.commit_epoch(EpochId(1)).await?;
        s.load_headers(&[(g0(), k)]).await?;
        calls.take();

        let start = std::time::Instant::now();
        let gone = s.evict_below(g0(), k, &sort_i64(ROWS - 10)).await?;
        let [_, scanned, deletes, range_deletes] = calls.take();
        s.commit_epoch(EpochId(2)).await?;
        let per_row = start.elapsed().as_nanos() / u128::from(gone.max(1));
        println!("{be_name}: {per_row} ns per evicted row");

        assert_eq!(gone, (ROWS - 10).cast_unsigned(), "{be_name}");
        assert_eq!((deletes, range_deletes), (0, 1), "{be_name}");
        // Each evicted row once for the counters, then the first row left.
        let rows = usize::try_from(ROWS).unwrap_or_default();
        assert!(scanned <= rows + 100, "{be_name}: {scanned} entries read");
        s.load_headers(&[(g0(), k)]).await?;
        assert_eq!(all_rows(&s, k, 1 << 20).await.len(), 10, "{be_name}");
    }
    Ok(())
}

/// Design §3 item 9: keys that stop receiving rows are still evicted, through the expiry index.
/// Every key has rows expiring at 100, 200 and 300; one in ten is in the rows form. After each
/// expiry the expired rows are gone, and the work was the expired index entries plus a constant
/// per key; after the last, nothing is left.
#[tokio::test(flavor = "multi_thread")]
async fn idle_keys_expire() -> Result<()> {
    for ((be_name, be), keys) in backends().into_iter().zip([100_000_usize, 2_000]) {
        let (handle, rows_calls) = counting(&*be, "idle").await;
        let mut s = Wide::new(handle, WideKeyLimits::default());
        let (handle, index_calls) = counting(&*be, "idle-index").await;
        let mut index = Index::new(handle, 0..1);
        let name = |i: usize| format!("key-{i:06}").into_bytes();
        let names: Vec<Vec<u8>> = (0..keys).map(name).collect();
        for batch in names.chunks(10_000) {
            let load: Vec<_> = batch.iter().map(|k| (g0(), k.as_slice())).collect();
            s.load_headers(&load).await?;
        }
        for (i, k) in names.iter().enumerate() {
            let len = if i % 10 == 0 { 2_000 } else { 16 };
            for expiry in [100, 200, 300] {
                let value = RowValue {
                    expiry: Some(expiry),
                    ..RowValue::new(Bytes::from(vec![1; len]))
                };
                s.append(g0(), k, &sort_i64(expiry), value)?;
            }
            index.put(g0(), 100, &key_prefix(g0(), S, k)[KEY_HEAD_BYTES..]);
        }
        s.commit_epoch(EpochId(1)).await?;
        index.commit_epoch(EpochId(1)).await?;

        for (epoch, now) in [(2, 50), (3, 100), (4, 200), (5, 300), (6, 400)] {
            rows_calls.take();
            index_calls.take();
            let mut seen = 0;
            loop {
                let due = index.take_expired(now, 4096).await?;
                if due.is_empty() {
                    break;
                }
                seen += due.len();
                let due_keys: Vec<Vec<u8>> = due
                    .iter()
                    .filter_map(|d| take_escaped(&d.rest).map(|(k, _)| k))
                    .collect();
                let load: Vec<_> = due_keys.iter().map(|k| (g0(), k.as_slice())).collect();
                s.load_headers(&load).await?;
                for (d, k) in due.iter().zip(&due_keys) {
                    assert_eq!(s.evict_below(g0(), k, &sort_i64(now + 1)).await?, 1);
                    if let Some(next) = s.header(g0(), k)?.expiry {
                        index.put(d.group, next, &d.rest);
                    }
                }
            }
            s.commit_epoch(EpochId(epoch)).await?;
            index.commit_epoch(EpochId(epoch)).await?;

            let what = format!("{be_name}, time {now}");
            let expires = [100, 200, 300].contains(&now);
            assert_eq!(seen, if expires { keys } else { 0 }, "{what}: keys due");
            let [gets, scanned, deletes, _] = rows_calls.take();
            assert_eq!(gets, seen, "{what}: one header per due key");
            // A rows-form key: its expired row and the one after it to end the scan, then the
            // first row left, which the overlay reads two entries past.
            assert!(scanned <= seen / 10 * 5, "{what}: {scanned} rows read");
            // Header entries of keys that are now empty; never a row.
            let emptied = if now == 300 { keys } else { 0 };
            assert_eq!(deletes, emptied, "{what}: deletes");
            // Each `take_expired` call reads up to a 64 KiB chunk past its limit.
            let [_, index_read, _, _] = index_calls.take();
            assert!(
                index_read <= seen * 2 + 4096,
                "{what}: {index_read} index entries read"
            );
        }

        for part in names.chunks(10_000) {
            let load: Vec<_> = part.iter().map(|k| (g0(), k.as_slice())).collect();
            s.load_headers(&load).await?;
            for k in part {
                let h = s.header(g0(), k)?;
                assert_eq!((h.rows, h.bytes), (0, 0), "{be_name}");
            }
        }
        // Not even a header or an index entry is left in the backend.
        for (name, calls_name) in [("idle", "state"), ("idle-index", "index")] {
            let handle = if name == "idle" {
                s.commit_epoch(EpochId(7)).await?.0
            } else {
                index.commit_epoch(EpochId(7)).await?
            };
            let h = open(&*be, name, Some(&handle)).await;
            let left = h
                .scan_range(KeyRef(&[0, 0]), KeyRef(&[0, 1]), EpochId(u64::MAX))
                .count()
                .await;
            assert_eq!(left, 0, "{be_name}: {calls_name} entries left");
        }
    }
    Ok(())
}

/// Design §3 item 9, `transformWithState` TTL: entries of one key expire at different times, not
/// in sort order, and a map entry renewed before its first expiry survives it and goes at the
/// second. The index has one entry per row: the row key without its group and slot.
#[tokio::test(flavor = "multi_thread")]
async fn ttl_entries_expire_one_by_one() -> Result<()> {
    fn rest(key: &[u8], sort: &[u8], seq: u64) -> Bytes {
        row_key(&key_prefix(g0(), S, key), sort, seq).slice(KEY_HEAD_BYTES..)
    }
    fn ttl(n: u8, expiry: i64) -> RowValue {
        RowValue {
            expiry: Some(expiry),
            ..payload(n)
        }
    }
    let (list, map): (&[u8], &[u8]) = (b"list", b"map");
    for limits in [small(), WideKeyLimits::default()] {
        for (be_name, be) in backends() {
            let mut s = Wide::new(open(&*be, "ttl", None).await, limits);
            let mut index = Index::new(open(&*be, "ttl-index", None).await, 0..1);
            s.load_headers(&[(g0(), list), (g0(), map)]).await?;
            for (i, expiry) in [(0_u8, 300), (1, 100), (2, 200), (3, 100)] {
                let sort = sort_i64(i64::from(i));
                let seq = s.append(g0(), list, &sort, ttl(20 + i, expiry))?;
                index.put(g0(), expiry, &rest(list, &sort, seq));
                // An odd entry has a 300-byte sort, so its row carries a sequence number.
                let sort = map_sort(i);
                s.upsert(g0(), map, &sort, ttl(20 + i, expiry)).await?;
                let row = s.get(g0(), map, &sort).await?;
                let seq = row.map(|r| r.seq).unwrap_or_default();
                index.put(g0(), expiry, &rest(map, &sort, seq));
            }
            s.commit_epoch(EpochId(1)).await?;
            index.commit_epoch(EpochId(1)).await?;

            // At time 50 entry 1 of the map is written again and now expires at 200.
            s.load_headers(&[(g0(), map)]).await?;
            let sort = map_sort(1);
            let old = s.upsert(g0(), map, &sort, ttl(9, 200)).await?;
            let old = old.unwrap_or_else(|| panic!("{be_name}: entry 1 was written"));
            index.delete(g0(), 100, &rest(map, &sort, old.seq));
            index.put(g0(), 200, &rest(map, &sort, old.seq));

            let mut left = Vec::new();
            for (epoch, now) in [(2, 100), (3, 200), (4, 300)] {
                for d in index.take_expired(now, usize::MAX).await? {
                    let Some((key, _)) = take_escaped(&d.rest) else {
                        panic!("index entry without a key");
                    };
                    s.load_headers(&[(g0(), &key)]).await?;
                    let row = all_rows(&s, &key, 1 << 20)
                        .await
                        .into_iter()
                        .find(|r| rest(&key, &r.sort, r.seq) == d.rest);
                    let row = row.unwrap_or_else(|| panic!("{be_name}: expired row exists"));
                    assert_eq!(row.value.expiry, Some(d.expiry), "{be_name}");
                    assert!(s.delete(g0(), &key, &row)?);
                }
                s.commit_epoch(EpochId(epoch)).await?;
                index.commit_epoch(EpochId(epoch)).await?;
                s.load_headers(&[(g0(), list), (g0(), map)]).await?;
                for key in [list, map] {
                    let rows = all_rows(&s, key, 1 << 20).await;
                    let mut expiries: Vec<_> = rows.iter().filter_map(|r| r.value.expiry).collect();
                    expiries.sort_unstable();
                    left.push(expiries);
                }
            }
            let want = [
                vec![200, 300],      // list, at 100
                vec![200, 200, 300], // map: the renewed entry is still there
                vec![300],
                vec![300],
                vec![],
                vec![],
            ];
            assert_eq!(left, want, "{be_name}");
            assert_eq!(s.header(g0(), map).map(|h| h.bytes).ok(), Some(0));
        }
    }
    Ok(())
}

/// Rows-form limits: every row is an entry of its own and none moves back.
fn rows_only() -> WideKeyLimits {
    WideKeyLimits {
        inline_bytes: 0,
        back_inline_bytes: 0,
        ..small()
    }
}

/// An epoch that writes one key many times holds its newest write only.
#[tokio::test(flavor = "multi_thread")]
async fn an_overwritten_key_is_held_once() -> Result<()> {
    for (name, be) in backends() {
        let mut o = Over::new(open(&*be, "o", None).await);
        let key = Bytes::from([&slot_start(g0(), S)[..], &[7]].concat());
        for n in 0..100 {
            o.put(key.clone(), Bytes::from(vec![1; 10 + n]));
        }
        assert_eq!(o.held_bytes(), 5 + 109, "{name}: puts");
        o.delete(key.clone());
        o.delete(key.clone());
        assert_eq!(o.held_bytes(), 5, "{name}: deletes");
        o.put(key.clone(), Bytes::from_static(b"v"));
        assert_eq!(o.held_bytes(), 6, "{name}: put again");
        o.delete_range(&slot_start(g0(), S), &slot_end(g0(), S));
        assert_eq!(o.held_bytes(), 8, "{name}: the range's two bounds");
        o.commit_epoch(EpochId(1)).await?;
        assert_eq!(o.held_bytes(), 0, "{name}: committed");
    }
    Ok(())
}

/// The loaded headers and their inline rows are part of the state's memory figure.
#[tokio::test(flavor = "multi_thread")]
async fn loaded_headers_count_as_memory() -> Result<()> {
    const KEYS: usize = 100;
    const PAYLOAD: usize = 100;
    let names: Vec<String> = (0..KEYS).map(|i| format!("key-{i}")).collect();
    let keys: Vec<(KeyGroup, &[u8])> = names.iter().map(|k| (g0(), k.as_bytes())).collect();
    let value = || RowValue::new(Bytes::from(vec![1; PAYLOAD]));
    for (name, be) in backends() {
        let mut s = Wide::new(open(&*be, "mem", None).await, small());
        assert_eq!(s.memory_bytes(), 0, "{name}: empty");
        s.load_headers(&keys).await?;
        let empty = s.memory_bytes();
        for (g, k) in &keys {
            s.append(*g, k, &sort_i64(1), value())?;
        }
        let full = s.memory_bytes();
        assert!(full >= empty + KEYS * PAYLOAD, "{name}: {empty} to {full}");
        s.commit_epoch(EpochId(1)).await?;
        assert_eq!(s.memory_bytes(), 0, "{name}: committed");

        // Loading counts what the inserts counted, and a change that is undone leaves nothing.
        s.load_headers(&keys).await?;
        assert_eq!(s.memory_bytes(), full, "{name}: loaded");
        s.load_headers(&keys).await?;
        assert_eq!(s.memory_bytes(), full, "{name}: loaded twice");
        let (g, k) = keys[0];
        let seq = s.append(g, k, &sort_i64(2), payload(3))?;
        let rows = all_rows(&s, k, 1).await;
        let row = rows.iter().find(|r| r.seq == seq);
        let row = row.unwrap_or_else(|| panic!("{name}: appended row"));
        assert!(s.delete(g, k, row)?, "{name}: deleted");
        assert_eq!(s.memory_bytes(), full, "{name}: undone");
        assert_eq!(s.evict_below(g, k, &sort_i64(2)).await?, 1, "{name}");
        assert!(s.memory_bytes() <= full - PAYLOAD, "{name}: evicted");
    }
    Ok(())
}

/// A row deleted as it was read before its match leaves no marker behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_row_deletes_its_marker() -> Result<()> {
    let key: &[u8] = b"k";
    for (name, be) in backends() {
        for committed in [false, true] {
            let what = format!("{name}, committed {committed}");
            let ns = format!("stale{committed}");
            let mut s = Wide::new(open(&*be, &ns, None).await, rows_only());
            s.load_headers(&[(g0(), key)]).await?;
            for t in 1..=3 {
                let value = RowValue {
                    expiry: Some(t * 10),
                    ..payload(5)
                };
                s.append(g0(), key, &sort_i64(t), value)?;
            }
            let read = all_rows(&s, key, 1 << 20).await;
            s.set_matched(g0(), key, &read[0])?;
            if committed {
                s.commit_epoch(EpochId(1)).await?;
                s.load_headers(&[(g0(), key)]).await?;
            }
            s.delete(g0(), key, &read[0])?;
            let marker = marker_key(&row_key(
                &key_prefix(g0(), S, key),
                &read[0].sort,
                read[0].seq,
            ));
            // The key's expiry is the first row left, not an empty first chunk's none.
            s.evict_below(g0(), key, &sort_i64(0)).await?;
            assert_eq!(s.header(g0(), key)?.expiry, Some(20), "{what}");
            let (snap, _) = s.commit_epoch(EpochId(2)).await?;
            drop(s);
            let o = Over::new(open(&*be, &ns, Some(&snap)).await);
            assert_eq!(o.get(&marker).await?, None, "{what}: marker left");
        }
    }
    Ok(())
}

/// A chunk that holds a marker alone is not the end of the key's rows.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_row_is_after_a_lone_marker() -> Result<()> {
    let key: &[u8] = b"k";
    for (name, be) in backends() {
        let mut s = Wide::new(open(&*be, "lone", None).await, rows_only());
        s.load_headers(&[(g0(), key)]).await?;
        for t in 1..=2 {
            s.append(g0(), key, &sort_i64(t), payload(5))?;
        }
        let rows = all_rows(&s, key, 1 << 20).await;
        s.delete(g0(), key, &rows[0])?;
        // A mark of the deleted row leaves its marker with no row.
        s.set_matched(g0(), key, &rows[0])?;
        let first = s.first_row(g0(), key).await?;
        assert_eq!(first.as_ref(), Some(&rows[1]), "{name}");
    }
    Ok(())
}

/// A marker with no row does not match the next row at its key, nor outlive the key.
#[tokio::test(flavor = "multi_thread")]
async fn a_lone_marker_is_not_taken_over() -> Result<()> {
    let key: &[u8] = b"k";
    let sort = sort_i64(1);
    for (name, be) in backends() {
        for committed in [false, true] {
            let what = format!("{name}, committed {committed}");
            let ns = format!("over{committed}");
            let limits = WideKeyLimits {
                inline_bytes: 0,
                back_inline_bytes: 0,
                ..small()
            };
            let mut s = Wide::new(open(&*be, &ns, None).await, limits);
            s.load_headers(&[(g0(), key)]).await?;
            // A second row keeps the key when the first is deleted.
            for t in 1..=2 {
                s.upsert(g0(), key, &sort_i64(t), payload(5)).await?;
            }
            let rows = all_rows(&s, key, 1 << 20).await;
            s.delete(g0(), key, &rows[0])?;
            s.set_matched(g0(), key, &rows[0])?;
            if committed {
                s.commit_epoch(EpochId(1)).await?;
                s.load_headers(&[(g0(), key)]).await?;
            }
            assert_eq!(s.upsert(g0(), key, &sort, payload(6)).await?, None);
            let row = s.get(g0(), key, &sort).await?;
            let row = row.unwrap_or_else(|| panic!("{what}: row"));
            assert_eq!(row.value, payload(6), "{what}: not matched");
            // Now the marker of the last row outlives it.
            s.delete(g0(), key, &rows[1])?;
            s.delete(g0(), key, &row)?;
            s.set_matched(g0(), key, &row)?;
            let (snap, _) = s.commit_epoch(EpochId(2)).await?;
            drop(s);
            let o = Over::new(open(&*be, &ns, Some(&snap)).await);
            let marker = marker_key(&row_key(&key_prefix(g0(), S, key), &row.sort, row.seq));
            assert_eq!(o.get(&marker).await?, None, "{what}: marker left");
        }
    }
    Ok(())
}

/// A barrier or an eviction whose read fails changes nothing and can be tried again.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_leaves_the_state_as_it_was() -> Result<()> {
    let key: &[u8] = b"k";
    for (name, be) in backends() {
        let (handle, calls) = counting(&*be, "fail").await;
        let mut s = Wide::new(handle, small());
        s.load_headers(&[(g0(), key)]).await?;
        for t in 0..20 {
            s.append(g0(), key, &sort_i64(t), payload(20))?;
        }
        s.commit_epoch(EpochId(1)).await?;
        s.load_headers(&[(g0(), key)]).await?;
        let before = s.header(g0(), key)?.clone();
        assert!(matches!(before.form, Form::Rows), "{name}: rows form");

        calls.fail_scans.store(true, Ordering::Relaxed);
        let evicted = s.evict_below(g0(), key, &sort_i64(19)).await;
        assert!(evicted.is_err(), "{name}: eviction");
        assert_eq!(s.header(g0(), key)?, &before, "{name}: header");
        calls.fail_scans.store(false, Ordering::Relaxed);
        assert_eq!(all_rows(&s, key, 64).await.len(), 20, "{name}: rows");

        // One row left: the barrier reads it to move it inline.
        assert_eq!(s.evict_below(g0(), key, &sort_i64(19)).await?, 19, "{name}");
        let memory = s.memory_bytes();
        calls.fail_scans.store(true, Ordering::Relaxed);
        assert!(s.barrier().await.is_err(), "{name}: barrier");
        assert_eq!(s.memory_bytes(), memory, "{name}: memory");
        assert_eq!(s.header(g0(), key)?.rows, 1, "{name}: still loaded");
        calls.fail_scans.store(false, Ordering::Relaxed);
        let (_, report) = s.commit_epoch(EpochId(2)).await?;
        assert_eq!(report.moved_inline, 1, "{name}: second try");
        s.load_headers(&[(g0(), key)]).await?;
        assert_eq!(all_rows(&s, key, 64).await.len(), 1, "{name}: one row");
    }
    Ok(())
}

/// The index reports what it holds and buffers, and a flush empties the buffer.
#[tokio::test(flavor = "multi_thread")]
async fn the_expiry_index_reports_its_memory() -> Result<()> {
    for (name, be) in backends() {
        let mut x = Index::new(open(&*be, "xm", None).await, 0..1);
        assert_eq!(x.memory_bytes(), 0, "{name}: empty");
        x.put(g0(), 1, b"abc");
        let written = x.memory_bytes();
        assert!(written >= 2 * 15, "{name}: held and buffered: {written}");
        x.flush().await?;
        assert!(x.memory_bytes() < written, "{name}: flushed");
        x.commit_epoch(EpochId(1)).await?;
        assert_eq!(x.memory_bytes(), 0, "{name}: committed");
    }
    Ok(())
}

/// Taking due entries whose read fails in a later key group removes none of an earlier one's.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_take_removes_nothing() -> Result<()> {
    let g1 = KeyGroup::new(1).unwrap_or_else(|| panic!("key group 1"));
    for (name, be) in backends() {
        let calls = Arc::new(Calls::default());
        let handle = Counting {
            inner: be.open(&ns("xf"), 1, 0..2, &slots(), None).await?,
            calls: Arc::clone(&calls),
        };
        let mut x = Index::new(Box::new(handle), 0..2);
        x.put(g0(), 1, b"a");
        x.put(g1, 2, b"b");
        x.commit_epoch(EpochId(1)).await?;

        calls.good_scans.store(1, Ordering::Relaxed);
        calls.fail_scans.store(true, Ordering::Relaxed);
        assert!(x.take_expired(9, 9).await.is_err(), "{name}: second group");
        assert_eq!(calls.good_scans.load(Ordering::Relaxed), 0, "{name}");
        calls.fail_scans.store(false, Ordering::Relaxed);
        let taken = x.take_expired(9, 9).await?;
        let taken: Vec<_> = taken.iter().map(|e| (e.group, e.expiry)).collect();
        assert_eq!(taken, [(g0(), 1), (g1, 2)], "{name}");
    }
    Ok(())
}

/// A map entry is found among more entries of the same cut sort than one chunk holds, with its
/// matched marker.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_sort_is_found_past_the_first_chunk() -> Result<()> {
    let key: &[u8] = b"map";
    let sort = |n: u16| {
        let mut s = vec![7; 300];
        s.extend_from_slice(&n.to_be_bytes());
        s
    };
    for (name, be) in backends() {
        let mut s = Wide::new(open(&*be, "cut", None).await, rows_only());
        s.load_headers(&[(g0(), key)]).await?;
        for n in 0..400u16 {
            let value = RowValue::new(Bytes::from(n.to_be_bytes().to_vec()));
            assert_eq!(s.upsert(g0(), key, &sort(n), value).await?, None, "{name}");
        }
        for n in [0, 399] {
            let row = s.get(g0(), key, &sort(n)).await?;
            let row = row.unwrap_or_else(|| panic!("{name}: no row {n}"));
            assert_eq!(row.value.payload, n.to_be_bytes().to_vec(), "{name}");
            assert!(!row.value.matched, "{name}: {n}");
            s.set_matched(g0(), key, &row)?;
        }
        s.commit_epoch(EpochId(1)).await?;
        s.load_headers(&[(g0(), key)]).await?;
        for n in 0..400 {
            let row = s.get(g0(), key, &sort(n)).await?;
            let matched = row.map(|r| r.value.matched);
            assert_eq!(matched, Some(n == 0 || n == 399), "{name}: {n}");
        }
        assert_eq!(s.get(g0(), key, &sort(400)).await?, None, "{name}");
    }
    Ok(())
}

/// After an eviction the header's expiry is that of the first remaining row that has one, in
/// both forms.
#[tokio::test(flavor = "multi_thread")]
async fn an_eviction_passes_over_rows_without_an_expiry() -> Result<()> {
    let key: &[u8] = b"k";
    for (name, be) in backends() {
        for (form, limits) in [("rows", rows_only()), ("inline", WideKeyLimits::default())] {
            let mut s = Wide::new(open(&*be, form, None).await, limits);
            s.load_headers(&[(g0(), key)]).await?;
            for (t, expiry) in [(0, Some(50)), (1, None), (2, Some(100)), (3, None)] {
                let value = RowValue {
                    expiry,
                    ..payload(20)
                };
                s.append(g0(), key, &sort_i64(t), value)?;
            }
            for (bound, expiry) in [(0, Some(50)), (1, Some(100)), (3, None)] {
                s.evict_below(g0(), key, &sort_i64(bound)).await?;
                assert_eq!(s.header(g0(), key)?.expiry, expiry, "{name} {form} {bound}");
            }
        }
    }
    Ok(())
}
