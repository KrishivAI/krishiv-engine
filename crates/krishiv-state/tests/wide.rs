// SPDX-License-Identifier: Apache-2.0
//! `krishiv_state::wide` (0.4 S8) over every backend (Memory and SlateDb): a proptest against a
//! plain model, through `EpochOnly` barriers, commits and restores, with limits small enough that
//! keys move between the inline and rows forms; and the S8 §3 acceptance cases.

#![cfg(feature = "slatedb")]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;

use bytes::Bytes;
use krishiv_state::wide::encode::{
    header_key, key_prefix, marker_key, row_key, sort_bytes, sort_i64,
};
use krishiv_state::wide::{ExpiryIndex, Form, Header, Row, RowValue, WideKeyLimits, WideKeyState};
use krishiv_state::{
    KeyGroup, MemoryBackend, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use proptest::prelude::*;

fn ns(name: &str) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(9),
        name: Arc::from(name),
    }
}

fn g0() -> KeyGroup {
    KeyGroup::new(0).unwrap_or_else(|| unreachable!("valid key group"))
}

fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    vec![
        ("memory", Arc::new(MemoryBackend::new())),
        (
            "slatedb",
            Arc::new(SlateDbBackend::new(
                store,
                Path::from("w"),
                &SlateDbOptions::default(),
            )),
        ),
    ]
}

async fn open(
    be: &dyn StateBackend,
    name: &str,
    from: Option<&StateSnapshot>,
) -> Box<dyn StateHandle> {
    be.open(&ns(name), 0..1, from)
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

async fn load(s: &mut WideKeyState) {
    let keys: Vec<(KeyGroup, &[u8])> = KEYS.iter().map(|k| (g0(), *k)).collect();
    s.load_headers(&keys)
        .await
        .unwrap_or_else(|e| panic!("load: {e}"));
}

/// Every row of a key, read in chunks of `budget` bytes.
async fn all_rows(s: &WideKeyState, key: &[u8], budget: usize) -> Vec<Row> {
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

async fn check(s: &mut WideKeyState, model: &Model, at: &str) -> Result<(), String> {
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

async fn run_model(be: &dyn StateBackend, steps: &[Step]) -> Result<(), String> {
    let mut s = WideKeyState::new(open(be, "m", None).await, small());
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
                if had.is_some() != old.is_some() {
                    return Err(format!("{at}: old {old:?} vs model {had:?}"));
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
                    let r = &rows[usize::from(i) % rows.len()];
                    s.delete(g0(), KEYS[k], r).map_err(|e| e.to_string())?;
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
                    s = WideKeyState::new(open(be, "m", Some(&snap)).await, small());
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
        for (name, be) in backends() {
            let r = rt.block_on(run_model(&*be, &steps));
            prop_assert!(r.is_ok(), "{}: {:?}", name, r);
        }
    }
}

fn form(s: &WideKeyState, key: &[u8]) -> &'static str {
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
        let mut s = WideKeyState::new(open(&*be, "h", None).await, small());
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
        let mut s = WideKeyState::new(open(&*be, "e", None).await, small());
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
        let mut s = WideKeyState::new(open(&*be, "e", Some(&snap)).await, small());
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
        let mut s = WideKeyState::new(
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
    let mut s = WideKeyState::new(open(&be, "r", None).await, small());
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
    let r = s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(r.wide.len(), 1);
    assert_eq!(r.wide.first().map(|w| w.rows), Some(12));
    assert_eq!(
        r.hot
            .first()
            .map(|h| (h.key.clone(), h.count))
            .map(|(_, c)| c),
        Some(12)
    );
    assert_eq!(r.hot.len(), 2);
    let r = s.barrier().await.unwrap_or_else(|e| panic!("{e}"));
    assert!(
        r.hot.is_empty() && r.wide.is_empty(),
        "counters reset per barrier"
    );
}

/// Design D5: the expiry index returns what is due, per key group, across a commit and restore.
#[tokio::test(flavor = "multi_thread")]
async fn expiry_index_returns_due_keys() {
    for (name, be) in backends() {
        let mut x = ExpiryIndex::new(open(&*be, "x", None).await, 0..1);
        x.put(g0(), -5, b"a");
        x.put(g0(), 10, b"b");
        x.put(g0(), 20, b"c");
        // TTL renewal: b's expiry moves from 10 to 30.
        x.delete(g0(), 10, b"b");
        x.put(g0(), 30, b"b");
        let due = |v: Vec<krishiv_state::wide::Expired>| -> Vec<(i64, Vec<u8>)> {
            v.into_iter().map(|e| (e.expiry, e.rest.to_vec())).collect()
        };
        let got = due(x.expired(20, 100).await.unwrap_or_else(|e| panic!("{e}")));
        assert_eq!(
            got,
            vec![(-5, b"a".to_vec()), (20, b"c".to_vec())],
            "{name}"
        );
        let snap = x
            .commit_epoch(EpochId(1))
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let x = ExpiryIndex::new(open(&*be, "x", Some(&snap)).await, 0..1);
        let got = due(x
            .expired(i64::MAX, 1)
            .await
            .unwrap_or_else(|e| panic!("{e}")));
        assert_eq!(got, vec![(-5, b"a".to_vec())], "{name}: limit");
        let got = due(x
            .expired(i64::MAX, 100)
            .await
            .unwrap_or_else(|e| panic!("{e}")));
        assert_eq!(got.len(), 3, "{name}");
    }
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
fn key_layout_v1_bytes() {
    let g = KeyGroup::new(3).unwrap_or_else(|| unreachable!("valid key group"));
    let prefix = key_prefix(g, b"a\0b");
    assert_eq!(hex(&prefix), "00036100ff620001");
    assert_eq!(hex(&header_key(g, b"a\0b")), "00036100ff62000100");
    let row = row_key(&prefix, &sort_i64(1), 5);
    assert_eq!(
        hex(&row),
        "00036100ff6200010180000000000000010000000000000005"
    );
    assert_eq!(
        hex(&marker_key(&row)),
        "00036100ff620001018000000000000001000000000000000501"
    );
    let long = row_key(&prefix, &[7; 300], 9);
    assert_eq!(
        long.len(),
        prefix.len() + 1 + 256 + 8,
        "sort cut at 256 bytes"
    );
}

/// Design §3 item 3 (the state layer's part; the 2 GB run is the operator's): one key grows to
/// ~20 MB over 20 epochs while the state holds only the epoch's own writes, and a chunked read
/// of the whole key stays within its budget plus one row.
#[tokio::test(flavor = "multi_thread")]
async fn one_wide_key_in_bounded_memory() {
    const EPOCHS: i64 = 20;
    const PER_EPOCH: i64 = 5_000;
    const BUDGET: usize = 64 * 1024;
    let be = MemoryBackend::new();
    let mut s = WideKeyState::new(open(&be, "big", None).await, WideKeyLimits::default());
    let k: &[u8] = b"hot";
    let value = Bytes::from(vec![5u8; 200]);
    let mut peak = 0;
    for e in 0..EPOCHS {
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
    let total = EPOCHS * PER_EPOCH;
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
}
