// SPDX-License-Identifier: Apache-2.0
//! The overlay against a plain map: whatever is committed and whatever waits, a read shows the last write of each key.

use krishiv_state::{
    MemoryBackend, StateBackend, StateNamespace, StateOperatorId, StateSlot, StateSlots,
};
use krishiv_types::stream::QueryId;

use super::*;

const LATEST: EpochId = EpochId(u64::MAX);

fn b(s: &str) -> Bytes {
    // Key group 0 and slot 6, then the text.
    Bytes::from([&[0, 0, 0, 6], s.as_bytes()].concat())
}

async fn handle(backend: &MemoryBackend) -> Box<dyn StateHandle> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    };
    let slots = StateSlots::new([StateSlot(6)], []);
    let handle = backend.open(&ns, 0, 0..1, &slots, None).await;
    handle.expect("a handle")
}

async fn committed(rows: &[(&str, &str)]) -> Box<dyn StateHandle> {
    let mut state = handle(&MemoryBackend::new()).await;
    for (key, value) in rows {
        state.put(b(key), Bytes::from((*value).to_owned()));
    }
    state.commit_epoch(EpochId(1)).await.expect("a commit");
    state
}

/// Keys and values of the span, read in slices of `budget` bytes.
async fn read_all(
    overlay: &Overlay,
    state: &dyn StateHandle,
    committed_from: &str,
    budget: usize,
) -> Vec<Vec<String>> {
    let (mut from, to, committed_from) = (b(""), b("~"), b(committed_from));
    let mut slices = Vec::new();
    loop {
        let at_span = Span {
            from: &from,
            to: &to,
            committed_from: &committed_from,
        };
        let chunk = overlay
            .read(state, LATEST, at_span, budget)
            .await
            .expect("a read");
        slices.push(
            chunk
                .entries
                .iter()
                .map(|(k, v)| format!("{}={}", k[4..].escape_ascii(), v.escape_ascii()))
                .collect(),
        );
        match chunk.next {
            Some(next) => from = next,
            None => return slices,
        }
    }
}

#[tokio::test]
async fn own_writes_win_over_committed_ones() {
    let state = committed(&[("a", "1"), ("b", "1"), ("c", "1"), ("e", "1")]).await;
    let mut overlay = Overlay::default();
    overlay.put(b("b"), Bytes::from_static(b"2"));
    overlay.delete(b("c"));
    overlay.put(b("d"), Bytes::from_static(b"2"));
    let got = read_all(&overlay, &*state, "", usize::MAX).await;
    assert_eq!(got, [["a=1", "b=2", "d=2", "e=1"]]);
}

#[tokio::test]
async fn a_put_after_a_range_delete_stands() {
    let mut state = committed(&[("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")]).await;
    let mut overlay = Overlay::default();
    overlay.put(b("bb"), Bytes::from_static(b"2"));
    overlay.forget_range(&b("b"), &b("d"));
    overlay.put(b("c"), Bytes::from_static(b"3"));

    state.delete_range(KeyRef(&b("b")), KeyRef(&b("d")));
    overlay.drain_into(&mut *state).await.expect("a drain");
    assert!(overlay.is_empty());
    assert_eq!(overlay.held_bytes(), 0);
    state.commit_epoch(EpochId(2)).await.expect("a commit");
    let got = read_all(&overlay, &*state, "", usize::MAX).await;
    assert_eq!(got, [["a=1", "c=3", "d=1"]]);
}

#[tokio::test]
async fn a_long_drain_flushes_on_its_way() {
    let mut state = committed(&[]).await;
    let mut overlay = Overlay::default();
    for i in 0..40 {
        overlay.put(b(&format!("k{i:02}")), Bytes::from(vec![b'x'; 100_000]));
    }
    overlay.drain_into(&mut *state).await.expect("a drain");
    let buffered = state.buffered_bytes();
    assert!(buffered < 1 << 20, "{buffered} bytes still in the handle");
    let before = read_all(&overlay, &*state, "", usize::MAX).await;
    assert!(before.iter().all(Vec::is_empty), "seen before the commit");
    state.commit_epoch(EpochId(2)).await.expect("a commit");
    let after = read_all(&overlay, &*state, "", usize::MAX).await;
    assert_eq!(after.iter().map(Vec::len).sum::<usize>(), 40);
}

#[test]
fn a_forgotten_range_ends_before_its_end() {
    let mut overlay = Overlay::default();
    for key in ["a", "b", "bb", "c"] {
        overlay.put(b(key), Bytes::from_static(b"1"));
    }
    overlay.forget_range(&b("c"), &b("b"));
    overlay.forget_range(&b("b"), &b("b"));
    assert_eq!(overlay.points.len(), 4);
    overlay.forget_range(&b("b"), &b("c"));
    let left: Vec<_> = overlay.points.keys().cloned().collect();
    assert_eq!(left, [b("a"), b("c")]);
    assert_eq!(overlay.held_bytes(), 2 * (ENTRY_OVERHEAD + 5 + 1));
}

#[tokio::test]
async fn evicted_bound_limits_the_committed_scan_only() {
    let state = committed(&[("a", "1"), ("c", "1")]).await;
    let mut overlay = Overlay::default();
    overlay.put(b("b"), Bytes::from_static(b"2"));
    let got = read_all(&overlay, &*state, "c", usize::MAX).await;
    assert_eq!(got, [["b=2", "c=1"]]);
    let got = read_all(&overlay, &*state, "~~", usize::MAX).await;
    assert_eq!(got, [["b=2"]]);
}

#[tokio::test]
async fn a_slice_keeps_a_row_with_its_marker() {
    let state = committed(&[("a", "1"), ("b", "1"), ("c", "1")]).await;
    let mut overlay = Overlay::default();
    overlay.put(b("a\u{1}"), Bytes::new());
    overlay.put(b("c\u{1}"), Bytes::new());
    let got = read_all(&overlay, &*state, "", 1).await;
    assert_eq!(
        got,
        [vec!["a=1", "a\\x01="], vec!["b=1"], vec!["c=1", "c\\x01="]]
    );
}

#[tokio::test]
async fn deleted_rows_use_up_a_slice() {
    let state = committed(&[("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")]).await;
    let mut overlay = Overlay::default();
    for key in ["a", "b", "c"] {
        overlay.delete(b(key));
    }
    let got = read_all(&overlay, &*state, "", 1).await;
    assert!(got.len() > 2, "{got:?}");
    assert_eq!(got.concat(), ["d=1"]);
    assert_eq!(read_all(&overlay, &*state, "", usize::MAX).await, [["d=1"]]);
}

#[test]
fn forgotten_writes_leave_nothing() {
    let mut overlay = Overlay::default();
    overlay.put(b("a"), Bytes::from_static(b"1"));
    overlay.put(b("a"), Bytes::from_static(b"22"));
    assert_eq!(overlay.held_bytes(), ENTRY_OVERHEAD + 5 + 2);
    overlay.forget(&b("a"));
    assert!(overlay.is_empty());
    assert_eq!(overlay.held_bytes(), 0);
}

#[test]
fn a_point_lookup_tells_a_waiting_delete_from_no_write() {
    let mut overlay = Overlay::default();
    overlay.put(b("a"), Bytes::from_static(b"1"));
    overlay.delete(b("d"));
    assert_eq!(overlay.get(&b("a")), Some(Some(&Bytes::from_static(b"1"))));
    assert_eq!(overlay.get(&b("d")), Some(None));
    assert_eq!(overlay.get(&b("x")), None);
    overlay.forget(&b("d"));
    assert_eq!(overlay.get(&b("d")), None);
}

#[tokio::test]
async fn a_read_within_its_budget_stops_before_the_row_that_passes_it() {
    let state = committed(&[("a", "1"), ("b", "123456"), ("c", "1")]).await;
    let mut overlay = Overlay::default();
    overlay.put(b("a\u{1}"), Bytes::new());
    overlay.put(b("c"), Bytes::from_static(b"2"));
    let (from, to) = (b(""), b("~"));
    let at_span = Span {
        from: &from,
        to: &to,
        committed_from: &from,
    };
    // `a` takes 6 bytes and its marker 6, `b` 11 and room for a marker 6, `c` 6, the entry it hides 6 and a marker 6.
    for (budget, read, next) in [
        (0, 0, Some("a")),
        (11, 0, Some("a")),
        (12, 12, Some("b")),
        (28, 12, Some("b")),
        (29, 23, Some("c")),
        (40, 23, Some("c")),
        (41, 35, None),
    ] {
        let chunk = overlay.read_within(&*state, LATEST, at_span, budget).await;
        let chunk = chunk.expect("a read");
        assert_eq!(chunk.read, read, "budget {budget}");
        assert_eq!(chunk.next, next.map(b), "budget {budget}");
    }
}
