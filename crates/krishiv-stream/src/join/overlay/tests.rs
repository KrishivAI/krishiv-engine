// SPDX-License-Identifier: Apache-2.0
//! The overlay against a plain map: whatever is committed and whatever waits, a read shows the last write of each key.

use std::sync::Arc;

use krishiv_state::{MemoryBackend, StateBackend, StateNamespace, StateOperatorId};
use krishiv_types::stream::QueryId;

use super::*;

const LATEST: EpochId = EpochId(u64::MAX);

fn b(s: &str) -> Bytes {
    // Key group 0, then the text.
    Bytes::from([&[0, 0], s.as_bytes()].concat())
}

async fn handle(backend: &MemoryBackend) -> Box<dyn StateHandle> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
        name: Arc::from("join_l"),
    };
    backend.open(&ns, 0..1, None).await.expect("a handle")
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
                .map(|(k, v)| format!("{}={}", k[2..].escape_ascii(), v.escape_ascii()))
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
    overlay.delete_range(b("b"), b("d"));
    overlay.put(b("c"), Bytes::from_static(b"3"));
    let want = [["a=1", "c=3", "d=1"]];
    assert_eq!(read_all(&overlay, &*state, "", usize::MAX).await, want);

    overlay.drain_into(&mut *state);
    assert!(overlay.is_empty());
    assert_eq!(overlay.held_bytes(), 0);
    state.commit_epoch(EpochId(2)).await.expect("a commit");
    assert_eq!(read_all(&overlay, &*state, "", usize::MAX).await, want);
}

#[test]
fn range_deletes_merge() {
    let mut overlay = Overlay::default();
    overlay.delete_range(b("b"), b("c"));
    overlay.delete_range(b("e"), b("f"));
    overlay.delete_range(b("h"), b("i"));
    overlay.delete_range(b("c"), b("e"));
    overlay.delete_range(b("g"), b("g"));
    let got: Vec<_> = overlay.ranges.clone().into_iter().collect();
    assert_eq!(got, [(b("b"), b("f")), (b("h"), b("i"))]);
    overlay.delete_range(b("a"), b("z"));
    assert_eq!(overlay.ranges.len(), 1);
    assert_eq!(overlay.held, cost(&b("a"), Some(&b("z"))));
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

#[test]
fn forgotten_writes_leave_nothing() {
    let mut overlay = Overlay::default();
    overlay.put(b("a"), Bytes::from_static(b"1"));
    overlay.put(b("a"), Bytes::from_static(b"22"));
    assert_eq!(overlay.held_bytes(), ENTRY_OVERHEAD + 3 + 2);
    overlay.forget(&b("a"));
    assert!(overlay.is_empty());
    assert_eq!(overlay.held_bytes(), 0);
}
