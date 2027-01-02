// SPDX-License-Identifier: Apache-2.0
use futures::executor::block_on;
use krishiv_state::{
    MemoryBackend, Restore, StateBackend as _, StateNamespace, StateOperatorId, StateSlots,
    StateSnapshot,
};
use krishiv_types::stream::{EpochId, QueryId};

use super::*;

fn g() -> KeyGroup {
    KeyGroup::new(1).unwrap_or_else(|| unreachable!("valid key group"))
}

type Test = std::result::Result<(), Box<dyn std::error::Error>>;

const ROWS: StateSlot = StateSlot(1);
const EXPIRY: StateSlot = StateSlot(2);

/// A side with the handle its task would own.
struct Task {
    side: KeyFirstSide,
    handle: Box<dyn StateHandle>,
}

impl Task {
    async fn load(&mut self, keys: &[(KeyGroup, &[u8])]) -> Result<()> {
        self.side.load(self.handle.as_ref(), keys).await
    }

    fn store(
        &mut self,
        group: KeyGroup,
        key: &[u8],
        time: i64,
        payload: Bytes,
        matched: bool,
    ) -> Result<()> {
        let handle = self.handle.as_mut();
        self.side.store(handle, group, key, time, payload, matched)
    }

    fn mark_matched(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<()> {
        self.side
            .mark_matched(self.handle.as_mut(), group, key, row)
    }

    fn delete(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<()> {
        self.side.delete(self.handle.as_mut(), group, key, row)
    }

    fn next_seq(&self, group: KeyGroup, key: &[u8]) -> Result<u64> {
        self.side.next_seq(group, key)
    }

    fn unload_headers(&mut self) {
        self.side.unload_headers(self.handle.as_mut());
    }

    async fn spill(&mut self) -> Result<()> {
        self.side.spill(self.handle.as_mut()).await?;
        self.handle.flush().await
    }

    async fn evict_step(
        &mut self,
        watermark: i64,
        limit: usize,
        budget: usize,
    ) -> Result<Option<Evicted>> {
        let handle = self.handle.as_mut();
        self.side.evict_step(handle, watermark, limit, budget).await
    }

    async fn commit(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        self.side.barrier(self.handle.as_mut()).await?;
        let snapshot = self.handle.commit_epoch(epoch).await?;
        self.side.committed();
        Ok(snapshot)
    }
}

/// `inline` 0 gives every key a row per entry from the start.
fn side(
    backend: &MemoryBackend,
    offset: Option<i64>,
    preserved: bool,
    inline: u64,
    from: Option<&StateSnapshot>,
) -> Result<Task> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    };
    let slots = StateSlots::new([ROWS, EXPIRY], []);
    let from = from.map(|s| Restore {
        epoch: s.epoch,
        snapshots: std::slice::from_ref(s),
    });
    let handle = block_on(backend.open(&ns, 1, 0..4, &slots, from))?;
    let expiry = offset.map(|offset| KeyFirstExpiry {
        slot: EXPIRY,
        groups: 0..4,
        offset,
    });
    let limits = WideKeyLimits {
        inline_bytes: inline,
        back_inline_bytes: inline / 4,
        ..WideKeyLimits::default()
    };
    let side = KeyFirstSide::new(ROWS, expiry, preserved, limits, None);
    Ok(Task { side, handle })
}

fn store(side: &mut Task, key: &[u8], times: &[i64]) -> Result<()> {
    block_on(side.load(&[(g(), key)]))?;
    for t in times {
        side.store(g(), key, *t, Bytes::from(t.to_string()), false)?;
    }
    Ok(())
}

/// Every matching row, and the number of chunks.
fn probe(
    side: &Task,
    key: &[u8],
    from: Option<i64>,
    to: Option<i64>,
    budget: usize,
) -> Result<(Vec<Row>, usize)> {
    let (mut out, mut cursor, mut chunks) = (Vec::new(), None, 0);
    loop {
        let (rows, next) =
            block_on(
                side.side
                    .probe(side.handle.as_ref(), g(), key, (from, to), cursor, budget),
            )?;
        out.extend(rows);
        chunks += 1;
        if next.is_none() {
            return Ok((out, chunks));
        }
        cursor = next;
    }
}

fn payloads(rows: &[Row]) -> Vec<&str> {
    rows.iter()
        .map(|r| std::str::from_utf8(&r.value.payload).unwrap_or("?"))
        .collect()
}

fn all(side: &Task, key: &[u8]) -> Result<Vec<String>> {
    let (rows, _) = probe(side, key, None, None, 1 << 20)?;
    Ok(payloads(&rows).into_iter().map(str::to_owned).collect())
}

fn evict(side: &mut Task, watermark: i64, budget: usize) -> Result<Vec<(Bytes, Vec<String>)>> {
    let mut out = Vec::new();
    while let Some(e) = block_on(side.evict_step(watermark, 1, budget))? {
        if !e.rows.is_empty() {
            let rows = payloads(&e.rows).into_iter().map(str::to_owned).collect();
            out.push((e.key, rows));
        }
    }
    Ok(out)
}

#[test]
fn a_probe_reads_its_time_range_in_order() -> Test {
    for inline in [4096, 0] {
        let mut s = side(&MemoryBackend::default(), None, false, inline, None)?;
        store(&mut s, b"k", &[30, -10, 20, 10])?;
        store(&mut s, b"kk", &[15])?;
        for (from, to, want) in [
            (None, None, vec!["-10", "10", "20", "30"]),
            (Some(10), None, vec!["10", "20", "30"]),
            (None, Some(20), vec!["-10", "10", "20"]),
            (Some(11), Some(19), vec![]),
            (Some(10), Some(10), vec!["10"]),
        ] {
            let (rows, _) = probe(&s, b"k", from, to, 1 << 20)?;
            assert_eq!(payloads(&rows), want, "inline {inline}, {from:?}..={to:?}");
        }
    }
    Ok(())
}

#[test]
fn a_wide_key_is_probed_in_chunks() -> Test {
    let mut s = side(&MemoryBackend::default(), None, false, 0, None)?;
    let times: Vec<i64> = (0..100).collect();
    store(&mut s, b"k", &times)?;
    let (rows, chunks) = probe(&s, b"k", Some(5), Some(90), 64)?;
    assert_eq!(rows.len(), 86);
    assert!(chunks > 5, "{chunks} chunks");
    Ok(())
}

#[test]
fn rows_expire_at_time_plus_offset() -> Test {
    for inline in [4096, 0] {
        // The later row comes first, so the index entry of the key has to move back.
        let mut s = side(&MemoryBackend::default(), Some(5), false, inline, None)?;
        store(&mut s, b"a", &[20, 10, 30])?;
        store(&mut s, b"b", &[12])?;
        assert!(evict(&mut s, 14, 64)?.is_empty());
        assert_eq!(all(&s, b"a")?, ["10", "20", "30"], "inline {inline}");
        evict(&mut s, 15, 64)?;
        assert_eq!(all(&s, b"a")?, ["20", "30"], "inline {inline}");
        assert_eq!(all(&s, b"b")?, ["12"]);
        // The entry went back to the index at the next row.
        evict(&mut s, 25, 64)?;
        assert_eq!(all(&s, b"a")?, ["30"], "inline {inline}");
        assert!(all(&s, b"b")?.is_empty());
        evict(&mut s, 35, 64)?;
        assert!(all(&s, b"a")?.is_empty());
    }
    Ok(())
}

#[test]
fn a_preserved_side_returns_unmatched_rows_once() -> Test {
    for inline in [1 << 20, 0] {
        let mut s = side(&MemoryBackend::default(), Some(0), true, inline, None)?;
        let times: Vec<i64> = (0..60).collect();
        store(&mut s, b"k", &times)?;
        store(&mut s, b"m", &[3])?;
        for row in probe(&s, b"k", None, Some(9), 1 << 20)?.0 {
            s.mark_matched(g(), b"k", &row)?;
        }
        for row in probe(&s, b"m", None, None, 1 << 20)?.0 {
            s.mark_matched(g(), b"m", &row)?;
        }
        let out = evict(&mut s, 49, 64)?;
        assert!(out.iter().all(|(key, _)| key.as_ref() == b"k"));
        if inline == 0 {
            assert!(out.len() > 3, "{} chunks", out.len());
        }
        let got: Vec<String> = out.into_iter().flat_map(|(_, rows)| rows).collect();
        let want: Vec<String> = (10..50).map(|t: i64| t.to_string()).collect();
        assert_eq!(got, want, "inline {inline}");
        assert_eq!(all(&s, b"k")?.len(), 10);
        assert!(evict(&mut s, 49, 64)?.is_empty());
    }
    Ok(())
}

#[test]
fn nothing_changes_between_eviction_steps() -> Test {
    let mut s = side(&MemoryBackend::default(), Some(0), true, 0, None)?;
    store(&mut s, b"k", &(0..50).collect::<Vec<_>>())?;
    assert!(block_on(s.evict_step(100, 8, 64))?.is_some());
    assert!(s.store(g(), b"k", 200, Bytes::new(), false).is_err());
    assert!(block_on(s.commit(EpochId(1))).is_err());
    evict(&mut s, 100, 64)?;
    s.store(g(), b"k", 200, Bytes::from_static(b"200"), false)?;
    assert_eq!(all(&s, b"k")?, ["200"]);
    assert_eq!(evict(&mut s, 200, 64)?.len(), 1);
    // A watermark that moves in the middle is refused.
    store(&mut s, b"k", &(0..50).collect::<Vec<_>>())?;
    assert!(block_on(s.evict_step(300, 8, 64))?.is_some());
    assert!(block_on(s.evict_step(301, 8, 64)).is_err());
    Ok(())
}

#[test]
fn deleted_rows_leave_no_index_entry() -> Test {
    for inline in [4096, 0] {
        let mut s = side(&MemoryBackend::default(), Some(0), true, inline, None)?;
        store(&mut s, b"k", &[1, 2])?;
        for row in probe(&s, b"k", None, None, 1 << 20)?.0 {
            s.delete(g(), b"k", &row)?;
        }
        assert!(all(&s, b"k")?.is_empty());
        if let Some(e) = &mut s.side.expiry {
            assert!(
                block_on(e.index.take_expired(s.handle.as_mut(), 100, 10))?.is_empty(),
                "inline {inline}"
            );
        }
        store(&mut s, b"k", &[7])?;
        assert_eq!(evict(&mut s, 7, 64)?.len(), 1);
    }
    Ok(())
}

#[test]
fn extreme_times_and_offsets() -> Test {
    // A side without a bound never expires.
    let mut s = side(&MemoryBackend::default(), None, true, 0, None)?;
    store(&mut s, b"k", &[i64::MIN, i64::MAX])?;
    assert!(evict(&mut s, i64::MAX, 64)?.is_empty());
    assert_eq!(all(&s, b"k")?.len(), 2);
    // An expiry past the last timestamp is never reached, one before the first always is.
    let mut s = side(&MemoryBackend::default(), Some(10), true, 0, None)?;
    store(&mut s, b"k", &[i64::MIN, i64::MAX - 10, i64::MAX])?;
    assert!(evict(&mut s, i64::MIN + 9, 64)?.is_empty());
    assert_eq!(evict(&mut s, i64::MAX, 64)?.len(), 1);
    assert_eq!(all(&s, b"k")?.len(), 2);
    let mut s = side(&MemoryBackend::default(), Some(-10), true, 0, None)?;
    store(&mut s, b"k", &[i64::MIN, i64::MAX - 1])?;
    assert_eq!(evict(&mut s, i64::MIN, 64)?.len(), 1);
    assert_eq!(evict(&mut s, i64::MAX, 64)?.len(), 1);
    assert!(all(&s, b"k")?.is_empty());
    Ok(())
}

#[test]
fn a_row_without_an_event_time_never_expires() -> Test {
    for inline in [4096, 0] {
        for offset in [-10, 0, 10] {
            let mut s = side(&MemoryBackend::default(), Some(offset), true, inline, None)?;
            store(&mut s, b"k", &[NULL_TIME, 5])?;
            store(&mut s, b"n", &[NULL_TIME])?;
            assert_eq!(evict(&mut s, i64::MAX, 64)?.len(), 1, "offset {offset}");
            assert_eq!(all(&s, b"k")?, [NULL_TIME.to_string()]);
            assert_eq!(all(&s, b"n")?, [NULL_TIME.to_string()]);
            let (rows, _) = probe(&s, b"k", None, Some(NULL_TIME - 1), 1 << 20)?;
            assert!(rows.is_empty());
        }
    }
    Ok(())
}

#[test]
fn a_restart_goes_on_from_the_snapshot() -> Test {
    for inline in [4096, 0] {
        let backend = MemoryBackend::default();
        let mut s = side(&backend, Some(5), true, inline, None)?;
        store(&mut s, b"k", &[10, 20])?;
        for row in probe(&s, b"k", None, Some(10), 1 << 20)?.0 {
            s.mark_matched(g(), b"k", &row)?;
        }
        let snapshot = block_on(s.commit(EpochId(1)))?;
        let mut s = side(&backend, Some(5), true, inline, Some(&snapshot))?;
        store(&mut s, b"k", &[15])?;
        let got: Vec<_> = evict(&mut s, 20, 1 << 20)?;
        assert_eq!(got, [(Bytes::from_static(b"k"), vec!["15".to_owned()])]);
        assert_eq!(all(&s, b"k")?, ["20"], "inline {inline}");
        block_on(s.spill())?;
        assert!(s.side.memory_bytes() > 0);
    }
    Ok(())
}

/// A row stored as matched is not returned when it expires, a step says how many rows it read and removed, and
/// headers unloaded in the middle of an epoch are read again.
#[test]
fn steps_count_their_rows_and_skip_matched_ones() -> Test {
    for inline in [4096, 0] {
        let mut s = side(&MemoryBackend::default(), Some(0), true, inline, None)?;
        store(&mut s, b"k", &[1, 2, 50])?;
        let next = s.next_seq(g(), b"k")?;
        s.store(g(), b"k", 3, Bytes::from_static(b"3"), true)?;
        assert_eq!(s.next_seq(g(), b"k")?, next + 1);
        s.unload_headers();
        assert!(s.next_seq(g(), b"k").is_err());
        block_on(s.load(&[(g(), b"k")]))?;
        let (mut rows, mut scanned, mut removed) = (Vec::new(), 0, 0);
        while let Some(step) = block_on(s.evict_step(10, 8, 1 << 20))? {
            rows.extend(step.rows);
            scanned += step.scanned;
            removed += step.removed;
        }
        assert_eq!(payloads(&rows), ["1", "2"], "inline {inline}");
        assert_eq!((scanned, removed), (4, 3), "inline {inline}");
        assert_eq!(all(&s, b"k")?, ["50"]);
    }
    Ok(())
}

/// A spill between two steps of an eviction forgets no key the next step goes on with.
#[test]
fn an_eviction_goes_on_after_a_spill() -> Test {
    for preserved in [false, true] {
        let mut s = side(&MemoryBackend::default(), Some(0), preserved, 4096, None)?;
        store(&mut s, b"a", &[1, 50])?;
        store(&mut s, b"b", &[2, 60])?;
        // One key whose rows take several steps when they are returned.
        let mut wide = side(&MemoryBackend::default(), Some(0), preserved, 0, None)?;
        store(&mut wide, b"w", &(0..60).collect::<Vec<_>>())?;
        for (task, most) in [(&mut s, 1), (&mut wide, 64)] {
            let (mut steps, mut returned) = (0, 0);
            while let Some(step) = block_on(task.evict_step(40, 2, most))? {
                returned += step.rows.len();
                steps += 1;
                block_on(task.spill())?;
            }
            // One step removes all of a key's rows unless they are returned.
            let least = if most == 1 || preserved { 2 } else { 1 };
            assert!(steps >= least, "{steps} steps, preserved {preserved}");
            let expired = if most == 1 { 2 } else { 41 };
            assert_eq!(returned, if preserved { expired } else { 0 });
        }
        block_on(s.load(&[(g(), b"a"), (g(), b"b")]))?;
        block_on(wide.load(&[(g(), b"w")]))?;
        assert_eq!(all(&s, b"a")?, ["50"]);
        assert_eq!(all(&s, b"b")?, ["60"]);
        assert_eq!(all(&wide, b"w")?.len(), 19, "preserved {preserved}");
    }
    Ok(())
}
