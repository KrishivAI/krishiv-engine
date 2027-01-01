// SPDX-License-Identifier: Apache-2.0
//! Tests of the state soak's support (`benches/support/`).

#[path = "../benches/support/mod.rs"]
#[expect(dead_code, reason = "the tests use a part of the bench's support")]
mod support;

use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use support::reads::Reads;
use support::reference::{Reference, Scan, Seen};
use support::store::{Latency, SoakStore};
use support::{Event, Hist, event, index};

#[test]
fn the_generator_is_deterministic_per_seed() {
    let stream = |seed| (0..10_000).map(|i| event(seed, i)).collect::<Vec<_>>();
    assert_eq!(stream(1), stream(1));
    assert_ne!(stream(1), stream(2));
    let s = stream(1);
    let count = |f: fn(&Event) -> bool| s.iter().filter(|e| f(e)).count();
    assert_eq!(count(|e| matches!(e, Event::Person { .. })), 200);
    assert_eq!(count(|e| matches!(e, Event::Auction { .. })), 600);
    assert_eq!(count(|e| matches!(e, Event::Bid { .. })), 9_200);
}

#[test]
fn each_query_is_offered_only_the_events_it_reads() {
    for k in 0..10_000 {
        assert!(matches!(event(1, index(true, k)), Event::Bid { .. }));
        assert!(!matches!(event(1, index(false, k)), Event::Bid { .. }));
        assert!(index(true, k) < index(true, k + 1));
        assert!(index(false, k) < index(false, k + 1));
    }
}

#[tokio::test]
async fn the_store_counts_a_scripted_sequence() {
    let store = SoakStore::new(Arc::new(InMemory::new()), Latency::new(0.0));
    let sst = Path::from("a/compacted/1.sst");
    let manifest = Path::from("a/manifest/1.manifest");
    store
        .put(&sst, PutPayload::from_static(b"0123456789"))
        .await
        .unwrap();
    store
        .put(&manifest, PutPayload::from_static(b"abc"))
        .await
        .unwrap();
    store.get(&sst).await.unwrap();
    store.get_range(&sst, 0..4).await.unwrap();
    store.head(&sst).await.unwrap();
    let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(listed.len(), 2);
    store.delete(&sst).await.unwrap();
    let c = store.counters().counts();
    // put, get, range get, head, list, delete, copy
    assert_eq!(c.requests, [2, 1, 1, 1, 1, 1, 0]);
    // wal, compacted, manifest, other
    assert_eq!(c.put_bytes, [0, 10, 3, 0]);
    assert_eq!(c.get_bytes, 14);
    assert_eq!(c.freed_bytes, 10);
    // A sibling holds the same objects and counts for itself.
    let sibling = store.sibling();
    let left: Vec<_> = sibling.list(None).collect().await;
    assert_eq!(left.len(), 1);
    assert_eq!(sibling.counters().counts().requests, [0, 0, 0, 0, 1, 0, 0]);
    assert_eq!(store.counters().counts(), c);
}

#[test]
fn the_latency_model_has_its_quantiles() {
    let model = Latency::new(1.0);
    for (kind, p50, p99) in [(1, 15.0, 60.0), (0, 30.0, 120.0), (4, 30.0, 30.0)] {
        let mut ms: Vec<f64> = (0..100_000)
            .map(|_| model.sample(kind).as_secs_f64() * 1_000.0)
            .collect();
        ms.sort_by(f64::total_cmp);
        for (at, want) in [(50_000, p50), (99_000, p99)] {
            let got: f64 = ms[at];
            assert!((got / want - 1.0).abs() < 0.05, "kind {kind}: {got} {want}");
        }
    }
}

#[test]
fn a_queued_epoch_charges_its_wait_to_its_events() {
    let (mut close, mut scheduled) = (Hist::default(), Hist::default());
    // Nine epochs on time (10 ms), one that waited 3 s behind a slow one.
    for _ in 0..9 {
        Hist::charge(&mut close, &mut scheduled, 10_000, 1_000, 1_000_000);
    }
    Hist::charge(&mut close, &mut scheduled, 3_000_000, 1_000, 1_000_000);
    let near = |got: f64, want: f64| assert!((got / want - 1.0).abs() < 0.02, "{got} {want}");
    near(close.quantile_ms(0.5), 10.0);
    near(close.quantile_ms(0.99), 3_000.0);
    near(close.max_ms(), 3_000.0);
    near(scheduled.quantile_ms(0.999), 3_990.0);
    near(scheduled.quantile_ms(0.45), 510.0);
}

#[test]
fn the_reference_finds_every_kind_of_wrong_row() {
    let b = Bytes::from_static;
    let mut reference = Reference::default();
    for (key, value) in [(b"a", b"1"), (b"b", b"2"), (b"c", b"3"), (b"d", b"4")] {
        reference.put(b(key), b(value));
    }
    reference.retain(|key| key != b"d");
    let get = |key: &'static [u8], value: Option<&'static [u8]>| Seen {
        gets: vec![(b(key), value.map(b))],
        scans: Vec::new(),
    };
    let scan = |rows: &[(&'static [u8], &'static [u8])]| Seen {
        gets: Vec::new(),
        scans: vec![Scan {
            from: b(b"a"),
            to: b(b"c"),
            rows: rows.iter().map(|(k, v)| (b(k), b(v))).collect(),
        }],
    };
    for right in [
        get(b"a", Some(b"1")),
        get(b"d", None),
        scan(&[(b"a", b"1"), (b"b", b"2")]),
    ] {
        reference.check(&right).unwrap();
    }
    assert_eq!(reference.compared(), 4);
    for (what, wrong) in [
        ("missing row", get(b"a", None)),
        ("other value", get(b"a", Some(b"2"))),
        ("deleted row", get(b"d", Some(b"4"))),
        ("short scan", scan(&[(b"a", b"1")])),
        ("scan without its first row", scan(&[(b"b", b"2")])),
        (
            "scan past its end",
            scan(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]),
        ),
        (
            "scan with a wrong value",
            scan(&[(b"a", b"1"), (b"b", b"9")]),
        ),
        ("scan out of order", scan(&[(b"b", b"2"), (b"a", b"1")])),
    ] {
        assert!(reference.check(&wrong).is_err(), "{what}");
    }
}

#[test]
fn a_read_is_told_from_the_ones_before_by_its_bytes() {
    let reads = Arc::new(Reads::default());
    reads.start("f", 0..100).done();
    let out = reads.start("f", 200..300);
    // 50 bytes known, 50 new.
    reads.start("f", 50..150).done();
    // 50 bytes known, 50 new, 50 of the read that is still out.
    reads.start("f", 100..250).done();
    assert_eq!(reads.tally()[2], [(2, 300), (1, 50), (1, 100)]);
    // A cancelled read leaves nothing behind.
    drop(out);
    reads.start("f", 250..300).done();
    assert_eq!(reads.tally()[2], [(3, 350), (1, 50), (1, 100)]);
    // The first level counts, also once the file is gone.
    reads.named("f".to_owned(), 0);
    reads.named("f".to_owned(), 1);
    reads.start("g", 0..10).done();
    reads.named("g".to_owned(), 2);
    reads.deleted("f");
    let [commits, merges, unknown] = reads.tally();
    assert_eq!(commits, [(3, 350), (1, 50), (1, 100)]);
    assert_eq!(merges, [(1, 10), (0, 0), (0, 0)]);
    assert_eq!(unknown, [(0, 0); 3]);
}
