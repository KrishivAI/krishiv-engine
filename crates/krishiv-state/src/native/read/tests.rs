// SPDX-License-Identifier: Apache-2.0
//! Which requests go out for the parts asked for.

use std::slice::from_ref;
use std::sync::atomic::Ordering;

use futures::executor::block_on;
use futures::future::{join, join_all, join3};
use krishiv_memory::{MemoryConfig, TreePool};

use super::super::testing::{self, MemFiles};
use super::*;

#[test]
fn near_parts_are_read_with_one_request() {
    let files = Arc::new(MemFiles::default());
    let bytes = Bytes::from_iter((0..4_000_000u32).map(|i| (i % 251) as u8));
    for name in ["a", "b"] {
        files.put(name, bytes.clone());
    }
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(1 << 30),
        ..MemoryConfig::default()
    });
    let budget = Budget::new(Arc::new(Cache::new(pool, 1 << 20))).unwrap();
    let reader = Reader::new(Arc::<MemFiles>::clone(&files), budget);

    let (gap, joined) = (GAP_BYTES, JOINED_BYTES);
    let far = 200 + 2 * gap;
    let places = [
        ("a", 0..100),
        ("a", 99 + gap..200 + gap),
        // As far away as makes a request of its own.
        ("a", far..far + 100),
        // Would make that request too long.
        ("a", far + 100..far + joined + 1),
        ("b", far + joined + 1..far + joined + 2),
    ];
    let wants = places.iter().enumerate().map(|(id, (file, at))| Want {
        id,
        file: Arc::from(*file),
        at: at.clone(),
    });
    let batches: Vec<_> =
        block_on(reader.fetch(wants.collect(), Kind::Block).try_collect()).unwrap();
    let mut got: Vec<(usize, Got)> = batches.into_iter().flatten().collect();
    got.sort_by_key(|(id, _)| *id);
    assert_eq!(got.len(), places.len());
    for ((id, got), (_, at)) in got.into_iter().zip(&places) {
        let Got::Read(got) = got else {
            panic!("{id} was not cached");
        };
        let at = usize::try_from(at.start).unwrap()..usize::try_from(at.end).unwrap();
        assert!(*got == bytes.slice(at), "part {id}");
    }

    let mut reads = std::mem::take(&mut *files.reads.lock().unwrap());
    reads.sort_by_key(|(name, at)| (name.clone(), at.start));
    let read = |name: &str, at| (name.to_owned(), at);
    assert_eq!(
        reads,
        [
            read("a", 0..200 + gap),
            read("a", far..far + 100),
            read("a", far + 100..far + joined + 1),
            read("b", far + joined + 1..far + joined + 2),
        ]
    );
}

/// A store of one file "a" whose reads take a while, and its bytes.
fn slow() -> (Arc<MemFiles>, Bytes) {
    let files = Arc::new(MemFiles::default());
    let bytes = Bytes::from_iter((0..8_000_000u32).map(|i| (i % 251) as u8));
    files.put("a", bytes.clone());
    files.slow_read.store(3, Ordering::Relaxed);
    (files, bytes)
}

fn wants(places: &[Range<u64>]) -> Vec<Want> {
    let want = |(id, at): (usize, &Range<u64>)| Want {
        id,
        file: Arc::from("a"),
        at: at.clone(),
    };
    places.iter().enumerate().map(want).collect()
}

/// Fetches `places` and checks what comes.
async fn read(
    reader: &Reader,
    bytes: &Bytes,
    places: &[Range<u64>],
) -> Result<Vec<(usize, Got)>, StoreError> {
    let batches: Vec<_> = reader
        .fetch(wants(places), Kind::Block)
        .try_collect()
        .await?;
    let mut got: Vec<(usize, Got)> = batches.into_iter().flatten().collect();
    got.sort_by_key(|(id, _)| *id);
    assert_eq!(got.len(), places.len());
    for ((id, got), at) in got.iter().zip(places) {
        let Got::Read(got) = got else {
            panic!("{id} was not cached");
        };
        let at = usize::try_from(at.start).unwrap()..usize::try_from(at.end).unwrap();
        assert!(**got == bytes.slice(at), "part {id}");
    }
    Ok(got)
}

fn requests(files: &MemFiles) -> Vec<Range<u64>> {
    let mut reads = std::mem::take(&mut *files.reads.lock().unwrap());
    reads.sort_by_key(|(_, at)| (at.start, at.end));
    reads.into_iter().map(|(_, at)| at).collect()
}

/// Places so far apart that each takes a request.
fn apart(places: Range<u64>) -> Vec<Range<u64>> {
    places
        .map(|n| n * 2 * GAP_BYTES..n * 2 * GAP_BYTES + 100)
        .collect()
}

#[test]
fn readers_of_one_part_share_a_request() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    // More requests than may be out, and each reader starts with another.
    let places = apart(0..30);
    let readers = (0..30).map(|n| read(&reader, &bytes, &places[n..]));
    // They keep their parts until all are done.
    let read_all: Result<Vec<_>, _> = block_on(join_all(readers)).into_iter().collect();
    drop(read_all.unwrap());
    assert_eq!(requests(&files), places);

    // Nothing was put into the cache, and nobody has a part any more.
    block_on(read(&reader, &bytes, &places[..1])).unwrap();
    assert_eq!(requests(&files), places[..1]);
}

#[cfg(feature = "test-store")]
#[test]
fn every_part_and_request_is_counted_once() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    let parts = [0..100, 100..200, 200..300, 300..400];
    let first = read(&reader, &bytes, &parts[..2]);
    let second = read(&reader, &bytes, &parts[1..]);
    let (first, second) = block_on(join(first, second));
    first.and(second).unwrap();
    // A merge shares the requests and has totals of its own.
    block_on(read(&reader.for_merge(), &bytes, &parts[..1])).unwrap();

    let counts = reader.counts();
    assert_eq!(counts.len(), 40);
    let counted: Vec<_> = counts.into_iter().filter(|(_, n)| *n > 0).collect();
    let expected = [
        ("block_joined", 1),
        ("block_requested", 4),
        ("block_requests", 2),
        ("block_bytes", 400),
        ("merge_block_requested", 1),
        ("merge_block_requests", 1),
        ("merge_block_bytes", 100),
    ];
    assert_eq!(counted, expected.map(|(name, n)| (name.to_owned(), n)));
}

#[test]
fn a_request_has_only_the_parts_that_no_other_has() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    let parts = [0..100, 100..200, 200..300, 300..400];
    let first = read(&reader, &bytes, &parts[..2]);
    let second = read(&reader, &bytes, &parts[1..]);
    let third = read(&reader, &bytes, &parts);
    let (first, second, third) = block_on(join3(first, second, third));
    first.and(second).and(third).unwrap();
    assert_eq!(requests(&files), [0..200, 200..400]);
}

#[test]
fn a_part_is_shared_as_long_as_somebody_has_it() {
    let (files, _) = slow();
    let reader = testing::reader(&files);
    let parts = [0..100, 100..200];
    let fetch = || {
        block_on(
            reader
                .fetch(wants(&parts), Kind::Block)
                .try_collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let mut first: Vec<_> = fetch().into_iter().flatten().collect();
    assert_eq!(requests(&files), from_ref(&(0..200)));
    first.pop();
    let second = fetch();
    assert_eq!(requests(&files), from_ref(&(100..200)));
    drop((first, second));
    fetch();
    assert_eq!(requests(&files), from_ref(&(0..200)));
}

#[test]
fn a_reader_that_stops_holds_up_no_other() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    let place = apart(0..1);
    for dropped in [false, true] {
        let mut first = Box::pin(read(&reader, &bytes, &place));
        assert!((&mut first).now_or_never().is_none());
        let mut second = Box::pin(read(&reader, &bytes, &place));
        assert!((&mut second).now_or_never().is_none());
        // It is there, but nobody polls it.
        let first = (!dropped).then_some(first);
        block_on(second).unwrap();
        assert_eq!(requests(&files), place);
        if let Some(first) = first {
            block_on(first).unwrap();
        }
        assert_eq!(requests(&files), []);
    }

    // All of them stop: the next one starts again.
    let mut first = Box::pin(read(&reader, &bytes, &place));
    assert!((&mut first).now_or_never().is_none());
    drop(first);
    block_on(read(&reader, &bytes, &place)).unwrap();
    assert_eq!(requests(&files), [place.clone(), place].concat());
}

#[test]
fn a_failed_request_fails_its_readers_and_not_the_next() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    let place = apart(0..1);
    files.fail_read.store(1, Ordering::Relaxed);
    let mut late = Box::pin(read(&reader, &bytes, &place));
    assert!((&mut late).now_or_never().is_none());
    let error = block_on(read(&reader, &bytes, &place)).unwrap_err();
    assert!(matches!(error, StoreError::Missing { .. }), "{error}");
    assert_eq!(requests(&files), place);
    // `late` still has the failed request.
    block_on(read(&reader, &bytes, &place)).unwrap();
    assert_eq!(requests(&files), place);
    assert!(block_on(late).is_err());
}

#[test]
fn requests_that_ended_are_forgotten() {
    let (files, bytes) = slow();
    let reader = testing::reader(&files);
    for n in 0..2_000 {
        block_on(read(&reader, &bytes, from_ref(&(n..n + 1)))).unwrap();
    }
    assert!(reader.reading.len() <= 64, "{}", reader.reading.len());
}
