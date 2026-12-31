// SPDX-License-Identifier: Apache-2.0
//! Which requests go out for the parts asked for.

use futures::executor::block_on;
use krishiv_memory::{MemoryConfig, TreePool};

use super::super::testing::MemFiles;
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
    let batches: Vec<_> = block_on(reader.fetch(wants.collect()).try_collect()).unwrap();
    let mut got: Vec<(usize, Got)> = batches.into_iter().flatten().collect();
    got.sort_by_key(|(id, _)| *id);
    assert_eq!(got.len(), places.len());
    for ((id, got), (_, at)) in got.into_iter().zip(&places) {
        let Got::Read(got) = got else {
            panic!("{id} was not cached");
        };
        let at = usize::try_from(at.start).unwrap()..usize::try_from(at.end).unwrap();
        assert!(got == bytes.slice(at), "part {id}");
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
