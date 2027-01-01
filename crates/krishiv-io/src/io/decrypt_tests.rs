// SPDX-License-Identifier: Apache-2.0
//! Encrypted files read through a context, with a toy cipher: a header of 4
//! bytes, then blocks of 100 plain bytes, each inverted and followed by a sum.

use std::sync::atomic::{AtomicU64, Ordering};

use futures::FutureExt as _;
use krishiv_common::error::ErrorClass;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _};

use super::super::{FaultStore, IoConfig, IoScheduler};
use super::*;
use crate::avro::AvroFormat;
use crate::io::ByteRange;
use crate::request::ScanRequest;
use crate::scan::{ScanOptions, ScanStream};

const HEADER: u64 = 4;
const BLOCK: u64 = 100;
const STORED_BLOCK: u64 = BLOCK + 1;

fn sum(plain: &[u8]) -> u8 {
    plain
        .iter()
        .fold(7, |a, b| a.wrapping_mul(31).wrapping_add(*b))
}

fn seal(plain: &[u8]) -> Vec<u8> {
    let mut out = b"HEAD".to_vec();
    for block in plain.chunks(100) {
        out.extend(block.iter().map(|b| !b));
        out.push(sum(block));
    }
    out
}

struct Toy {
    plain: u64,
    stored: u64,
    /// Blocks opened.
    opened: AtomicU64,
}

impl FileDecryptor for Toy {
    fn stored_size(&self) -> u64 {
        self.stored
    }

    fn plain_size(&self) -> u64 {
        self.plain
    }

    fn whole_blocks(&self, plain: &Range<u64>) -> Range<u64> {
        plain.start / BLOCK * BLOCK..(plain.end.div_ceil(BLOCK) * BLOCK).min(self.plain)
    }

    fn stored_range(&self, blocks: &Range<u64>) -> Range<u64> {
        let start = HEADER + blocks.start / BLOCK * STORED_BLOCK;
        let end = HEADER + blocks.end.div_ceil(BLOCK) * STORED_BLOCK;
        start..end.min(self.stored)
    }

    fn decrypt(&self, _: Range<u64>, stored: Bytes) -> BoxFuture<'_, Result<Bytes>> {
        async move {
            let mut out = Vec::new();
            for block in stored.chunks(101) {
                self.opened.fetch_add(1, Ordering::Relaxed);
                let (tag, text) = block.split_last().unwrap();
                let plain: Vec<u8> = text.iter().map(|b| !b).collect();
                if sum(&plain) != *tag {
                    return Err(read_failed("toy", "a changed block"));
                }
                out.extend(plain);
            }
            Ok(out.into())
        }
        .boxed()
    }
}

struct Setup {
    /// Reads the file as it is stored.
    plain_io: IoContext,
    io: IoContext,
    fault: Arc<FaultStore>,
    toy: Arc<Toy>,
    file: FileRef,
}

async fn setup(plain: &[u8], change: impl FnOnce(&mut Vec<u8>)) -> Setup {
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("memory://t");
    sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let mut stored = seal(plain);
    let toy = Arc::new(Toy {
        plain: plain.len() as u64,
        stored: stored.len() as u64,
        opened: AtomicU64::new(0),
    });
    change(&mut stored);
    let path = Path::from("f");
    inner.put(&path, stored.into()).await.unwrap();
    let mut file = FileRef::from_meta(id, &inner.head(&path).await.unwrap());
    let mut decryptors = FileDecryptors::default();
    decryptors.insert(&mut file, Arc::clone(&toy) as Arc<dyn FileDecryptor>);
    let plain_io = sched.context();
    Setup {
        io: plain_io.with_decryptors(decryptors),
        plain_io,
        fault,
        toy,
        file,
    }
}

fn bytes(n: usize) -> Vec<u8> {
    (0..n).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

fn avro() -> Vec<u8> {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
    let schema = apache_avro::Schema::parse_str(schema).unwrap();
    let mut w = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    for i in 0..500_i64 {
        let row = vec![("id".to_owned(), apache_avro::types::Value::Long(i))];
        w.append_value(apache_avro::types::Value::Record(row))
            .unwrap();
        if i % 5 == 0 {
            w.flush().unwrap();
        }
    }
    w.into_inner().unwrap()
}

#[tokio::test]
async fn plain_ranges_are_read_from_whole_blocks() {
    let plain = bytes(1_050);
    let s = setup(&plain, |_| ()).await;
    assert_eq!(s.file.size, 1_050);
    let ranges = [950..1_050, 5..6, 99..101, 300..300, 200..300, 0..1_050];
    for r in &ranges {
        let got = s.io.get_ranges(&s.file, std::slice::from_ref(r)).await;
        let want = &plain[usize::try_from(r.start).unwrap()..usize::try_from(r.end).unwrap()];
        assert_eq!(&got.unwrap()[0][..], want, "{r:?}");
    }
    let got = s.io.get_ranges(&s.file, &ranges[..5]).await.unwrap();
    let lens: Vec<usize> = got.iter().map(Bytes::len).collect();
    assert_eq!(lens, [100, 1, 2, 0, 100]);
    assert_eq!(&got[1][..], &plain[5..6]);
    // The size a caller sees is the plain one, so the stored tail is no range.
    assert!(
        s.io.get_ranges(&s.file, std::slice::from_ref(&(1_050..1_051)))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn only_the_blocks_of_a_range_are_opened() {
    let s = setup(&bytes(1_000), |_| ()).await;
    s.io.get_ranges(&s.file, &[10..20, 30..40, 710..720])
        .await
        .unwrap();
    assert_eq!(s.toy.opened.load(Ordering::Relaxed), 2);
    // Both the stored and the plain bytes of two blocks are held.
    assert_eq!(s.io.request_bytes(&s.file, &[10..20, 710..720]), 402);
}

#[tokio::test]
async fn the_tail_is_the_plain_one() {
    let plain = bytes(1_050);
    let s = setup(&plain, |_| ()).await;
    let tail = s.io.get_tail(&s.file, 60).await.unwrap();
    let start = usize::try_from(tail.start).unwrap();
    assert!(start <= 990);
    assert_eq!(&tail.bytes[..], &plain[start..]);
}

#[tokio::test]
async fn a_changed_block_fails_every_read_that_needs_it() {
    let s = setup(&bytes(1_000), |b| b[4 + 101 * 3 + 50] ^= 1).await;
    for r in [300..301, 250..450, 0..1_000] {
        let e = s.io.get_ranges(&s.file, std::slice::from_ref(&r)).await;
        // The reason is logged; the error names the file only.
        let class = ErrorClass::FailedReadFileNoHint;
        assert_eq!(e.unwrap_err().error_class(), class, "{r:?}");
    }
    let clean = s.io.get_ranges(&s.file, std::slice::from_ref(&(0..300)));
    assert_eq!(clean.await.unwrap()[0].len(), 300);
}

#[tokio::test]
async fn a_shortened_file_fails() {
    let s = setup(&bytes(1_000), |b| b.truncate(4 + 101 * 9)).await;
    let last =
        s.io.get_ranges(&s.file, std::slice::from_ref(&(900..1_000)));
    assert!(last.await.is_err());
}

#[tokio::test]
async fn a_file_with_its_stored_size_is_not_read() {
    let s = setup(&bytes(1_000), |_| ()).await;
    let file = FileRef {
        size: s.toy.stored,
        ..s.file.clone()
    };
    let read = s.io.get_ranges(&file, std::slice::from_ref(&(0..10)));
    assert!(read.await.is_err());
}

#[tokio::test]
async fn metadata_is_kept_with_the_decryptor_only() {
    let s = setup(&avro(), |_| ()).await;
    let (needs, options) = (
        MetadataNeeds::default(),
        FormatOptions::defaults(AvroFormat.options()),
    );
    let format = AvroFormat;
    let read = |io: IoContext| {
        let (file, options) = (s.file.clone(), options.clone());
        async move { io.read_metadata(&AvroFormat, &file, needs, &options).await }
    };
    let first = read(s.io.clone()).await.unwrap();
    // The block index reads many small ranges of the same few blocks. Each
    // block is opened once for the header, whose first read covers this small
    // file, and at most twice for the index: again when a range runs into the
    // next block. Without the kept blocks it would be once per range.
    let blocks = s.toy.stored.div_ceil(STORED_BLOCK);
    let opened = s.toy.opened.load(Ordering::Relaxed);
    assert!(opened <= 3 * blocks, "{opened} of {blocks}");
    let gets = s.fault.stats().gets;
    let again = read(s.io.clone()).await.unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    assert_eq!(s.fault.stats().gets, gets);
    assert!(
        s.io.cached_metadata(&format, &s.file, needs, &options)
            .is_some()
    );
    // Another query, without the key: nothing in the shared cache, and the
    // stored bytes are no Avro file.
    assert!(
        s.plain_io
            .cached_metadata(&format, &s.file, needs, &options)
            .is_none()
    );
    assert!(read(s.plain_io.clone()).await.is_err());
}

#[tokio::test]
async fn an_inferred_schema_is_not_shared() {
    let s = setup(&avro(), |_| ()).await;
    let options = FormatOptions::defaults(AvroFormat.options());
    let files = std::slice::from_ref(&s.file);
    let schema = super::super::infer_schema_cached(&AvroFormat, &s.io, files, &options)
        .await
        .unwrap();
    assert_eq!(schema.fields().len(), 1);
    let without = super::super::infer_schema_cached(&AvroFormat, &s.plain_io, files, &options);
    assert!(without.await.is_err());
}

/// Another file at the same path is another file: its metadata is read anew.
#[tokio::test]
async fn kept_metadata_serves_its_own_file_only() {
    let s = setup(&avro(), |_| ()).await;
    let options = FormatOptions::defaults(AvroFormat.options());
    let needs = MetadataNeeds::default();
    let first =
        s.io.read_metadata(&AvroFormat, &s.file, needs, &options)
            .await
            .unwrap();
    assert!(
        s.io.cached_metadata(&AvroFormat, &s.file, needs, &options)
            .is_some()
    );
    let other = FileRef {
        version: VersionToken::Modified(1),
        ..s.file.clone()
    };
    assert_ne!(other.version, s.file.version);
    assert!(
        s.io.cached_metadata(&AvroFormat, &other, needs, &options)
            .is_none()
    );
    // The store has no such version, and the kept metadata does not hide it.
    let read =
        s.io.read_metadata(&AvroFormat, &other, needs, &options)
            .await;
    assert!(read.is_err());
    let again =
        s.io.read_metadata(&AvroFormat, &s.file, needs, &options)
            .await
            .unwrap();
    assert!(Arc::ptr_eq(&first, &again));
}

/// A read of no column compares the file with what the store has, which is the
/// stored size, and still sees another version.
#[tokio::test]
async fn rows_are_counted_without_a_column() {
    let s = setup(&avro(), |_| ()).await;
    assert!(!matches!(s.file.version, VersionToken::Immutable));
    let options = FormatOptions::defaults(AvroFormat.options());
    let schema = super::super::infer_schema_cached(
        &AvroFormat,
        &s.io,
        std::slice::from_ref(&s.file),
        &options,
    )
    .await
    .unwrap();
    let count = |file: FileRef| {
        let (io, options) = (s.io.clone(), options.clone());
        let req = ScanRequest::new(Arc::clone(&schema), Vec::new());
        async move {
            let pool: Arc<dyn krishiv_memory::MemoryPool> =
                krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
            let id = pool.register("scan", None);
            let mut scan = ScanStream::open(
                &io,
                &AvroFormat,
                file.clone(),
                ByteRange::whole(file.size),
                &req,
                &options,
                krishiv_memory::Reservation::new(pool, id),
                ScanOptions::default(),
            )
            .await?;
            let mut rows = 0;
            while let Some(batch) = scan.next_batch().await? {
                rows += batch.num_rows();
            }
            Ok::<usize, krishiv_common::error::KrishivError>(rows)
        }
    };
    assert_eq!(count(s.file.clone()).await.unwrap(), 500);
    // The same size, written again: the metadata is kept, the version is not its own.
    let path = s.file.path.clone();
    let inner = s.fault.as_ref();
    let stored = inner.get(&path).await.unwrap().bytes().await.unwrap();
    inner.put(&path, stored.into()).await.unwrap();
    let e = count(s.file.clone()).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivFileChangedDuringRead,
        "{e}"
    );
}
