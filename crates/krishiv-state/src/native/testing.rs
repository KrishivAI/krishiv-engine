// SPDX-License-Identifier: Apache-2.0
//! Files in memory, for the tests of the file side.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, ready};
use futures::stream::{self, BoxStream, StreamExt};
use krishiv_memory::{MemoryConfig, TreePool};

use super::budget::Budget;
use super::cache::Cache;
use super::files::{Doomed, ListedFile, StateFiles, StoreError, Upload};
use super::output::PART_BYTES;
use super::read::Reader;

/// Runs `future` on this thread, and the tasks it starts.
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    runtime.unwrap().block_on(future)
}

/// A cache of `capacity` bytes in a new pool of `limit` bytes.
pub(crate) fn cache(limit: usize, capacity: usize) -> Arc<Cache> {
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    Arc::new(Cache::new(pool, capacity))
}

/// A reader of `files` with memory to spare and a cache of its own.
pub(crate) fn reader(files: &Arc<MemFiles>) -> Reader {
    let budget = Budget::new(cache(1 << 30, 16 << 20)).unwrap();
    Reader::new(Arc::<MemFiles>::clone(files), budget)
}

/// A [`StateFiles`] over a map, which also records every read.
#[derive(Debug, Default)]
pub(crate) struct MemFiles {
    pub(crate) objects: Arc<Mutex<BTreeMap<String, Bytes>>>,
    pub(crate) reads: Mutex<Vec<(String, Range<u64>)>>,
    /// The uploads that were neither finished nor aborted.
    pub(crate) uploads: Arc<AtomicUsize>,
    /// The steps of uploads, parts and ends, that still succeed; then one fails. 0 for no failure.
    pub(crate) fail_upload: Arc<AtomicUsize>,
    /// How often a read is pending before it ends.
    pub(crate) slow_read: AtomicUsize,
    /// The reads that still fail.
    pub(crate) fail_read: AtomicUsize,
}

/// One upload to [`MemFiles`].
struct MemUpload {
    name: String,
    parts: Vec<Bytes>,
    objects: Arc<Mutex<BTreeMap<String, Bytes>>>,
    open: Arc<AtomicUsize>,
    fail: Arc<AtomicUsize>,
}

/// Adds the object `name` unless there is one, which then stays as it is. Look and insert are one step, so that of
/// two writers only one succeeds.
fn insert_new(objects: &Mutex<BTreeMap<String, Bytes>>, name: &str, bytes: Bytes) -> bool {
    let mut objects = objects.lock().unwrap();
    let free = !objects.contains_key(name);
    if free {
        objects.insert(name.to_owned(), bytes);
    }
    free
}

impl MemUpload {
    fn step(&self) -> Result<(), StoreError> {
        let left = self.fail.load(Ordering::Relaxed);
        self.fail.store(left.saturating_sub(1), Ordering::Relaxed);
        if left == 1 {
            return Err(StoreError::Damaged {
                file: Arc::from(&self.name[..]),
                cause: "the upload fails".to_owned(),
            });
        }
        Ok(())
    }
}

impl Upload for MemUpload {
    fn part(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), StoreError>> {
        let whole = |p: &Bytes| p.len() as u64 == PART_BYTES;
        assert!(
            self.parts.last().is_none_or(whole),
            "only the last is shorter"
        );
        let part = Bytes::from(chunks.concat());
        assert!(!part.is_empty() && part.len() as u64 <= PART_BYTES);
        self.parts.push(part);
        ready(self.step()).boxed()
    }

    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        let result = self.step();
        self.open.fetch_sub(1, Ordering::Relaxed);
        if result.is_ok() {
            let bytes = Bytes::from(self.parts.concat());
            assert!(
                insert_new(&self.objects, &self.name, bytes),
                "a name was used twice"
            );
        }
        ready(result).boxed()
    }

    fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
        self.open.fetch_sub(1, Ordering::Relaxed);
        ready(()).boxed()
    }
}

impl MemFiles {
    /// Puts or replaces an object, which the store itself never does.
    pub(crate) fn put(&self, name: &str, bytes: Bytes) {
        self.objects.lock().unwrap().insert(name.to_owned(), bytes);
    }

    fn find(&self, name: &str) -> Result<Bytes, StoreError> {
        let found = self.objects.lock().map(|o| o.get(name).cloned());
        found.ok().flatten().ok_or_else(|| StoreError::Missing {
            file: Arc::from(name),
        })
    }
}

impl StateFiles for MemFiles {
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let result = if insert_new(&self.objects, name, Bytes::from(chunks.concat())) {
            Ok(())
        } else {
            Err(StoreError::Exists {
                file: Arc::from(name),
            })
        };
        ready(result).boxed()
    }

    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>> {
        self.uploads.fetch_add(1, Ordering::Relaxed);
        let upload: Box<dyn Upload> = Box::new(MemUpload {
            name: name.to_owned(),
            parts: Vec::new(),
            objects: Arc::clone(&self.objects),
            open: Arc::clone(&self.uploads),
            fail: Arc::clone(&self.fail_upload),
        });
        ready(Ok(upload)).boxed()
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        self.reads
            .lock()
            .unwrap()
            .push((name.to_owned(), range.clone()));
        let left = self.fail_read.load(Ordering::Relaxed);
        self.fail_read
            .store(left.saturating_sub(1), Ordering::Relaxed);
        let found = if left > 0 {
            Err(StoreError::Missing {
                file: Arc::from(name),
            })
        } else {
            self.find(name)
        };
        let result = found.and_then(|bytes| {
            super::file::reader::slice(&bytes, range.start, range.end - range.start).ok_or_else(
                || StoreError::Damaged {
                    file: Arc::from(name),
                    cause: "it ends early".to_owned(),
                },
            )
        });
        let pending = self.slow_read.load(Ordering::Relaxed);
        async move {
            for _ in 0..pending {
                tokio::task::yield_now().await;
            }
            result
        }
        .boxed()
    }

    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>> {
        ready(self.find(name).map(|b| b.len() as u64)).boxed()
    }

    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>> {
        let below = format!("{dir}/");
        let found: Vec<_> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name.starts_with(&below))
            .map(|(name, bytes)| {
                Ok(ListedFile {
                    name: Arc::from(name.as_str()),
                    size: bytes.len() as u64,
                })
            })
            .collect();
        stream::iter(found).boxed()
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.objects.lock().unwrap().remove(name);
        ready(Ok(())).boxed()
    }

    fn sync_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        ready(Ok(())).boxed()
    }

    fn sweep_staging<'a>(&'a self, _: &'a str, _: Doomed) -> BoxFuture<'a, Result<(), StoreError>> {
        ready(Ok(())).boxed()
    }
}
