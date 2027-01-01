// SPDX-License-Identifier: Apache-2.0
//! The store `native` for tests that open one handle for each namespace and never seal: every namespace has a store
//! of its own, and every commit seals.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{StateStore, SweepReport, VerifyDepth, VerifyError};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;

#[derive(Debug, Default)]
pub(super) struct Alone(Mutex<HashMap<StateNamespace, Arc<NativeBackend>>>);

impl Alone {
    fn store(&self, ns: &StateNamespace) -> Arc<NativeBackend> {
        let mut stores = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let new = || {
            let store = StateStore::for_tests(Arc::new(InMemory::new()));
            let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
            let files = Arc::new(PlainFiles::new(store, Path::from("w")));
            let made = NativeBackend::new(files, pool, NativeOptions::default());
            Arc::new(made.unwrap_or_else(|e| panic!("native: {e}")))
        };
        Arc::clone(stores.entry(ns.clone()).or_insert_with(new))
    }
}

impl StateBackend for Alone {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let store = self.store(ns);
            let inner = store.open(ns, generation, groups, slots, from).await?;
            Ok(Box::new(Sealing { inner, store }) as Box<dyn StateHandle>)
        })
    }

    fn verify<'a>(
        &'a self,
        _: &'a StateSnapshot,
        _: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        unreachable!("no wide test verifies")
    }

    fn sweep<'a>(&'a self, _: u32, _: &'a [StateSnapshot]) -> BoxFuture<'a, Result<SweepReport>> {
        unreachable!("no wide test sweeps")
    }
}

/// The only handle of `store`.
struct Sealing {
    inner: Box<dyn StateHandle>,
    store: Arc<NativeBackend>,
}

impl StateHandle for Sealing {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.inner.multi_get(keys, at)
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        self.inner.scan_range(from, to, at)
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        Box::pin(async move {
            let given = self.inner.commit_epoch(epoch).await?;
            let mut sealed = self.store.seal(epoch, vec![given]).await?;
            Ok(sealed.remove(0))
        })
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}
