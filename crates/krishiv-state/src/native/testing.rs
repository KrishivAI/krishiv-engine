// SPDX-License-Identifier: Apache-2.0
//! Files in memory, for the tests of the file side.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, ready};
use futures::stream::{self, BoxStream, StreamExt};

use super::files::{Doomed, ListedFile, StateFiles, StoreError};

/// A [`StateFiles`] over a map, which also records every read.
#[derive(Debug, Default)]
pub(crate) struct MemFiles {
    pub(crate) objects: Mutex<BTreeMap<String, Bytes>>,
    pub(crate) reads: Mutex<Vec<(String, Range<u64>)>>,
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
        let taken = self.find(name).is_ok();
        if !taken {
            self.put(name, Bytes::from(chunks.concat()));
        }
        let result = if taken {
            Err(StoreError::Exists {
                file: Arc::from(name),
            })
        } else {
            Ok(())
        };
        ready(result).boxed()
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
        let result = self.find(name).and_then(|bytes| {
            super::file::reader::slice(&bytes, range.start, range.end - range.start).ok_or_else(
                || StoreError::Damaged {
                    file: Arc::from(name),
                    cause: "it ends early".to_owned(),
                },
            )
        });
        ready(result).boxed()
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
