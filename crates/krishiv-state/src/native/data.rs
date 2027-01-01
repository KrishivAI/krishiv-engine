// SPDX-License-Identifier: Apache-2.0
//! [`DataFiles`] over the files of a checkpoint store: what the commit side uses.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, TryFutureExt};
use futures::stream::{self, BoxStream, StreamExt};
use tokio::sync::Semaphore;

use super::budget::Budget;
use super::files::{StateFiles, StoreError};
use super::merge::{self, Windowed};
use super::output::{self, OutputLimits};
use super::read::Reader;
use super::rows::Value;
use super::shared::lock;
use super::types::{DataFiles, FileEntry, Fragment, MergeJob, NextName, Stamp, Version};
use super::verify;
use crate::verify::VerifyDepth;

/// The data files of one store.
#[derive(Debug, Clone)]
pub(crate) struct Data {
    reader: Reader,
    limits: OutputLimits,
    /// One permit for each level-0 file that may be built at once.
    builds: Arc<Semaphore>,
    /// Learnt by [`pick`](DataFiles::pick) and [`behind`](DataFiles::behind), one of which every seal calls.
    windows: Arc<Mutex<Windowed>>,
}

impl Data {
    /// `budget` is the store's own and has its block cache.
    pub(crate) fn new(
        files: Arc<dyn StateFiles>,
        budget: Arc<Budget>,
        limits: OutputLimits,
    ) -> Self {
        Self {
            reader: Reader::new(files, budget),
            limits,
            builds: Arc::new(Semaphore::new(output::BUILDS)),
            windows: Arc::default(),
        }
    }

    /// What its reads came to: see [`NativeBackend::read_counts`](super::NativeBackend::read_counts).
    #[cfg(feature = "test-store")]
    pub(crate) fn read_counts(&self) -> Vec<(String, u64)> {
        self.reader.counts()
    }

    /// Checks the files of `entries`, each once; see [`verify::verify`].
    pub(crate) async fn verify(
        &self,
        entries: impl IntoIterator<Item = Arc<FileEntry>>,
        depth: VerifyDepth,
    ) -> Result<(), StoreError> {
        verify::verify(&self.reader, entries, depth).await
    }
}

impl DataFiles for Data {
    fn write<'a>(
        &'a self,
        at: Stamp,
        part: Fragment,
        names: NextName,
    ) -> BoxFuture<'a, Result<Vec<FileEntry>, StoreError>> {
        async move {
            let windows = lock(&self.windows).slots();
            output::write(
                &self.reader,
                &names,
                at,
                part,
                &windows,
                self.limits,
                &self.builds,
            )
            .await
        }
        .boxed()
    }

    fn get<'a>(
        &'a self,
        version: &'a Version,
        keys: &'a [&'a [u8]],
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>, StoreError>> {
        self.reader.get(version, keys).boxed()
    }

    fn scan(
        &self,
        version: Arc<Version>,
        range: Range<Bytes>,
    ) -> BoxStream<'_, Result<(Bytes, Bytes), StoreError>> {
        let rows = async move {
            let rows = self.reader.scan(&version, range).await?;
            Ok(stream::try_unfold(rows, |mut rows| async move {
                while let Some(value) = rows.next().await? {
                    if !matches!(value, Value::Deleted)
                        && let Some(value) = rows.value(value).await?
                    {
                        let row = (Bytes::copy_from_slice(rows.key()), value);
                        return Ok(Some((row, rows)));
                    }
                }
                Ok(None)
            }))
        };
        rows.try_flatten_stream().boxed()
    }

    fn pick(&self, version: &Version, busy: &HashSet<Arc<str>>) -> Option<MergeJob> {
        let windows = lock(&self.windows).learn(version);
        merge::pick(version, busy, &windows)
    }

    fn behind(&self, version: &Version) -> bool {
        let windows = lock(&self.windows).learn(version);
        merge::behind(version, &windows)
    }

    fn merge(
        &self,
        job: MergeJob,
        names: NextName,
    ) -> BoxFuture<'_, Result<Vec<FileEntry>, StoreError>> {
        async move {
            let windows = lock(&self.windows).slots();
            let reader = self.reader.for_merge();
            merge::merge(&reader, job, &windows, &names, self.limits).await
        }
        .boxed()
    }
}
