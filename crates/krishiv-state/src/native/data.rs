// SPDX-License-Identifier: Apache-2.0
//! [`DataFiles`] over the files of a checkpoint store: what the commit side uses.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, TryFutureExt};
use futures::stream::{self, BoxStream, StreamExt};

use super::budget::Budget;
use super::files::{StateFiles, StoreError};
use super::merge;
use super::output::{self, OutputLimits};
use super::read::Reader;
use super::rows::Value;
use super::types::{DataFiles, FileEntry, Fragment, MergeJob, NextName, Stamp, Version};
use super::verify;
use crate::verify::VerifyDepth;

/// With more runs than this in level 0, a seal waits for a merge first.
const FULL: usize = 64;

/// The data files of one store.
#[derive(Debug, Clone)]
pub(crate) struct Data {
    reader: Reader,
    limits: OutputLimits,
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
        }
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
        async move { output::write(self.reader.files(), &names, at, &part, self.limits).await }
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
        merge::pick(version, busy)
    }

    fn behind(&self, version: &Version) -> bool {
        let new = version.files.iter().filter(|f| f.level == 0 && f.rows > 0);
        new.map(|f| f.at).collect::<BTreeSet<_>>().len() > FULL
    }

    fn merge(
        &self,
        job: MergeJob,
        names: NextName,
    ) -> BoxFuture<'_, Result<Vec<FileEntry>, StoreError>> {
        async move { merge::merge(&self.reader, job, &names, self.limits).await }.boxed()
    }
}
