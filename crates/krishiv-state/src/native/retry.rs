// SPDX-License-Identifier: Apache-2.0
//! Repeats requests that failed (own store design, section 5.3): reads on every storage, through [`PatientReads`], and
//! the creates of an object service, in [`PlainFiles`](super::plain::PlainFiles). A failed create on a local disk is
//! final, so no create is repeated here.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_common::error::ErrorClass;
use tokio::time::Instant;

use super::files::{Doomed, ListedFile, StateFiles, StoreError, Upload};

/// The pauses between the tries of one request, 8 s together. With one failure in five requests, all tries of one fail
/// once in ten million times.
const PAUSES: [Duration; 9] = [
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1_600),
    Duration::from_millis(1_600),
    Duration::from_millis(1_600),
    Duration::from_millis(1_600),
];
/// No try starts later than this after the first one: the client of an object service has repeated a request that
/// fails this slowly by itself.
const LONGEST: Duration = Duration::from_secs(60);

/// Calls `request` until it succeeds, fails for good or has had all its tries; the last error is the answer.
pub(crate) async fn repeated<T, F>(mut request: impl FnMut() -> F) -> Result<T, StoreError>
where
    F: Future<Output = Result<T, StoreError>>,
{
    let start = Instant::now();
    for pause in PAUSES {
        match request().await {
            Err(e) if may_pass(&e) && start.elapsed() + pause < LONGEST => {
                tokio::time::sleep(pause).await;
            }
            done => return done,
        }
    }
    request().await
}

/// Whether the same request may succeed later. What the storage says about the object itself does not change, and
/// neither does what it cannot do.
fn may_pass(e: &StoreError) -> bool {
    match e {
        StoreError::Store(e) => !std::iter::once(e)
            .chain(e.causes())
            .any(|e| e.error_class() == ErrorClass::KrishivUnsupportedFeature),
        StoreError::Damaged { .. }
        | StoreError::Missing { .. }
        | StoreError::Exists { .. }
        | StoreError::Version { .. } => false,
    }
}

/// The files of another [`StateFiles`], with every failed read, size and listing repeated. Writes and deletes are
/// passed on once.
pub(crate) struct PatientReads(pub(crate) Arc<dyn StateFiles>);

impl fmt::Debug for PatientReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl StateFiles for PatientReads {
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.0.create(name, chunks)
    }

    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>> {
        self.0.upload(name)
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>> {
        repeated(move || self.0.read(name, range.clone())).boxed()
    }

    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>> {
        repeated(move || self.0.size(name)).boxed()
    }

    /// The whole listing is read before its first object is passed on, because a new try starts from the front.
    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>> {
        let all = repeated(move || self.0.list(dir).try_collect::<Vec<_>>());
        stream::once(all)
            .map_ok(|files| stream::iter(files.into_iter().map(Ok)))
            .try_flatten()
            .boxed()
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.0.delete(name)
    }

    fn sync_dir<'a>(&'a self, dir: &'a str) -> BoxFuture<'a, Result<(), StoreError>> {
        self.0.sync_dir(dir)
    }

    fn sweep_staging<'a>(
        &'a self,
        dir: &'a str,
        doomed: Doomed,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.0.sweep_staging(dir, doomed)
    }
}

#[cfg(test)]
mod tests;
