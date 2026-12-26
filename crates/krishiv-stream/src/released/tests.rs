// SPDX-License-Identifier: Apache-2.0
//! The released cell and the commit that reads it.

use std::sync::Mutex;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::InternalError;
use krishiv_state::{KeyRef, StateNamespace, StateOperatorId};
use krishiv_types::stream::QueryId;

use super::*;

#[test]
fn the_cell_only_rises_and_tells_epoch_zero_from_nothing() {
    let cell = ReleasedThrough::default();
    let task = cell.clone();
    assert_eq!(task.get(), None);
    cell.raise(EpochId(0));
    assert_eq!(task.get(), Some(EpochId(0)));
    cell.raise(EpochId(5));
    cell.raise(EpochId(3));
    assert_eq!(task.get(), Some(EpochId(5)));
}

/// A handle that notes its calls; the epoch in `fails` cannot be committed.
struct Calls {
    seen: Mutex<Vec<(&'static str, u64)>>,
    fails: Option<u64>,
}

impl Calls {
    fn note(&self, what: &'static str, epoch: EpochId) {
        self.seen.lock().unwrap().push((what, epoch.0));
    }
}

impl StateHandle for Calls {
    fn multi_get<'a>(
        &'a self,
        _keys: &'a [KeyRef<'a>],
        _at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>, KrishivError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn scan_range<'a>(
        &'a self,
        _from: KeyRef<'a>,
        _to: KeyRef<'a>,
        _at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes), KrishivError>> {
        Box::pin(futures::stream::empty())
    }
    fn put(&mut self, _key: Bytes, _value: Bytes) {}
    fn delete(&mut self, _key: Bytes) {}
    fn delete_range(&mut self, _from: KeyRef<'_>, _to: KeyRef<'_>) {}
    fn buffered_bytes(&self) -> usize {
        0
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
    fn commit_epoch(
        &mut self,
        epoch: EpochId,
    ) -> BoxFuture<'_, Result<StateSnapshot, KrishivError>> {
        self.note("commit", epoch);
        let failed = self.fails == Some(epoch.0);
        Box::pin(async move {
            if failed {
                return Err(InternalError {
                    message: "store down".to_owned(),
                }
                .into());
            }
            let ns = StateNamespace {
                query: QueryId(1),
                operator: StateOperatorId(0),
                name: Arc::from("agg"),
            };
            Ok(StateSnapshot::new(ns, 0..1, "memory", 1, b"h"))
        })
    }
    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.note("release", through);
        Box::pin(async {})
    }
}

/// D3: every commit is followed by the release of what departed so far; before the first release,
/// and after a failed commit, nothing is released.
#[tokio::test]
async fn a_commit_releases_the_departed_epochs_after_it() {
    let cell = ReleasedThrough::default();
    let mut handle = Calls {
        seen: Mutex::default(),
        fails: Some(12),
    };
    cell.commit(&mut handle, EpochId(10)).await.unwrap();
    cell.raise(EpochId(8));
    cell.commit(&mut handle, EpochId(11)).await.unwrap();
    assert!(cell.commit(&mut handle, EpochId(12)).await.is_err());
    assert_eq!(
        *handle.seen.lock().unwrap(),
        [
            ("commit", 10),
            ("commit", 11),
            ("release", 8),
            ("commit", 12)
        ]
    );
}
