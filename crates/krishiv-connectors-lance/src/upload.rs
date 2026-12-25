// SPDX-License-Identifier: Apache-2.0
//! [`OrderedUpload`]: `object_store`'s multipart upload over [`Upload`], which takes bytes in order.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex as SyncMutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::FutureExt;
use krishiv_common::error::KrishivError;
use krishiv_io::io::Upload;
use object_store::{
    Error as StoreError, MultipartUpload, PutPayload, PutResult, Result as StoreResult, UploadPart,
};
use tokio::sync::Mutex;

use crate::store::failed;

/// Parts are queued in the order `put_part` is called and written in that order, whichever of the
/// returned futures runs first. A part's future is done when its bytes are accepted; `complete`
/// waits until all are stored. Dropping the upload aborts it.
///
/// The bytes held here are not yet counted in the query's memory: that comes with Lance writes.
pub(crate) struct OrderedUpload {
    /// Parts not yet written.
    queue: Arc<SyncMutex<VecDeque<PutPayload>>>,
    state: Arc<Mutex<State>>,
    /// Run when `complete` is done, whether or not it succeeded.
    completed: Box<dyn Fn() + Send + Sync>,
}

struct State {
    /// `None` when it failed, was aborted or completed, or a write was dropped half way.
    upload: Option<Upload>,
    /// Why it failed: every later call returns it, since Lance may report any of them.
    error: Option<KrishivError>,
}

impl State {
    fn fail(&mut self, error: KrishivError) -> StoreError {
        self.error = Some(error.clone());
        failed(error)
    }

    fn take(&mut self) -> StoreResult<Upload> {
        self.upload.take().ok_or_else(|| match &self.error {
            Some(error) => failed(error.clone()),
            None => closed(),
        })
    }
}

impl OrderedUpload {
    pub(crate) fn new(upload: Upload, completed: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            queue: Arc::default(),
            state: Arc::new(Mutex::new(State {
                upload: Some(upload),
                error: None,
            })),
            completed: Box::new(completed),
        }
    }
}

impl fmt::Debug for OrderedUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedUpload").finish_non_exhaustive()
    }
}

/// Writes every queued part. The upload is out of `state` while it is written, so an error, or a
/// caller that stops waiting, leaves `None` and never a file with a part missing.
async fn drain(queue: &SyncMutex<VecDeque<PutPayload>>, state: &mut State) -> StoreResult<()> {
    let mut upload = state.take()?;
    loop {
        let next = queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        let Some(part) = next else { break };
        for bytes in part {
            let bytes: Bytes = bytes;
            if let Err(error) = upload.write(bytes).await {
                return Err(state.fail(error));
            }
        }
    }
    state.upload = Some(upload);
    Ok(())
}

#[async_trait]
impl MultipartUpload for OrderedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(data);
        let (queue, state) = (Arc::clone(&self.queue), Arc::clone(&self.state));
        async move { drain(&queue, &mut *state.lock().await).await }.boxed()
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let mut state = self.state.lock().await;
        drain(&self.queue, &mut state).await?;
        let finished = state.take()?.finish().await;
        // Also after an error: the object may be there although the answer was lost.
        (self.completed)();
        finished.map_err(|error| state.fail(error))?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    /// Waits for a part that is being written; drop its future first to stop it.
    async fn abort(&mut self) -> StoreResult<()> {
        let mut state = self.state.lock().await;
        // Already closed: the upload was aborted when it was dropped.
        if let Some(upload) = state.upload.take() {
            upload.abort().await;
        }
        Ok(())
    }
}

fn closed() -> StoreError {
    StoreError::Generic {
        store: "krishiv",
        source: "the upload has failed or is finished".into(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use krishiv_io::io::FaultStore;
    use krishiv_io::{IoConfig, IoScheduler, StoreId};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};

    use super::*;

    const MIB: usize = 1 << 20;

    struct Rig {
        inner: Arc<InMemory>,
        fault: Arc<FaultStore>,
        path: Path,
        upload: OrderedUpload,
    }

    /// An upload in parts of 5 MiB, the smallest allowed.
    fn rig() -> Rig {
        let inner = Arc::new(InMemory::new());
        let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
        let sched = IoScheduler::new(IoConfig {
            multipart_part_bytes: 1,
            ..IoConfig::default()
        });
        let id = StoreId::new("memory://t");
        sched.register_store(id.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
        let path = Path::from("t/a");
        let upload = sched.context().upload(&id, path.clone()).unwrap();
        Rig {
            inner,
            fault,
            path,
            upload: OrderedUpload::new(upload, || {}),
        }
    }

    fn part(byte: u8, len: usize) -> PutPayload {
        vec![byte; len].into()
    }

    /// Checks the object is 6 MiB of 1, 3 MiB of 2 and 7 MiB of 3.
    async fn check_stored(rig: &Rig) {
        let got = rig.inner.get(&rig.path).await.unwrap();
        let got = got.bytes().await.unwrap();
        let want = [vec![1; 6 * MIB], vec![2; 3 * MIB], vec![3; 7 * MIB]].concat();
        // Not `assert_eq!`, which would print both.
        assert!(got == want, "{} bytes, not in order", got.len());
        assert_eq!(rig.fault.stats().uploads_completed, 1);
    }

    #[tokio::test]
    async fn parts_polled_out_of_order_are_stored_in_order() {
        let mut rig = rig();
        let first = rig.upload.put_part(part(1, 6 * MIB));
        let second = rig.upload.put_part(part(2, 3 * MIB));
        let third = rig.upload.put_part(part(3, 7 * MIB));
        third.await.unwrap();
        first.await.unwrap();
        second.await.unwrap();
        rig.upload.complete().await.unwrap();
        check_stored(&rig).await;
    }

    #[tokio::test]
    async fn complete_writes_the_parts_nobody_polled() {
        let mut rig = rig();
        rig.upload.put_part(part(1, 6 * MIB)).await.unwrap();
        drop(rig.upload.put_part(part(2, 3 * MIB)));
        drop(rig.upload.put_part(part(3, 7 * MIB)));
        rig.upload.complete().await.unwrap();
        check_stored(&rig).await;
    }

    /// Some of the part's bytes may be written, so the object cannot be finished.
    #[tokio::test]
    async fn a_part_dropped_while_it_is_written_fails_the_upload() {
        let mut rig = rig();
        rig.fault.set_latency(Duration::from_secs(60));
        // More parts than are sent at once, so the write has to wait.
        let write = rig.upload.put_part(part(1, 40 * MIB));
        assert!(write.now_or_never().is_none());
        let error = rig.upload.complete().await.unwrap_err();
        assert!(error.to_string().contains("has failed"), "{error}");
        rig.upload.abort().await.unwrap();
        rig.inner.head(&rig.path).await.unwrap_err();
    }

    #[tokio::test]
    async fn a_failed_part_aborts_the_upload_and_leaves_no_object() {
        let mut rig = rig();
        rig.fault.fail_next_puts(1);
        // The failure is seen by a later write or at the end.
        let _ = rig.upload.put_part(part(1, 6 * MIB)).await;
        // Both calls say why, not only that the upload is closed.
        for _ in 0..2 {
            let error = rig.upload.complete().await.unwrap_err();
            let StoreError::Generic { source, .. } = &error else {
                panic!("{error}");
            };
            assert!(source.is::<KrishivError>(), "{error}");
        }
        rig.upload.abort().await.unwrap();
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        let stats = rig.fault.stats();
        assert_eq!((stats.uploads_completed, stats.uploads_aborted), (0, 1));
        rig.inner.head(&rig.path).await.unwrap_err();
    }

    #[tokio::test]
    async fn an_aborted_upload_leaves_no_object() {
        let mut rig = rig();
        rig.upload.put_part(part(1, 6 * MIB)).await.unwrap();
        rig.upload.abort().await.unwrap();
        assert_eq!(rig.fault.stats().uploads_aborted, 1);
        rig.upload.complete().await.unwrap_err();
        rig.inner.head(&rig.path).await.unwrap_err();
    }
}
