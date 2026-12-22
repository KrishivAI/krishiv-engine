// SPDX-License-Identifier: Apache-2.0
//! [`OrderedUpload`]: `object_store`'s multipart upload over [`Upload`], which takes bytes in order.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex as SyncMutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::FutureExt;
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
    /// `None` when it failed, was aborted or completed, or a write was dropped half way.
    state: Arc<Mutex<Option<Upload>>>,
}

impl OrderedUpload {
    pub(crate) fn new(upload: Upload) -> Self {
        Self {
            queue: Arc::default(),
            state: Arc::new(Mutex::new(Some(upload))),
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
async fn drain(
    queue: &SyncMutex<VecDeque<PutPayload>>,
    state: &mut Option<Upload>,
) -> StoreResult<()> {
    let Some(mut upload) = state.take() else {
        return Err(closed());
    };
    loop {
        let next = queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        let Some(part) = next else { break };
        for bytes in part {
            let bytes: Bytes = bytes;
            upload.write(bytes).await.map_err(failed)?;
        }
    }
    *state = Some(upload);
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
        let Some(upload) = state.take() else {
            return Err(closed());
        };
        upload.finish().await.map_err(failed)?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    async fn abort(&mut self) -> StoreResult<()> {
        let mut state = self.state.lock().await;
        // Already closed: the upload was aborted when it was dropped.
        if let Some(upload) = state.take() {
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
