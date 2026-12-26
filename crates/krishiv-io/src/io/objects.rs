// SPDX-License-Identifier: Apache-2.0
//! Whole-object requests of [`IoContext`]: put, create-only put and get.

use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, PutMode, PutOptions, PutPayload};

use super::{Direction, IoContext, Lane, PutIfAbsent, ScheduledRequest, StoreId, transient};
use crate::error::{Result, write_failed};

impl IoContext {
    /// Writes `bytes` as the whole object `path` in `store` (a marker file,
    /// an empty data file), retried like every request.
    ///
    /// # Errors
    /// `TASK_WRITE_FAILED` if the store refuses.
    pub async fn put_object(&self, store: &StoreId, path: &Path, bytes: Bytes) -> Result<()> {
        let (s, lane) = self.sched.store(store)?;
        let display = format!("{store}/{path}");
        self.put(&s, &lane, path, &display, PutPayload::from_bytes(bytes))
            .await
    }

    /// Creates the object `path` only if there is none (`If-None-Match: *`
    /// / `PutMode::Create`): the primitive of the commit log. A transient
    /// failure or a timed-out response is never retried blind: the object
    /// is read back, and one holding exactly `bytes` means the write
    /// landed, so it counts as created.
    ///
    /// # Errors
    /// `TASK_WRITE_FAILED` if the store refuses or after retries.
    pub async fn put_if_absent(
        &self,
        store: &StoreId,
        path: &Path,
        bytes: Bytes,
    ) -> Result<PutIfAbsent> {
        let (s, lane) = self.sched.store(store)?;
        self.create(&s, &lane, store, path, PutPayload::from_bytes(bytes))
            .await
    }

    /// Creates an immutable object, such as a table's data or metadata file: an
    /// object already at `path` is a failure and is never replaced. A store
    /// without conditional creation ([`PutIfAbsent::Unsupported`]) gets a plain
    /// put, so there the create-only guarantee does not hold.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries;
    /// `TASK_WRITE_FAILED` when an object is already there.
    pub async fn create_object(&self, store: &StoreId, path: &Path, bytes: Bytes) -> Result<()> {
        let (s, lane) = self.sched.store(store)?;
        self.create_or_put(&s, &lane, store, path, PutPayload::from_bytes(bytes))
            .await
    }

    pub(super) async fn create_or_put(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: PutPayload,
    ) -> Result<()> {
        let display = format!("{store}/{path}");
        match self.create(s, lane, store, path, payload.clone()).await? {
            PutIfAbsent::Created => Ok(()),
            PutIfAbsent::Exists => Err(write_failed(
                &display,
                "an object is already there and is not replaced",
            )),
            PutIfAbsent::Unsupported => self.put(s, lane, path, &display, payload).await,
        }
    }

    pub(super) async fn create(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: PutPayload,
    ) -> Result<PutIfAbsent> {
        let cfg = &self.sched.config;
        let display = format!("{store}/{path}");
        let mut attempt = 0;
        let mut maybe_landed = false;
        loop {
            let r = {
                let _permit = lane.admit(Direction::Write, path).await?;
                self.count(|c| &c.requests, 1);
                let opts = PutOptions {
                    mode: PutMode::Create,
                    extensions: ScheduledRequest.into_extensions(),
                    ..PutOptions::default()
                };
                tokio::time::timeout(cfg.request_timeout, s.put_opts(path, payload.clone(), opts))
                    .await
            };
            let retry_after = match r {
                Ok(Ok(_)) => {
                    self.count(|c| &c.bytes_written, payload.content_length() as u64);
                    return Ok(PutIfAbsent::Created);
                }
                Ok(Err(
                    object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. },
                )) => return Ok(PutIfAbsent::Unsupported),
                Ok(Err(object_store::Error::AlreadyExists { .. })) => {
                    // After an unanswered attempt the object may be ours.
                    if maybe_landed && self.holds(s, lane, store, path, &payload).await? {
                        return Ok(PutIfAbsent::Created);
                    }
                    return Ok(PutIfAbsent::Exists);
                }
                Ok(Err(e)) => match transient(&e) {
                    Some(retry_after) => {
                        maybe_landed = true;
                        retry_after
                    }
                    None => return Err(write_failed(&display, &e.to_string())),
                },
                Err(_elapsed) => {
                    maybe_landed = true;
                    None
                }
            };
            if attempt >= cfg.max_retries {
                // The last answer may be a lost one: an object holding our bytes is a success.
                if maybe_landed
                    && self
                        .holds(s, lane, store, path, &payload)
                        .await
                        .unwrap_or(false)
                {
                    return Ok(PutIfAbsent::Created);
                }
                return Err(write_failed(&display, "gave up after retries"));
            }
            self.count(|c| &c.retries, 1);
            tokio::time::sleep(self.sched.backoff(attempt, retry_after)).await;
            attempt += 1;
        }
    }

    /// Whether the object at `path` holds exactly `payload`.
    async fn holds(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
        payload: &PutPayload,
    ) -> Result<bool> {
        let found = self.read_whole(s, lane, store, path).await?;
        Ok(found.is_some_and(|b| b == Bytes::from(payload.clone())))
    }

    /// The whole object `path` of `store`, or `None` if there is none.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn get_object(&self, store: &StoreId, path: &Path) -> Result<Option<Bytes>> {
        let (s, lane) = self.sched.store(store)?;
        self.read_whole(&s, &lane, store, path).await
    }

    async fn read_whole(
        &self,
        s: &Arc<dyn ObjectStore>,
        lane: &Lane,
        store: &StoreId,
        path: &Path,
    ) -> Result<Option<Bytes>> {
        self.metadata_request(lane, store, path, || async {
            let opts = GetOptions {
                extensions: ScheduledRequest.into_extensions(),
                ..GetOptions::default()
            };
            match s.get_opts(path, opts).await {
                Ok(r) => r.bytes().await.map(Some),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }
}
