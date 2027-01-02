// SPDX-License-Identifier: Apache-2.0
//! [`IoContext::get_object_up_to`]: a whole object in one request, refused by its size before its body is read.

use bytes::Bytes;
use object_store::GetOptions;
use object_store::path::Path;

use super::{IoContext, ScheduledRequest, StoreId};
use crate::error::Result;

/// What [`IoContext::get_object_up_to`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ObjectUpTo {
    /// The whole object.
    Found(Bytes),
    /// The object has this many bytes, more than the limit. Its body was not read.
    TooLarge(u64),
    /// There is no such object.
    Missing,
}

impl IoContext {
    /// The whole object `path` of `store` when it has at most `limit` bytes. One plain GET, so it works with a
    /// web server that answers neither `HEAD` nor a range. The size is the one the store states.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn get_object_up_to(
        &self,
        store: &StoreId,
        path: &Path,
        limit: u64,
    ) -> Result<ObjectUpTo> {
        let (s, lane) = self.sched.store(store)?;
        let got = self
            .metadata_request(&lane, store, path, || async {
                let opts = GetOptions {
                    extensions: ScheduledRequest.into_extensions(),
                    ..GetOptions::default()
                };
                match s.get_opts(path, opts).await {
                    Ok(r) if r.meta.size > limit => Ok(ObjectUpTo::TooLarge(r.meta.size)),
                    Ok(r) => r.bytes().await.map(ObjectUpTo::Found),
                    Err(object_store::Error::NotFound { .. }) => Ok(ObjectUpTo::Missing),
                    Err(e) => Err(e),
                }
            })
            .await?;
        if let ObjectUpTo::Found(bytes) = &got {
            let read = bytes.len() as u64;
            self.count(|c| &c.bytes_read, read);
            self.locations.add(&lane.place, read, 0);
        }
        Ok(got)
    }
}
