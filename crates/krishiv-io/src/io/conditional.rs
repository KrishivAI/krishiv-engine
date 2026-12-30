// SPDX-License-Identifier: Apache-2.0
//! The check that a store refuses a second create of one object, before anything is committed to
//! it ([`IoContext::require_exclusive_create`]).

use std::collections::HashSet;
use std::hash::BuildHasher as _;
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use krishiv_common::error::KrishivObjectStoreCreateNotExclusive;
use object_store::path::Path;

use super::{IoContext, PutIfAbsent, Result, StoreId};

/// The stores seen to refuse a second create. Only that answer is kept: a refused store is asked
/// again, so one that was fixed works without a restart. At [`MAX_PROVEN`] stores it starts over:
/// a write's private registration of a store is a store of its own here.
#[derive(Default)]
pub(super) struct Proven(Mutex<HashSet<StoreId>>);

const MAX_PROVEN: usize = 1024;

impl Proven {
    fn contains(&self, store: &StoreId) -> bool {
        let proven = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        proven.contains(store)
    }

    fn insert(&self, store: &StoreId) {
        let mut proven = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if proven.len() >= MAX_PROVEN {
            proven.clear();
        }
        proven.insert(store.clone());
    }
}

impl IoContext {
    /// Checks that `store` refuses a second create of one object, which is all that keeps two
    /// writers from both winning one commit. [`Self::put_if_absent`] cannot tell a store that
    /// ignores `If-None-Match` from one that honours it: every create succeeds there. Creates one
    /// hidden object in `dir` twice, then deletes it, once per remote store and scheduler. Local
    /// and in-memory stores are not asked.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE` when the store has no conditional create or
    /// ignores it; `TASK_WRITE_FAILED` if it refuses the write or after retries.
    pub async fn require_exclusive_create(&self, store: &StoreId, dir: &Path) -> Result<()> {
        if !store.is_remote() || self.sched.exclusive_create.contains(store) {
            return Ok(());
        }
        // Unique, so another process's probe never answers for this one.
        let id = std::collections::hash_map::RandomState::new()
            .hash_one((std::process::id(), std::time::SystemTime::now()));
        let probe = dir.clone().join(format!(".create-probe-{id:016x}"));
        // Different bytes: after a lost answer the object is read back and compared.
        let first = self
            .put_if_absent(store, &probe, Bytes::from_static(b"1"))
            .await?;
        let second = if first == PutIfAbsent::Unsupported {
            Ok(first)
        } else {
            let second = self
                .put_if_absent(store, &probe, Bytes::from_static(b"2"))
                .await;
            // The object left behind is harmless, and a store that forbids deletes can commit.
            if let Err(e) = self.delete(store, &probe).await {
                tracing::debug!("the probe object {store}/{probe} was not deleted: {e}");
            }
            second
        };
        let answer = match second? {
            PutIfAbsent::Exists => {
                self.sched.exclusive_create.insert(store);
                return Ok(());
            }
            PutIfAbsent::Created => "accepted",
            PutIfAbsent::Unsupported => "not supported",
        };
        Err(KrishivObjectStoreCreateNotExclusive {
            location: format!("{store}/{dir}"),
            answer: answer.to_owned(),
        }
        .into())
    }
}

#[cfg(test)]
mod tests;
