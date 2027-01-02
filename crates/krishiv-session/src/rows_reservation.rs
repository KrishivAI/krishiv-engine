// SPDX-License-Identifier: Apache-2.0
//! The memory charge of rows a refresh holds until its commit: materialized views (`mv/refresh.rs`)
//! and pipeline datasets (`pipelines/refresh.rs`).

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_memory::{ConsumerId, MemoryPool};

/// The rows of a refresh, charged to the engine's memory pool until they are written.
pub(crate) struct RowsReservation {
    pool: Arc<dyn MemoryPool>,
    consumer: ConsumerId,
    bytes: usize,
}

impl RowsReservation {
    pub(crate) fn new(memory: &Arc<dyn MemoryPool>) -> Self {
        let pool = memory.child("mv_refresh", None);
        let consumer = pool.register("mv_refresh", None);
        Self {
            pool,
            consumer,
            bytes: 0,
        }
    }

    /// Charges `bytes` more, or fails at the memory limit.
    pub(crate) fn reserve(&mut self, bytes: usize) -> Result<(), KrishivError> {
        self.pool.try_reserve(self.consumer, bytes)?;
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }
}

impl std::fmt::Debug for RowsReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowsReservation")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl Drop for RowsReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.release(self.consumer, self.bytes);
        }
        self.pool.unregister(self.consumer);
    }
}
