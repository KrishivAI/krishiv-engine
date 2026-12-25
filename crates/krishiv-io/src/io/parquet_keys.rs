// SPDX-License-Identifier: Apache-2.0
//! The Parquet encryption keys an [`IoContext`] reads and writes with.
use std::sync::Arc;

use super::IoContext;
use crate::parquet::encryption::ParquetKeys;

impl IoContext {
    /// This context with the server's key service for encrypted Parquet files. Without one, an encrypted
    /// column or footer is refused.
    #[must_use]
    pub fn with_parquet_keys(mut self, keys: Arc<ParquetKeys>) -> Self {
        self.parquet_keys = Some(keys);
        self
    }

    /// The key service, when the server has one.
    pub(crate) fn parquet_keys(&self) -> Option<&ParquetKeys> {
        self.parquet_keys.as_deref()
    }
}
