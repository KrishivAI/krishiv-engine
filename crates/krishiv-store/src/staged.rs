// SPDX-License-Identifier: Apache-2.0
//! [`StagedStore`]: the store of one write job whose changes appear all at once.

use futures::future::BoxFuture;
use object_store::ObjectStore;

/// A store that holds back every change until [`publish`](Self::publish).
pub trait StagedStore: ObjectStore {
    /// Makes every staged change visible at once. Dropping the store instead discards them.
    fn publish(&self) -> BoxFuture<'_, crate::Result<()>>;
}
