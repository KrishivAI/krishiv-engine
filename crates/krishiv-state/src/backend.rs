// SPDX-License-Identifier: Apache-2.0
//! The state backend interface (S0 §4): a backend opens one handle per (namespace, key-group
//! range); a handle buffers the writes of the epoch being committed and makes them visible at
//! `commit_epoch`, which returns the [`StateSnapshot`] the checkpoint manifest stores. Internal
//! interfaces (ADR 0026: no stability promise).

use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::EpochId;

use crate::key::KeyRef;
use crate::snapshot::{StateNamespace, StateSnapshot};

/// Result alias for this crate.
pub type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// A state backend (`Memory` now, `SlateDb` in S6).
pub trait StateBackend: Send + Sync + fmt::Debug {
    /// Opens the state of `ns` for the key groups `groups` (`end <= KEY_GROUPS`): empty when
    /// `from` is `None`, else as `from` left it. This is the only restore path.
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        groups: Range<u32>,
        from: Option<&'a StateSnapshot>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>>;
}

/// One open state: reads see committed epochs only; writes are buffered until `commit_epoch`.
pub trait StateHandle: Send {
    /// The values of `keys` (sorted) committed at or before `at` (never uncommitted writes).
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>>;

    /// The committed entries with `from <= key < to` at `at`, in key order.
    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>>;

    /// A write of the epoch being committed; visible only after `commit_epoch`.
    fn put(&mut self, key: Bytes, value: Bytes);

    /// A delete of the epoch being committed.
    fn delete(&mut self, key: Bytes);

    /// Deletes every key in `[from, to)` (eviction below a watermark): a buffered write of the
    /// epoch, visible at `commit_epoch`.
    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>);

    /// Bytes of buffered writes not yet flushed.
    fn buffered_bytes(&self) -> usize;

    /// Writes buffered writes as uncommitted backend objects and releases their memory;
    /// visibility still comes only with `commit_epoch`.
    fn flush(&mut self) -> BoxFuture<'_, Result<()>>;

    /// Commits the epoch's writes; resolves only when everything the snapshot names is durable.
    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>>;
}

/// `INTERNAL_ERROR`, for a broken engine invariant.
pub(crate) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
