// SPDX-License-Identifier: Apache-2.0
//! Reading the state a checkpoint names, without opening it: what the `statestore` data source does beside a running
//! query. A read writes nothing, takes no instance from the budget and fences no writer.

use std::ops::Range;

use bytes::Bytes;
use futures::stream::BoxStream;

use crate::key::StateSlot;
use crate::snapshot::StateSnapshot;
use crate::verify::VerifyError;

/// The rows of one state in a snapshot, in key order.
pub type SnapshotRows = BoxStream<'static, Result<(Bytes, Bytes), VerifyError>>;

/// A backend whose snapshots can be read while another process, or nobody, has them open.
pub trait SnapshotSource: Send + Sync {
    /// The rows of the state in `slot`, as `snapshot` left them, whose key group is in `groups`. Groups the
    /// snapshot does not own give no rows. Nothing is read before the first poll.
    ///
    /// A snapshot that is removed during the read ends the stream with [`VerifyError::Missing`]: the rows before it are
    /// right, but not all.
    fn rows(&self, snapshot: &StateSnapshot, groups: Range<u32>, slot: StateSlot) -> SnapshotRows;
}
