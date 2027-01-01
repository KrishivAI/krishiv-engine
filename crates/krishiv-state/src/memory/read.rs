// SPDX-License-Identifier: Apache-2.0
//! [`SnapshotSource`] of the `Memory` backend. The rows are copied when the stream is first polled.

use std::ops::Range;

use bytes::Bytes;
use futures::stream::{self, StreamExt as _, TryStreamExt as _};

use super::{MemoryBackend, check_snapshot, lock, visible};
use crate::StateBackend as _;
use crate::key::{StateSlot, in_groups, slot_of};
use crate::read::{SnapshotRows, SnapshotSource};
use crate::snapshot::{StateSnapshot, overlap};
use crate::verify::{VerifyDepth, VerifyError};

impl MemoryBackend {
    fn rows_of(
        &self,
        snapshot: &StateSnapshot,
        groups: &Range<u32>,
        slot: StateSlot,
    ) -> Result<Vec<(Bytes, Bytes)>, VerifyError> {
        let epoch = check_snapshot(&snapshot.namespace, snapshot).map_err(VerifyError::Store)?;
        let store = lock(&self.store).map_err(VerifyError::Store)?;
        let Some(table) = store.tables.get(&snapshot.namespace) else {
            return Ok(Vec::new());
        };
        Ok(table
            .iter()
            .filter(|(k, _)| in_groups(k, groups) && slot_of(k) == Some(slot))
            .filter_map(|(k, v)| visible(v, epoch).map(|v| (k.clone(), v.clone())))
            .collect())
    }
}

impl SnapshotSource for MemoryBackend {
    fn rows(&self, snapshot: &StateSnapshot, groups: Range<u32>, slot: StateSlot) -> SnapshotRows {
        let (backend, snapshot) = (self.clone(), snapshot.clone());
        let groups = overlap(&groups, &snapshot.groups);
        stream::once(async move {
            backend.verify(&snapshot, VerifyDepth::Structure).await?;
            let rows = backend.rows_of(&snapshot, &groups, slot)?;
            Ok::<_, VerifyError>(stream::iter(rows.into_iter().map(Ok)))
        })
        .try_flatten()
        .boxed()
    }
}
