// SPDX-License-Identifier: Apache-2.0
//! What the incremental-view operators share: a state namespace of a task with the writes held since the last
//! checkpoint, entries whose value is a weight, and the Δ of an epoch as one set of columns.

use std::ops::Range;

use arrow_array::{Array, ArrayRef};
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;
use krishiv_common::error::{CannotLoadStateStoreUncategorized, InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_exec::aggregate::{AggregateOutput, AggregateSpec};
use krishiv_exec::rows::norm_key::prefix_successor;
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, StateBackend, StateHandle, StateNamespace, StateSnapshot};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::join::overlay::{Overlay, Span};
use crate::released::ReleasedThrough;

/// Reads see the last committed state.
pub(crate) const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The bytes of one slice of a key's stored entries.
pub(crate) const LOAD_SLICE_BYTES: usize = 64 * 1024;

/// The flag byte of a value without a TTL stamp (S14); the operator's own bytes follow it.
pub(crate) const NO_TTL: u8 = 0x00;

/// The snapshots of `restore` that a task with the key groups `groups` opens `namespace` from: several after a
/// rescale, none for a query that starts without a checkpoint. The backend checks that together they cover `groups`.
///
/// # Errors
/// An internal error when the restore has snapshots, but none of `namespace` holds any of `groups`.
pub(crate) fn sources(
    restore: &[StateSnapshot],
    namespace: &StateNamespace,
    groups: &Range<u32>,
) -> Result<Vec<StateSnapshot>> {
    let from: Vec<StateSnapshot> = restore
        .iter()
        .filter(|snapshot| {
            snapshot.namespace == *namespace
                && snapshot.groups.start < groups.end
                && snapshot.groups.end > groups.start
        })
        .cloned()
        .collect();
    if from.is_empty() && !restore.is_empty() {
        return Err(internal(format!(
            "no snapshot of the state `{}` covers key groups {}..{}",
            namespace.name, groups.start, groups.end
        )));
    }
    Ok(from)
}

/// What evaluating an epoch's Δ did.
pub(crate) enum Evaluated {
    /// The Δ is in the overlay; its output, if any row changed.
    Done(Option<Batch>),
    /// The pool refused these bytes and nothing changed, so the barrier can be tried again.
    NeedMemory(usize),
}

/// Gives back all of `memory` but `held` after the pool refused `missing` bytes. The retry asks for all of it again,
/// so what was given back is part of what it needs.
pub(crate) fn refused(memory: &mut Reservation, held: usize, missing: usize) -> Evaluated {
    let released = memory.size().saturating_sub(held);
    memory.shrink(released);
    Evaluated::NeedMemory(released.saturating_add(missing))
}

/// Makes `memory` hold `bytes`; returns the bytes that are missing when the pool refuses them.
pub(crate) fn resize(memory: &mut Reservation, bytes: usize) -> Option<usize> {
    let size = memory.size();
    if bytes <= size {
        memory.shrink(size - bytes);
        return None;
    }
    let missing = bytes - size;
    memory.try_grow(missing).is_err().then_some(missing)
}

/// What an epoch's Δ of `rows` rows in `pending_bytes` of batches needs before any state is read: its columns joined,
/// its encoded keys, and its rows consolidated.
pub(crate) fn epoch_scratch(pending_bytes: usize, rows: usize) -> usize {
    3 * pending_bytes + rows * 128
}

/// One state namespace of a task: what is committed, and the writes since.
pub(crate) struct Table {
    pub(crate) handle: Box<dyn StateHandle>,
    pub(crate) overlay: Overlay,
    released: ReleasedThrough,
}

impl Table {
    /// Opens `namespace` for the key groups of a task, from the snapshots of `restore` that hold some of them.
    pub(crate) async fn open(
        backend: &dyn StateBackend,
        restore: &[StateSnapshot],
        namespace: StateNamespace,
        ctx: &StreamTaskContext,
    ) -> Result<Self> {
        let groups = &ctx.key_groups;
        let from = sources(restore, &namespace, groups)?;
        let handle = backend
            .open(&namespace, ctx.generation, groups.clone(), &from)
            .await?;
        Ok(Self {
            handle,
            overlay: Overlay::default(),
            released: ctx.released.clone(),
        })
    }

    /// Every entry whose state key starts with `norm_key`, without its key group, and its weight; not charged.
    ///
    /// `&mut`, because a state handle is not `Sync`: a shared borrow held over the await would not be `Send`.
    #[cfg(test)]
    pub(crate) async fn entries(
        &mut self,
        norm_key: &[u8],
        group: KeyGroup,
    ) -> Result<Vec<(Vec<u8>, i64)>> {
        let prefix = encode_key(group, norm_key);
        let to =
            prefix_successor(&prefix).ok_or_else(|| internal("a state key without a successor"))?;
        let skip = prefix.len() - norm_key.len();
        let span = Span {
            from: &prefix,
            to: &to,
            committed_from: &prefix,
        };
        let chunk = self
            .overlay
            .read(self.handle.as_ref(), LAST_COMMIT, span, usize::MAX)
            .await?;
        if chunk.next.is_some() {
            return Err(internal("the entries of a key were not read whole"));
        }
        chunk
            .entries
            .into_iter()
            .map(|(key, value)| Ok((key.get(skip..).unwrap_or(&[]).to_vec(), weight_of(&value)?)))
            .collect()
    }

    /// Gives `each` every entry whose state key starts with `norm_key`, without its key group, and its weight. The
    /// entries are read in slices, and each slice is charged to `memory` before it is copied; returns the bytes that
    /// are missing when the pool refuses one.
    pub(crate) async fn load_entries(
        &mut self,
        norm_key: &[u8],
        group: KeyGroup,
        memory: &mut Reservation,
        mut each: impl FnMut(Vec<u8>, i64) + Send,
    ) -> Result<Option<usize>> {
        let mut from = encode_key(group, norm_key);
        let to =
            prefix_successor(&from).ok_or_else(|| internal("a state key without a successor"))?;
        let skip = from.len() - norm_key.len();
        loop {
            let span = Span {
                from: &from,
                to: &to,
                committed_from: &from,
            };
            let chunk = self
                .overlay
                .read(self.handle.as_ref(), LAST_COMMIT, span, LOAD_SLICE_BYTES)
                .await?;
            let bytes = chunk
                .entries
                .iter()
                .map(|(key, value)| Overlay::entry_bytes(key, value))
                .sum();
            if memory.try_grow(bytes).is_err() {
                return Ok(Some(bytes));
            }
            for (key, value) in chunk.entries {
                each(key.get(skip..).unwrap_or(&[]).to_vec(), weight_of(&value)?);
            }
            match chunk.next {
                Some(next) => from = next,
                None => return Ok(None),
            }
        }
    }

    /// Holds the entry's new weight until the next checkpoint; a weight of zero deletes it.
    pub(crate) fn set_weight(&mut self, key: Bytes, weight: i64) {
        if weight == 0 {
            self.overlay.delete(key);
        } else {
            self.overlay.put(key, weight_value(weight));
        }
    }

    /// Writes what is held to the state and commits it.
    pub(crate) async fn commit(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        self.overlay.drain_into(self.handle.as_mut()).await?;
        self.released.commit(self.handle.as_mut(), epoch).await
    }
}

/// The output schema of an aggregate node a stream evaluates whole.
///
/// # Errors
/// An internal error for a partial aggregate; the errors of [`AggregateSpec::output_schema`].
pub(crate) fn final_schema(aggregate: &AggregateSpec) -> Result<SchemaRef> {
    if aggregate.output != AggregateOutput::Final {
        return Err(internal("a stream aggregate must return final values"));
    }
    aggregate.output_schema()
}

pub(crate) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

pub(crate) fn corrupt(message: impl Into<String>) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

/// An Arrow kernel's failure on columns the operator built itself.
pub(crate) fn arrow_error(e: &ArrowError) -> KrishivError {
    internal(format!(
        "a stream operator could not build its columns: {e}"
    ))
}

pub(crate) fn weight_value(weight: i64) -> Bytes {
    let mut value = Vec::with_capacity(9);
    value.push(NO_TTL);
    value.extend_from_slice(&weight.to_be_bytes());
    value.into()
}

pub(crate) fn weight_of(value: &[u8]) -> Result<i64> {
    match value.split_first() {
        Some((&NO_TTL, weight)) => <[u8; 8]>::try_from(weight).ok().map(i64::from_be_bytes),
        _ => None,
    }
    // An entry of weight 0 is deleted, so a stored weight is positive.
    .filter(|&weight| weight > 0)
    .ok_or_else(|| corrupt(format!("a weight entry of {} bytes", value.len())))
}

/// The key group of a row, refused when another task owns it.
pub(crate) fn own_group(group: u16, groups: &Range<u32>) -> Result<KeyGroup> {
    KeyGroup::new(u32::from(group))
        .filter(|_| groups.contains(&u32::from(group)))
        .ok_or_else(|| internal(format!("a row of key group {group} reached the wrong task")))
}

/// The columns of the Δ's batches joined, and one weight per row. `batches` is not empty.
pub(crate) fn concat(batches: &[Batch], columns: usize) -> Result<(Vec<ArrayRef>, Vec<i64>)> {
    let joined = (0..columns)
        .map(|column| {
            let parts: Vec<&dyn Array> = batches
                .iter()
                .map(|batch| batch.data().column(column).as_ref())
                .collect();
            arrow_select::concat::concat(&parts)
                .map_err(|e| internal(format!("a stream operator could not join its input: {e}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut weights = Vec::new();
    for batch in batches {
        let rows = batch.data().num_rows();
        match batch.weights() {
            Weights::Const(weight) => weights.extend(std::iter::repeat_n(*weight, rows)),
            Weights::Column(column) => weights.extend_from_slice(column.values()),
        }
    }
    Ok((joined, weights))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_positive_stored_weight_is_read() {
        assert_eq!(weight_of(&weight_value(3)).expect("a weight"), 3);
        for bad in [0, -1, i64::MIN] {
            weight_of(&weight_value(bad)).expect_err("no entry has this weight");
        }
        let value = weight_value(1);
        weight_of(&value[..8]).expect_err("cut short");
        weight_of(&[&[1], &value[1..]].concat()).expect_err("another flag");
    }
}
