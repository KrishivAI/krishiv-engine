// SPDX-License-Identifier: Apache-2.0
//! What the incremental-view operators share: a state namespace of a task with the writes held since the last
//! checkpoint, entries whose value is a weight, and the Δ of an epoch as one set of columns.

use std::ops::Range;

use arrow_array::{Array, ArrayRef};
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivIvmLateRetraction, KrishivIvmStateCorrupt,
};
use krishiv_exec::Result;
use krishiv_exec::aggregate::{AggregateOutput, AggregateSpec};
use krishiv_exec::rows::norm_key::prefix_successor;
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, key_group_of};
use krishiv_state::{
    KeyGroup, StateBackend, StateHandle, StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::join::overlay::{Overlay, Span};
use crate::late_rows::LateRows;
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
    /// Whose state it is, for the error of a value that cannot be read.
    namespace: StateNamespace,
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
            namespace,
        })
    }

    /// The error of a value of this state that cannot be read. `key` is its state key, empty when not known.
    pub(crate) fn corrupt(&self, key: &[u8], reason: impl std::fmt::Display) -> KrishivError {
        state_corrupt(self.namespace.operator, &self.namespace.name, key, reason)
    }

    /// The operator's own bytes of the value stored under the state key `key`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_STATE_CORRUPT` for a value with another flag byte than [`NO_TTL`].
    pub(crate) fn body<'a>(&self, key: &[u8], value: &'a [u8]) -> Result<&'a [u8]> {
        match value.split_first() {
            Some((&NO_TTL, body)) => Ok(body),
            _ => Err(self.corrupt(key, "a value without its flag byte")),
        }
    }

    /// The weight stored under the state key `key`.
    fn weight(&self, key: &[u8], value: &[u8]) -> Result<i64> {
        weight_of(value)
            .ok_or_else(|| self.corrupt(key, format!("a weight entry of {} bytes", value.len())))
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
            .map(|(key, value)| {
                let weight = self.weight(&key, &value)?;
                Ok((key.get(skip..).unwrap_or(&[]).to_vec(), weight))
            })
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
                let weight = self.weight(&key, &value)?;
                each(key.get(skip..).unwrap_or(&[]).to_vec(), weight);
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
        self.overlay.drain_into(self.handle.as_mut());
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

/// `rows` more rows of an operator's `state` were taken back than it holds. A stream whose partitions close, `closes`,
/// cannot send such rows; in the refresh of a view the state does not match the source, which a full refresh repairs.
pub(crate) fn taken_back(
    operator: StateOperatorId,
    state: String,
    closes: bool,
    rows: impl std::fmt::Display,
) -> KrishivError {
    if closes {
        return internal(format!(
            "{rows} rows of the stream state `{state}` were taken back more often than they came"
        ));
    }
    KrishivIvmLateRetraction {
        operator_id: operator.0.to_string(),
        state_name: state,
    }
    .into()
}

/// Takes an operator's count of the late retractions it `dropped`, for [`StreamStateOp::take_late`].
///
/// [`StreamStateOp::take_late`]: crate::operator::StreamStateOp::take_late
pub(crate) fn take_dropped(operator: StateOperatorId, dropped: &mut u64) -> Vec<LateRows> {
    match std::mem::take(dropped) {
        0 => Vec::new(),
        rows => vec![LateRows {
            operator: operator.0,
            rows,
            batch: None,
            // A retraction is late against the state, not against a watermark.
            watermark_us: i64::MIN,
        }],
    }
}

pub(crate) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// The error of a value of an operator's `state` that cannot be read. `key` is its state key, which starts with the
/// key group; empty when the value was taken from its key before.
pub(crate) fn state_corrupt(
    operator: StateOperatorId,
    state: &str,
    key: &[u8],
    reason: impl std::fmt::Display,
) -> KrishivError {
    KrishivIvmStateCorrupt {
        operator_id: operator.0.to_string(),
        state_name: state.to_owned(),
        key_group: key_group_of(key).map_or_else(|| "unknown".to_owned(), |g| g.get().to_string()),
        reason: reason.to_string(),
    }
    .into()
}

/// `error` as the operator that read `state` reports it. A stream whose partitions close, `closes`, keeps Spark's
/// class of an unreadable state store; the state of a view has its own, which names the refresh that repairs it. Any
/// other error is returned as it is.
pub(crate) fn unreadable(
    operator: StateOperatorId,
    state: &str,
    closes: bool,
    key: &[u8],
    error: KrishivError,
) -> KrishivError {
    if closes || error.error_class() != ErrorClass::CannotLoadStateStoreUncategorized {
        return error;
    }
    let reason = error.cause().unwrap_or(&error).to_string();
    state_corrupt(operator, state, key, reason)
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

/// The weight of an entry, `None` for a value that is not one.
fn weight_of(value: &[u8]) -> Option<i64> {
    match value.split_first() {
        Some((&NO_TTL, weight)) => <[u8; 8]>::try_from(weight).ok().map(i64::from_be_bytes),
        _ => None,
    }
    // An entry of weight 0 is deleted, so a stored weight is positive.
    .filter(|&weight| weight > 0)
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
pub(crate) mod damage;
/// The weight of the retractions `late` counts.
#[cfg(test)]
pub(crate) fn dropped(late: Vec<LateRows>) -> u64 {
    late.iter().map(|late| late.rows).sum()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::CannotLoadStateStoreUncategorized;

    use super::*;

    #[test]
    fn dropped_retractions_are_told_once() {
        let mut count = 3;
        let told = take_dropped(StateOperatorId(7), &mut count);
        assert_eq!((told[0].operator, told[0].rows), (7, 3));
        assert!(told[0].batch.is_none());
        assert!(take_dropped(StateOperatorId(7), &mut count).is_empty());
    }

    #[test]
    fn only_a_positive_stored_weight_is_read() {
        assert_eq!(weight_of(&weight_value(3)), Some(3));
        for bad in [0, -1, i64::MIN] {
            assert_eq!(
                weight_of(&weight_value(bad)),
                None,
                "no entry has this weight"
            );
        }
        let value = weight_value(1);
        assert_eq!(weight_of(&value[..8]), None, "cut short");
        assert_eq!(
            weight_of(&[&[1], &value[1..]].concat()),
            None,
            "another flag"
        );
    }

    #[test]
    fn only_the_state_of_a_view_gets_its_own_error() {
        let key = encode_key(KeyGroup::new(7).expect("a key group"), b"k");
        let stored = || {
            KrishivError::from(CannotLoadStateStoreUncategorized {})
                .with_cause(internal("cut short"))
        };
        let error = |closes, error| unreadable(StateOperatorId(3), "rows", closes, &key, error);

        let of_a_view = error(false, stored());
        assert_eq!(of_a_view.error_class(), ErrorClass::KrishivIvmStateCorrupt);
        let text = of_a_view.to_string();
        for part in ["rows", "operator 3", "key group 7", "cut short"] {
            assert!(text.contains(part), "{part}: {text}");
        }
        let of_a_stream = error(true, stored());
        assert_eq!(
            of_a_stream.error_class(),
            ErrorClass::CannotLoadStateStoreUncategorized
        );
        let other = error(false, internal("a bug"));
        assert_eq!(other.error_class(), ErrorClass::InternalError);
    }
}
