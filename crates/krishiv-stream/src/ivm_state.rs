// SPDX-License-Identifier: Apache-2.0
//! What the incremental-view operators share: one state of a task's operator with the writes held since the last
//! checkpoint, entries whose value is a weight, and the Δ of an epoch as one set of columns.

use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, FixedSizeListArray, StringViewArray, StructArray,
};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, SchemaRef};
use bytes::Bytes;
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, ErrorClass, InternalError, KrishivError,
    KrishivIvmLateRetraction, KrishivIvmStateCorrupt,
};
use krishiv_exec::Result;
use krishiv_exec::aggregate::{AggregateOutput, AggregateSpec};
use krishiv_exec::rows::norm_key::prefix_successor;
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, key_group_of};
use krishiv_state::{KeyGroup, StateHandle, StateOperatorId};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::join::overlay::{Overlay, Span};
use crate::late_rows::LateRows;
use crate::state_layout::{OperatorLayout, StatePlace};

/// Reads see the last committed state.
pub(crate) const LAST_COMMIT: EpochId = EpochId(u64::MAX);

/// The bytes of one slice of a key's stored entries.
pub(crate) const LOAD_SLICE_BYTES: usize = 64 * 1024;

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

/// The bytes of the rows of `batch`, their weights and the batch's own objects, which an operator charges when it holds
/// a Δ.
///
/// The rows count with their own bytes, not with those of the buffers they are slices of: an exchange gives every
/// partition a slice of the same batch, so the whole buffers would be charged once per task. The slices of all tasks add
/// up to them. The array objects are not shared: each slice has its own, also for the children of a nested column, and
/// they outweigh the rows of a small one.
pub(crate) fn held_batch_bytes(batch: &Batch) -> usize {
    let own = size_of::<Batch>() + batch.num_rows() * size_of::<i64>();
    let columns = batch.data().columns().iter().map(held_array_bytes);
    columns.fold(own, usize::saturating_add)
}

/// What an array takes besides its fields and buffers: the `Arc` that owns it, with its two counters.
const ARRAY_OWNER: usize = size_of::<ArrayRef>() + 2 * size_of::<usize>();

/// The bytes of the rows of one column or child of a held batch, and of its array objects at every depth.
fn held_array_bytes(array: &ArrayRef) -> usize {
    let nulls = array.nulls().map_or(0, |_| array.len().div_ceil(8));
    let views = array.len() * size_of::<u128>();
    // Slicing a struct or a fixed-size list slices its children into new arrays, so they are counted one by one. A
    // slice of views keeps all their text, so that is counted view by view.
    match array.data_type() {
        DataType::Struct(_) => {
            let own = ARRAY_OWNER + size_of::<StructArray>() + nulls;
            let children = array.as_struct().columns().iter().map(held_array_bytes);
            children.fold(own, usize::saturating_add)
        }
        DataType::FixedSizeList(..) => {
            let own = ARRAY_OWNER + size_of::<FixedSizeListArray>() + nulls;
            own.saturating_add(held_array_bytes(array.as_fixed_size_list().values()))
        }
        DataType::Utf8View => {
            let text = array.as_string_view().total_buffer_bytes_used();
            ARRAY_OWNER + size_of::<StringViewArray>() + nulls + views + text
        }
        DataType::BinaryView => {
            let text = array.as_binary_view().total_buffer_bytes_used();
            ARRAY_OWNER + size_of::<BinaryViewArray>() + nulls + views + text
        }
        // The children of the other nested types may be shared between slices; they count for each of them.
        _ => {
            let data = array.to_data();
            let rows = data
                .get_slice_memory_size()
                .unwrap_or_else(|_| array.get_array_memory_size());
            let objects = array
                .get_array_memory_size()
                .saturating_sub(array.get_buffer_memory_size());
            rows.saturating_add(objects)
                .saturating_add(arrays_in(&data) * ARRAY_OWNER)
        }
    }
}

/// The arrays in `data`: itself and its children at every depth.
fn arrays_in(data: &ArrayData) -> usize {
    1 + data.child_data().iter().map(arrays_in).sum::<usize>()
}

/// What an epoch's Δ of `rows` rows in `pending_bytes` of batches needs before any state is read: its columns joined,
/// its encoded keys, and its rows consolidated.
pub(crate) fn epoch_scratch(pending_bytes: usize, rows: usize) -> usize {
    3 * pending_bytes + rows * 128
}

/// One state of a task's operator: its place in the operator's handle, and the writes since the last commit.
pub(crate) struct Table {
    pub(crate) place: StatePlace,
    pub(crate) overlay: Overlay,
    /// Whose state it is, for the error of a value that cannot be read.
    operator: StateOperatorId,
    name: String,
}

impl Table {
    /// The state `name` of `operator`, which `layout` places, without writes.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `layout` has no such state.
    pub(crate) fn new(
        operator: StateOperatorId,
        layout: &OperatorLayout,
        name: &str,
    ) -> Result<Self> {
        Ok(Self {
            place: layout.place(name)?,
            overlay: Overlay::default(),
            operator,
            name: name.to_owned(),
        })
    }

    /// The error of a value of this state that cannot be read. `key` is its state key, empty when not known.
    pub(crate) fn corrupt(&self, key: &[u8], reason: impl std::fmt::Display) -> KrishivError {
        state_corrupt(self.operator, &self.name, key, reason)
    }

    /// The operator's own bytes of the value stored under the state key `key`.
    ///
    /// # Errors
    /// `KRISHIV_IVM_STATE_CORRUPT` for a value with another flag byte or schema id than the state's.
    pub(crate) fn body<'a>(&self, key: &[u8], value: &'a [u8]) -> Result<&'a [u8]> {
        (self.place.read_value(value)).map_err(|e| self.unreadable(key, e))
    }

    /// The weight stored under the state key `key`.
    fn weight(&self, key: &[u8], value: &[u8]) -> Result<i64> {
        weight_of(self.place, value).map_err(|e| self.unreadable(key, e))
    }

    fn unreadable(&self, key: &[u8], error: KrishivError) -> KrishivError {
        unreadable(self.operator, &self.name, false, key, error)
    }

    /// Every entry whose state key starts with `norm_key`, without its key group and slot, and its weight; not charged.
    #[cfg(test)]
    pub(crate) async fn entries(
        &self,
        handle: &dyn StateHandle,
        norm_key: &[u8],
        group: KeyGroup,
    ) -> Result<Vec<(Vec<u8>, i64)>> {
        let prefix = encode_key(group, self.place.slot, norm_key);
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
            .read(handle, LAST_COMMIT, span, usize::MAX)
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

    /// Gives `each` every entry whose state key starts with `norm_key`, without its key group and slot, and its
    /// weight. The entries are read in slices, and each slice is charged to `memory` before it is copied; returns the
    /// bytes that are missing when the pool refuses one.
    pub(crate) async fn load_entries(
        &self,
        handle: &dyn StateHandle,
        norm_key: &[u8],
        group: KeyGroup,
        memory: &mut Reservation,
        mut each: impl FnMut(Vec<u8>, i64) + Send,
    ) -> Result<Option<usize>> {
        let mut from = encode_key(group, self.place.slot, norm_key);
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
                .read(handle, LAST_COMMIT, span, LOAD_SLICE_BYTES)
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
            self.overlay.put(key, weight_value(self.place, weight));
        }
    }

    /// Writes what is held to `handle`; the task commits it once, after its last table.
    pub(crate) fn stage(&mut self, handle: &mut dyn StateHandle) {
        self.overlay.drain_into(handle);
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

/// The stored value of the bytes `body` of a state at `place`.
pub(crate) fn value_of(place: StatePlace, body: &[u8]) -> Bytes {
    let mut value = place.start_value(body.len());
    value.extend_from_slice(body);
    value.freeze()
}

pub(crate) fn weight_value(place: StatePlace, weight: i64) -> Bytes {
    value_of(place, &weight.to_be_bytes())
}

/// The error of a stored value that is not what the operator writes, before its state is known.
pub(crate) fn corrupt(message: impl Into<String>) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

pub(crate) fn weight_of(place: StatePlace, value: &[u8]) -> Result<i64> {
    <[u8; 8]>::try_from(place.read_value(value)?)
        .ok()
        .map(i64::from_be_bytes)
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
pub(crate) mod damage;
/// The weight of the retractions `late` counts.
#[cfg(test)]
pub(crate) fn dropped(late: &[LateRows]) -> u64 {
    late.iter().map(|late| late.rows).sum()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Int64Type;
    use arrow_array::{Int64Array, ListArray, RecordBatch, StringArray};
    use arrow_schema::{Field, Fields};
    use krishiv_state::{StateSlot, ValueSchemaId};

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
        let place = StatePlace {
            slot: StateSlot(6),
            value_schema: ValueSchemaId(0),
        };
        let value = weight_value(place, 3);
        assert_eq!(weight_of(place, &value).expect("a weight"), 3);
        for bad in [0, -1, i64::MIN] {
            weight_of(place, &weight_value(place, bad)).expect_err("no entry has this weight");
        }
        weight_of(place, &value[..value.len() - 1]).expect_err("cut short");
        weight_of(place, &[&[1], &value[1..]].concat()).expect_err("another flag");
        weight_of(place, &[&[0, 0, 9], &value[3..]].concat()).expect_err("another schema");
    }

    #[test]
    fn only_the_state_of_a_view_gets_its_own_error() {
        let key = encode_key(KeyGroup::new(7).expect("a key group"), StateSlot(6), b"k");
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

    /// An exchange gives every task a slice of one batch: together they charge its rows once, text in views as well.
    #[test]
    fn slices_of_a_batch_charge_their_own_rows() {
        let text: Vec<Option<String>> = (0..960)
            .map(|i| (i % 5 != 0).then(|| format!("a text that is not inlined {i:04}")))
            .collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("n", Arc::new(Int64Array::from_iter_values(0..960))),
            ("s", Arc::new(text.iter().cloned().collect::<StringArray>())),
            ("v", Arc::new(text.iter().collect::<StringViewArray>())),
            (
                "b",
                Arc::new(
                    text.iter()
                        .map(|t| t.as_ref().map(String::as_bytes))
                        .collect::<BinaryViewArray>(),
                ),
            ),
        ];
        let data = RecordBatch::try_from_iter(columns).expect("a batch");
        let bytes = |data: RecordBatch| {
            let weights = Int64Array::from_value(1, data.num_rows());
            held_batch_bytes(&Batch::with_weights(data, Weights::Column(weights)).expect("a delta"))
        };
        let whole = bytes(data.clone());
        // 768 texts of 31 bytes in three columns, and 52 bytes of numbers, offsets and views in each row.
        assert!(whole >= 3 * 768 * 31 + 960 * 52, "{whole}");
        let objects = size_of::<Batch>() + 4 * 32;
        assert!(
            whole <= data.get_array_memory_size() + 960 * 8 + objects,
            "{whole}"
        );
        let slices: usize = (0..24).map(|i| bytes(data.slice(i * 40, 40))).sum();
        // Each slice has its own array objects and one more offset, as a slice without rows has.
        assert_eq!(slices, whole + 23 * bytes(data.slice(0, 0)));
    }

    /// What a batch of one row of `column` charges.
    fn one_row(column: &ArrayRef) -> usize {
        let data = RecordBatch::try_from_iter([("c", column.slice(7, 1))]).expect("a batch");
        let weights = Weights::Column(Int64Array::from_value(1, 1));
        held_batch_bytes(&Batch::with_weights(data, weights).expect("a delta"))
    }

    /// The array objects of a slice are its own: a batch of one number takes far more than the number and its weight.
    /// Every child of a nested column is an array with an owner too.
    #[test]
    fn a_small_slice_charges_its_array_objects() {
        let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..960));
        let owner = size_of::<ArrayRef>() + 2 * size_of::<usize>();
        let number = owner + size_of::<Int64Array>() + 8;
        let batch = size_of::<Batch>() + 8;
        assert_eq!(one_row(&numbers), batch + number);

        let fields: Fields = (0..128)
            .map(|i| Field::new(format!("n{i}"), DataType::Int64, true))
            .collect();
        let wide = StructArray::new(fields, vec![Arc::clone(&numbers); 128], None);
        let wide_bytes = batch + owner + size_of::<StructArray>() + 128 * number;
        assert_eq!(one_row(&(Arc::new(wide) as ArrayRef)), wide_bytes);

        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let pairs = FixedSizeListArray::new(item, 2, Arc::clone(&numbers), None);
        let pair_bytes = batch + owner + size_of::<FixedSizeListArray>() + number + 8;
        assert_eq!(one_row(&(Arc::new(pairs) as ArrayRef)), pair_bytes);

        let lists = (0..9).map(|i| Some(vec![Some(i)]));
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>(lists);
        let list_bytes = batch + owner + size_of::<ListArray>() + 2 * 4 + number;
        assert!(one_row(&(Arc::new(lists) as ArrayRef)) >= list_bytes);
    }

    /// Text in views inside a struct is counted view by view, as it is in a column: not all of it for every slice.
    #[test]
    fn a_slice_of_nested_views_charges_its_own_text() {
        let text: StringViewArray = (0..960)
            .map(|i| Some(format!("a text that is not inlined {i:04}")))
            .collect();
        let text: ArrayRef = Arc::new(text);
        let field = Arc::new(Field::new("v", DataType::Utf8View, true));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(field, Arc::clone(&text))]));
        let owner = size_of::<ArrayRef>() + 2 * size_of::<usize>();
        assert_eq!(
            one_row(&nested),
            one_row(&text) + owner + size_of::<StructArray>()
        );
    }
}
