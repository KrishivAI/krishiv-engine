// SPDX-License-Identifier: Apache-2.0
//! The memory of the two copies a late split makes: what to ask for before it, and what they took.

use std::collections::BTreeSet;

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use krishiv_types::batch::Batch;

/// About what both parts of a split of `batch` take together: its rows, and of a nested column only the values those
/// rows refer to. Arrow makes room in a list's values for one value a row, also when the lists are empty.
///
/// It leaves out how far Arrow's buffers grow beyond their contents: [`new_bytes`] says what a copy took.
pub(crate) fn split_bytes(batch: &Batch) -> usize {
    (batch.data().columns().iter())
        .map(|column| copy_bytes(column.as_ref(), 0))
        .fold(0, usize::saturating_add)
}

/// The bytes of a copy of `array` with room for at least `room` values.
fn copy_bytes(array: &dyn Array, room: usize) -> usize {
    let slots = array.len().max(room);
    let nulls = array.nulls().map_or(0, |_| slots.div_ceil(8));
    let values = match array.data_type() {
        DataType::Utf8 => bytes_of(array.as_string::<i32>().value_offsets(), slots, room),
        DataType::Binary => bytes_of(array.as_binary::<i32>().value_offsets(), slots, room),
        DataType::LargeUtf8 => bytes_of(array.as_string::<i64>().value_offsets(), slots, room),
        DataType::LargeBinary => bytes_of(array.as_binary::<i64>().value_offsets(), slots, room),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            list_bytes(list.value_offsets(), list.values().as_ref(), slots)
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            list_bytes(list.value_offsets(), list.values().as_ref(), slots)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            list_bytes(map.value_offsets(), map.entries(), slots)
        }
        DataType::FixedSizeList(_, each) => {
            let each = usize::try_from(*each).unwrap_or(0);
            let values = array.as_fixed_size_list().values();
            copy_bytes(values.as_ref(), slots.saturating_mul(each))
        }
        DataType::FixedSizeBinary(width) => {
            slots.saturating_mul(usize::try_from(*width).unwrap_or(0))
        }
        DataType::Boolean => slots.div_ceil(8),
        DataType::Struct(_) => (array.as_struct().columns().iter())
            .map(|column| copy_bytes(column.as_ref(), slots))
            .fold(0, usize::saturating_add),
        // A copy shares the data buffers, and below the values of a dictionary.
        DataType::Utf8View | DataType::BinaryView => slots.saturating_mul(size_of::<u128>()),
        DataType::Dictionary(keys, _) => slots.saturating_mul(keys.primitive_width().unwrap_or(0)),
        other => match other.primitive_width() {
            Some(width) => slots.saturating_mul(width),
            None => (array.to_data().get_slice_memory_size())
                .unwrap_or_else(|_| array.get_array_memory_size()),
        },
    };
    nulls.saturating_add(values)
}

fn offset_bytes<O: OffsetSizeTrait>(slots: usize) -> usize {
    slots.saturating_add(1).saturating_mul(size_of::<O>())
}

/// The first value `offsets` refer to, and how many they do.
fn range<O: OffsetSizeTrait>(offsets: &[O]) -> (usize, usize) {
    let first = offsets.first().map_or(0, |offset| offset.as_usize());
    let last = offsets.last().map_or(0, |offset| offset.as_usize());
    (first, last.saturating_sub(first))
}

fn bytes_of<O: OffsetSizeTrait>(offsets: &[O], slots: usize, room: usize) -> usize {
    offset_bytes::<O>(slots).saturating_add(range(offsets).1.max(room))
}

fn list_bytes<O: OffsetSizeTrait>(offsets: &[O], values: &dyn Array, slots: usize) -> usize {
    let (first, count) = range(offsets);
    let values = values.slice(first, count);
    offset_bytes::<O>(slots).saturating_add(copy_bytes(values.as_ref(), slots))
}

/// The memory `copies` hold that `original` does not: a filter shares the data buffers of a view column and the values
/// of a dictionary.
pub(crate) fn new_bytes(copies: [&Batch; 2], original: &Batch) -> usize {
    let mut seen = BTreeSet::new();
    add_new(original, &mut seen);
    (copies.into_iter())
        .map(|copy| add_new(copy, &mut seen))
        .fold(0, usize::saturating_add)
}

/// Adds the buffers of `batch` to `seen`, by address; the bytes of those not in it before.
fn add_new(batch: &Batch, seen: &mut BTreeSet<usize>) -> usize {
    (batch.data().columns().iter())
        .map(|column| add_data(&column.to_data(), seen))
        .fold(0, usize::saturating_add)
}

fn add_data(data: &ArrayData, seen: &mut BTreeSet<usize>) -> usize {
    let nulls = data.nulls().map(NullBuffer::buffer);
    let own = (data.buffers().iter().chain(nulls))
        .filter(|buffer| seen.insert(buffer.data_ptr().as_ptr() as usize))
        .map(Buffer::capacity)
        .fold(0, usize::saturating_add);
    (data.child_data().iter())
        .map(|child| add_data(child, seen))
        .fold(own, usize::saturating_add)
}

#[cfg(test)]
mod tests;
