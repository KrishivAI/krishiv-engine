// SPDX-License-Identifier: Apache-2.0
//! The memory of the two copies a late split makes: what to ask for before it, and what they took.

use std::collections::BTreeSet;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use krishiv_types::batch::Batch;

/// About what both parts of a split of `batch` take together: its rows, and of a nested column only the values those
/// rows refer to. Arrow makes room for one value a row at every level below a list, also when the lists are empty.
///
/// It leaves out how far Arrow's buffers grow beyond their contents: [`new_bytes`] says what a copy took.
pub(crate) fn split_bytes(batch: &Batch) -> usize {
    (batch.data().columns().iter())
        .map(|column| copy_bytes(column.as_ref(), None))
        .fold(0, usize::saturating_add)
}

/// The bytes of a copy of `array`. Below a list `room` is the number of values Arrow makes room for, whatever the
/// array holds: the rows of the column, times the size of each fixed-size list on the way. Elsewhere it is `None`, and
/// Arrow makes room for what it copies.
fn copy_bytes(array: &dyn Array, room: Option<usize>) -> usize {
    let least = room.unwrap_or(0);
    let slots = array.len().max(least);
    let below = Some(room.unwrap_or(array.len()));
    let nulls = array.nulls().map_or(0, |_| slots.div_ceil(8));
    let values = match array.data_type() {
        DataType::Utf8 => bytes_of(array.as_string::<i32>().value_offsets(), slots, least),
        DataType::Binary => bytes_of(array.as_binary::<i32>().value_offsets(), slots, least),
        DataType::LargeUtf8 => bytes_of(array.as_string::<i64>().value_offsets(), slots, least),
        DataType::LargeBinary => bytes_of(array.as_binary::<i64>().value_offsets(), slots, least),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let values = copy_bytes(
                referred(list.value_offsets(), list.values()).as_ref(),
                below,
            );
            offset_bytes::<i32>(slots).saturating_add(values)
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let values = copy_bytes(
                referred(list.value_offsets(), list.values()).as_ref(),
                below,
            );
            offset_bytes::<i64>(slots).saturating_add(values)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let values = copy_bytes(referred(map.value_offsets(), map.entries()).as_ref(), below);
            offset_bytes::<i32>(slots).saturating_add(values)
        }
        DataType::FixedSizeList(_, each) => {
            let each = usize::try_from(*each).unwrap_or(0);
            let below = below.map(|rows| rows.saturating_mul(each));
            copy_bytes(array.as_fixed_size_list().values().as_ref(), below)
        }
        DataType::FixedSizeBinary(width) => {
            slots.saturating_mul(usize::try_from(*width).unwrap_or(0))
        }
        DataType::Boolean => slots.div_ceil(8),
        DataType::Struct(_) => (array.as_struct().columns().iter())
            .map(|column| copy_bytes(column.as_ref(), room))
            .fold(0, usize::saturating_add),
        // A copy shares the data buffers of views and the values of a dictionary. Below a list each of the two parts
        // has its own list of those buffers.
        DataType::Utf8View | DataType::BinaryView => (slots.saturating_mul(size_of::<u128>()))
            .saturating_add(room.map_or(0, |_| two_buffer_lists(array))),
        DataType::Dictionary(keys, _) => (slots
            .saturating_mul(keys.primitive_width().unwrap_or(0)))
        .saturating_add(room.map_or(0, |_| two_buffer_lists(array))),
        other => match other.primitive_width() {
            Some(width) => slots.saturating_mul(width),
            None => (array.to_data().get_slice_memory_size())
                .unwrap_or_else(|_| array.get_array_memory_size()),
        },
    };
    nulls.saturating_add(values)
}

fn two_buffer_lists(array: &dyn Array) -> usize {
    buffer_lists(array, &mut BTreeSet::new()).saturating_mul(2)
}

/// The bytes of the lists of data buffers that the view arrays in `array` have, without the data: of those not in
/// `seen`, by address, to which it adds them.
fn buffer_lists(array: &dyn Array, seen: &mut BTreeSet<usize>) -> usize {
    let mut of_all = |arrays: &[ArrayRef]| {
        (arrays.iter())
            .map(|array| buffer_lists(array.as_ref(), seen))
            .fold(0, usize::saturating_add)
    };
    let buffers = match array.data_type() {
        DataType::Utf8View => array.as_string_view().data_buffers(),
        DataType::BinaryView => array.as_binary_view().data_buffers(),
        DataType::List(_) => return buffer_lists(array.as_list::<i32>().values().as_ref(), seen),
        DataType::LargeList(_) => {
            return buffer_lists(array.as_list::<i64>().values().as_ref(), seen);
        }
        DataType::FixedSizeList(_, _) => {
            return buffer_lists(array.as_fixed_size_list().values().as_ref(), seen);
        }
        DataType::Map(_, _) => return of_all(array.as_map().entries().columns()),
        DataType::Struct(_) => return of_all(array.as_struct().columns()),
        DataType::Dictionary(_, _) => {
            return (array.as_any_dictionary_opt())
                .map_or(0, |array| buffer_lists(array.values().as_ref(), seen));
        }
        _ => return 0,
    };
    if buffers.is_empty() || !seen.insert(buffers.as_ptr() as usize) {
        return 0;
    }
    size_of_val::<[Buffer]>(buffers)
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

/// The values `offsets` refer to.
fn referred<O: OffsetSizeTrait>(offsets: &[O], values: &dyn Array) -> ArrayRef {
    let (first, count) = range(offsets);
    values.slice(first, count)
}

/// The memory `copies` hold that `original` does not: a filter shares the data buffers of a view column and the values
/// of a dictionary, but below a list not the list of those buffers.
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
        .map(|column| {
            add_data(&column.to_data(), seen).saturating_add(buffer_lists(column.as_ref(), seen))
        })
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
