// SPDX-License-Identifier: Apache-2.0
//! The memory of the two copies a late split makes: what to ask for before it, and what they took.

use std::collections::BTreeSet;

use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_array::{Array, ArrayRef, GenericByteViewArray, GenericListViewArray, OffsetSizeTrait};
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
        DataType::ListView(_) => list_view_bytes(array.as_list_view::<i32>(), slots, room),
        DataType::LargeListView(_) => list_view_bytes(array.as_list_view::<i64>(), slots, room),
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
        // A copy shares the data buffers of views and the values of a dictionary.
        DataType::Utf8View | DataType::BinaryView => slots.saturating_mul(size_of::<u128>()),
        DataType::Dictionary(keys, _) => slots.saturating_mul(keys.primitive_width().unwrap_or(0)),
        other => match other.primitive_width() {
            Some(width) => slots.saturating_mul(width),
            None => (array.to_data().get_slice_memory_size())
                .unwrap_or_else(|_| array.get_array_memory_size()),
        },
    };
    // Below a list each of the two parts has its own lists of those data buffers.
    let lists = match (room, array.data_type()) {
        (
            None,
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _),
        ) => buffer_lists(array).saturating_mul(2),
        _ => 0,
    };
    nulls.saturating_add(values).saturating_add(lists)
}

/// The bytes of a copy of `list`, as [`copy_bytes`]. It shares the values, unless it is below a list: then Arrow copies
/// those of one row after the other, also when rows share some.
fn list_view_bytes<O: OffsetSizeTrait>(
    list: &GenericListViewArray<O>,
    slots: usize,
    mut room: Option<usize>,
) -> usize {
    let own = slots.saturating_mul(2 * size_of::<O>());
    if room.is_none() {
        return own;
    }
    // Rows whose values follow each other are one run: its first value, and how many it has.
    let (mut first, mut count) = (0, 0);
    let mut bytes = own;
    for (offset, size) in list.offsets().iter().zip(list.sizes().iter()) {
        let (offset, size) = (offset.as_usize(), size.as_usize());
        if size == 0 {
            continue;
        }
        if count > 0 && first + count != offset {
            // The room is there once, whatever the number of runs.
            let run = list.values().slice(first, count);
            bytes = bytes.saturating_add(copy_bytes(run.as_ref(), room.replace(0)));
            count = 0;
        }
        if count == 0 {
            first = offset;
        }
        count += size;
    }
    let run = list.values().slice(first, count);
    bytes.saturating_add(copy_bytes(run.as_ref(), room))
}

/// The bytes of the lists of data buffers that the view arrays in `array` have, without the data.
fn buffer_lists(array: &dyn Array) -> usize {
    let of_all = |arrays: &[ArrayRef]| {
        (arrays.iter())
            .map(|array| buffer_lists(array.as_ref()))
            .fold(0, usize::saturating_add)
    };
    match array.data_type() {
        DataType::Utf8View => size_of_val::<[Buffer]>(array.as_string_view().data_buffers()),
        DataType::BinaryView => size_of_val::<[Buffer]>(array.as_binary_view().data_buffers()),
        DataType::List(_) => buffer_lists(array.as_list::<i32>().values().as_ref()),
        DataType::LargeList(_) => buffer_lists(array.as_list::<i64>().values().as_ref()),
        DataType::ListView(_) => buffer_lists(array.as_list_view::<i32>().values().as_ref()),
        DataType::LargeListView(_) => buffer_lists(array.as_list_view::<i64>().values().as_ref()),
        DataType::FixedSizeList(_, _) => buffer_lists(array.as_fixed_size_list().values().as_ref()),
        DataType::Map(_, _) => of_all(array.as_map().entries().columns()),
        DataType::Struct(_) => of_all(array.as_struct().columns()),
        DataType::Dictionary(_, _) => {
            (array.as_any_dictionary_opt()).map_or(0, |array| buffer_lists(array.values().as_ref()))
        }
        _ => 0,
    }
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
///
/// It takes next to no memory itself: a column can have thousands of data buffers, whose list it neither copies nor
/// reads.
pub(crate) fn new_bytes(copies: [&Batch; 2], original: &Batch) -> usize {
    let mut seen = BTreeSet::new();
    add_batch(original, &mut seen);
    (copies.into_iter())
        .map(|copy| add_batch(copy, &mut seen))
        .fold(0, usize::saturating_add)
}

/// Adds the buffers of `batch` to `seen`, by address; the bytes of those not in it before.
fn add_batch(batch: &Batch, seen: &mut BTreeSet<usize>) -> usize {
    (batch.data().columns().iter())
        .map(|column| add_array(column.as_ref(), seen))
        .fold(0, usize::saturating_add)
}

/// As [`add_batch`], without the data buffers of views: every copy shares them.
fn add_array(array: &dyn Array, seen: &mut BTreeSet<usize>) -> usize {
    let nulls = (array.nulls()).map_or(0, |nulls| add_buffer(nulls.buffer(), seen));
    let (own, values): (usize, &[ArrayRef]) = match array.data_type() {
        DataType::Utf8View => (add_views(array.as_string_view(), seen), &[]),
        DataType::BinaryView => (add_views(array.as_binary_view(), seen), &[]),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = add_buffer(list.offsets().inner().inner(), seen);
            (offsets, std::slice::from_ref(list.values()))
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = add_buffer(list.offsets().inner().inner(), seen);
            (offsets, std::slice::from_ref(list.values()))
        }
        DataType::ListView(_) => {
            let list = array.as_list_view::<i32>();
            let offsets = add_buffer(list.offsets().inner(), seen);
            let sizes = add_buffer(list.sizes().inner(), seen);
            (offsets + sizes, std::slice::from_ref(list.values()))
        }
        DataType::LargeListView(_) => {
            let list = array.as_list_view::<i64>();
            let offsets = add_buffer(list.offsets().inner(), seen);
            let sizes = add_buffer(list.sizes().inner(), seen);
            (offsets + sizes, std::slice::from_ref(list.values()))
        }
        DataType::FixedSizeList(_, _) => {
            (0, std::slice::from_ref(array.as_fixed_size_list().values()))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = add_buffer(map.offsets().inner().inner(), seen);
            (offsets + add_array(map.entries(), seen), &[])
        }
        DataType::Struct(_) => (0, array.as_struct().columns()),
        DataType::Dictionary(_, _) => match array.as_any_dictionary_opt() {
            Some(dictionary) => (
                add_array(dictionary.keys(), seen),
                std::slice::from_ref(dictionary.values()),
            ),
            None => (0, &[]),
        },
        _ => (add_data(&array.to_data(), seen), &[]),
    };
    (values.iter())
        .map(|values| add_array(values.as_ref(), seen))
        .fold(nulls.saturating_add(own), usize::saturating_add)
}

/// The views themselves and the list of their data buffers.
fn add_views<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    seen: &mut BTreeSet<usize>,
) -> usize {
    let views = add_buffer(array.views().inner(), seen);
    let buffers = array.data_buffers();
    if buffers.is_empty() || !seen.insert(buffers.as_ptr() as usize) {
        return views;
    }
    views.saturating_add(size_of_val::<[Buffer]>(buffers))
}

fn add_buffer(buffer: &Buffer, seen: &mut BTreeSet<usize>) -> usize {
    if seen.insert(buffer.data_ptr().as_ptr() as usize) {
        buffer.capacity()
    } else {
        0
    }
}

/// The buffers of an array without views below it.
fn add_data(data: &ArrayData, seen: &mut BTreeSet<usize>) -> usize {
    let nulls = data.nulls().map(NullBuffer::buffer);
    let own = (data.buffers().iter().chain(nulls))
        .map(|buffer| add_buffer(buffer, seen))
        .fold(0, usize::saturating_add);
    (data.child_data().iter())
        .map(|child| add_data(child, seen))
        .fold(own, usize::saturating_add)
}

#[cfg(test)]
mod tests;
