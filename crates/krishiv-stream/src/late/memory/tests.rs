// SPDX-License-Identifier: Apache-2.0
//! The memory asked for before a split against what Arrow's copies then take.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Int64Array,
    ListArray, ListViewArray, RecordBatch, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{Field, Schema};

use super::*;

const ROWS: usize = 1_000;

fn batch(column: ArrayRef) -> Batch {
    let field = Field::new("c", column.data_type().clone(), true);
    let schema = Arc::new(Schema::new(vec![field]));
    Batch::new(RecordBatch::try_new(schema, vec![column]).expect("a batch"))
}

/// What is asked for a split of `column` into its even and odd rows, and what that took.
fn asked_and_taken(column: ArrayRef) -> (usize, usize) {
    let batch = batch(column);
    let part = |rest| {
        let mask: BooleanArray = (0..batch.num_rows()).map(|i| Some(i % 2 == rest)).collect();
        batch.filter(&mask).expect("a part")
    };
    let (kept, late) = (part(0), part(1));
    (split_bytes(&batch), new_bytes([&kept, &late], &batch))
}

fn lists(rows: usize, each: usize) -> ArrayRef {
    let mut lists = ListBuilder::new(Int64Builder::new());
    for row in 0..rows {
        (0..each).for_each(|i| lists.values().append_value((row + i) as i64));
        lists.append(true);
    }
    Arc::new(lists.finish())
}

/// `values` in lists of `each`.
fn in_lists(values: ArrayRef, each: usize) -> ArrayRef {
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    let offsets = OffsetBuffer::from_lengths(vec![each; values.len() / each]);
    Arc::new(ListArray::new(field, offsets, values, None))
}

/// As [`in_lists`], in list views; backwards, the last values are the first row's.
fn in_list_views(values: ArrayRef, each: usize, backwards: bool) -> ArrayRef {
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    let rows = values.len() / each;
    let at = |row| if backwards { rows - 1 - row } else { row };
    let int = |n: usize| i32::try_from(n).expect("a small number");
    let offsets: Vec<i32> = (0..rows).map(|row| int(at(row) * each)).collect();
    let sizes = vec![int(each); rows];
    Arc::new(ListViewArray::new(
        field,
        offsets.into(),
        sizes.into(),
        values,
        None,
    ))
}

/// Strings in views, each in a data buffer of its own.
fn views(buffers: usize) -> ArrayRef {
    let word =
        |i| StringViewArray::from_iter_values([format!("a word longer than a view holds {i}")]);
    let words: Vec<_> = (0..buffers).map(word).collect();
    let words: Vec<&dyn Array> = words.iter().map(|word| word as &dyn Array).collect();
    arrow_select::concat::concat(&words).expect("the views")
}

/// Two lists a row, in a fixed-size list.
fn pairs(rows: usize, each: usize) -> ArrayRef {
    let values = lists(2 * rows, each);
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Arc::new(FixedSizeListArray::new(field, 2, values, None))
}

fn maps(rows: usize, each: usize) -> ArrayRef {
    let mut maps = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for row in 0..rows {
        for i in 0..each {
            maps.keys().append_value(format!("key {i}"));
            maps.values().append_value((row + i) as i64);
        }
        maps.append(true).expect("a map");
    }
    Arc::new(maps.finish())
}

fn structs(column: ArrayRef) -> ArrayRef {
    let field = Field::new("f", column.data_type().clone(), true);
    Arc::new(StructArray::from(vec![(Arc::new(field), column)]))
}

#[test]
fn what_is_asked_for_is_about_what_the_copies_take() {
    let numbers = || -> ArrayRef {
        let values = (0..ROWS as i64).map(|i| (i % 3 > 0).then_some(i));
        Arc::new(values.collect::<Int64Array>())
    };
    let words = || (0..ROWS).map(|i| format!("a word longer than a view holds {i}"));
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("numbers", numbers()),
        ("strings", Arc::new(StringArray::from_iter_values(words()))),
        (
            "views",
            Arc::new(StringViewArray::from_iter_values(words())),
        ),
        ("empty lists", lists(ROWS, 0)),
        ("lists", lists(ROWS, 5)),
        ("empty maps", maps(ROWS, 0)),
        ("maps", maps(ROWS, 5)),
        ("pairs of empty lists", pairs(ROWS, 0)),
        ("pairs of lists", pairs(ROWS, 5)),
        ("a struct of pairs", structs(pairs(ROWS, 1))),
        ("lists of empty lists", in_lists(lists(100 * ROWS, 0), 100)),
        ("lists of maps", in_lists(maps(5 * ROWS, 2), 5)),
        ("lists of views", in_lists(views(5 * ROWS), 5)),
        ("list views", in_list_views(views(5 * ROWS), 5, false)),
        (
            "lists of list views",
            in_lists(in_list_views(lists(10 * ROWS, 1), 5, false), 2),
        ),
        (
            "lists of list views, backwards",
            in_lists(in_list_views(lists(10 * ROWS, 1), 5, true), 2),
        ),
        (
            "lists of list views of views",
            in_lists(in_list_views(views(10 * ROWS), 5, true), 2),
        ),
        (
            "booleans",
            Arc::new((0..ROWS).map(|i| Some(i % 3 > 0)).collect::<BooleanArray>()),
        ),
        (
            "fixed binaries",
            Arc::new(FixedSizeBinaryArray::try_from(vec![&[1_u8; 20]; ROWS]).expect("binaries")),
        ),
        ("a struct of lists", structs(lists(ROWS, 0))),
        ("a struct of numbers", structs(numbers())),
    ];
    for (name, column) in columns {
        let (asked, taken) = asked_and_taken(column);
        assert!(asked > 0, "{name}");
        // Arrow rounds each buffer up to 64 bytes, and doubles one that it has to grow.
        assert!(taken <= 2 * asked + 1_024, "{name}: {asked} {taken}");
        assert!(asked <= taken + taken / 4, "{name}: {asked} {taken}");
    }
}

/// Room for a value a row, although there is none: a count of the values themselves finds 0.
#[test]
fn empty_lists_are_asked_for_with_the_room_arrow_makes_for_them() {
    let (asked, taken) = asked_and_taken(lists(ROWS, 0));
    assert!(asked >= ROWS * size_of::<i64>());
    assert!(taken <= asked + 1_024, "{asked} {taken}");
}

/// Arrow makes room for the two rows at every level, not for a value in each of the 100,000 empty lists.
#[test]
fn the_room_for_the_rows_is_the_same_at_every_level() {
    let (asked, taken) = asked_and_taken(in_lists(lists(100_000, 0), 50_000));
    assert!(asked < 500_000, "{asked}");
    assert!(taken <= 2 * asked + 1_024, "{asked} {taken}");
}

/// Each part of a column with views below a list has its own list of their buffers, however few rows it has.
#[test]
fn the_lists_of_buffers_below_a_list_are_counted() {
    let buffers = 4_000;
    let lists_of = |values| in_lists(values, 1).slice(0, 4);
    let keys = (0..4).map(Some).collect();
    let dictionary = DictionaryArray::<Int32Type>::new(keys, views(buffers));
    for column in [
        lists_of(views(buffers)),
        structs(lists_of(views(buffers))),
        lists_of(Arc::new(dictionary)),
        lists_of(in_list_views(views(buffers), 1, false)),
        lists_of(in_list_views(views(buffers), 1, true)),
    ] {
        let (asked, taken) = asked_and_taken(column);
        let lists = 2 * buffers * size_of::<Buffer>();
        assert!((lists..lists + 1_024).contains(&asked), "{asked} {lists}");
        assert!((lists..lists + 2_048).contains(&taken), "{taken} {lists}");
    }
    // Not below a list, the parts share it with the batch.
    for column in [
        views(buffers).slice(0, 4),
        structs(views(buffers)).slice(0, 4),
        in_list_views(views(buffers), 1, false).slice(0, 4),
    ] {
        let (asked, taken) = asked_and_taken(column);
        assert!(asked < 1_024 && taken < 1_024, "{asked} {taken}");
    }
}

/// Rows of a list view may share values; below a list each row gets its own copy of them.
#[test]
fn values_that_rows_share_are_asked_for_once_a_row() {
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    let (offsets, sizes) = (vec![0; 100], vec![1_000; 100]);
    let shared = ListViewArray::new(field, offsets.into(), sizes.into(), values, None);
    let (asked, taken) = asked_and_taken(in_lists(Arc::new(shared), 1));
    assert!(asked >= 100 * 1_000 * size_of::<i64>(), "{asked}");
    assert!(taken <= 2 * asked + 1_024, "{asked} {taken}");
    assert!(asked <= taken + taken / 4, "{asked} {taken}");
}

#[test]
fn a_slice_is_asked_for_by_its_own_values() {
    let whole = [
        lists(50_000, 4),
        maps(50_000, 4),
        pairs(50_000, 4),
        structs(lists(50_000, 4)),
    ];
    for whole in whole {
        let all = split_bytes(&batch(Arc::clone(&whole)));
        let (asked, taken) = asked_and_taken(whole.slice(20_000, 100));
        assert!(asked * 100 < all, "{asked} of {all}");
        assert!(taken * 100 < all, "{taken} of {all}");
    }
}

#[test]
fn what_the_parts_share_with_the_batch_is_not_counted() {
    let long = "x".repeat(1 << 20);
    let views: ArrayRef = Arc::new(StringViewArray::from_iter_values([&long, "a", "b", "c"]));
    let (asked, taken) = asked_and_taken(views);
    assert!(asked < 1_024 && taken < 1_024, "{asked} {taken}");

    let keys = (0..4).map(|i| Some(i % 2)).collect();
    let values = Arc::new(StringArray::from_iter_values([&long, "a"]));
    let dictionary = DictionaryArray::<Int32Type>::new(keys, values);
    let (_, taken) = asked_and_taken(Arc::new(dictionary));
    assert!(taken < 1_024, "{taken}");
}
