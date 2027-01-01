// SPDX-License-Identifier: Apache-2.0
//! The memory asked for before a split against what Arrow's copies then take.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Int64Array,
    RecordBatch, StringArray, StringViewArray, StructArray,
};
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
