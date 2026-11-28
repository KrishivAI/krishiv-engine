// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use super::super::tests::{apply, batch, core, core_str, long_keys};
use super::*;
use crate::aggregate::rowtable::Mode;
use crate::aggregate::table::{AggCore, Table};
use crate::hash::HashSeed;

fn local(core: &Arc<AggCore>) -> RowTable {
    RowTable::new(
        core,
        &HashSeed::new(Some(3)),
        Mode::Fixed { limit: 1 << 16 },
        true,
        0,
    )
    .unwrap()
}

fn i(n: usize) -> i64 {
    i64::try_from(n).unwrap()
}

/// Every key new: past the first decision the table is offered room for
/// the rows PRESIZE_ROWS input rows make, once; the rows that follow up
/// to that many grow no `Vec` of it.
#[test]
fn a_table_of_new_keys_is_offered_room_once_and_then_does_not_grow() {
    let core = core();
    let mut t = local(&core);
    assert!(t.early_room().is_none(), "an empty table");
    apply(&mut t, &batch(&core, 0..i(FIRST_ADAPT_ROWS)));
    assert!(t.early_room().is_none(), "before the first decision");
    // The decision runs when the next batch comes in.
    let mut at = FIRST_ADAPT_ROWS;
    apply(&mut t, &batch(&core, i(at)..i(at + 1024)));
    at += 1024;
    let room = t.early_room().expect("due after the first decision");
    let rows: usize = room.iter().map(|r| r.rows).sum();
    assert!(
        rows >= (PRESIZE_ROWS - at) * 9 / 10 && rows <= PRESIZE_ROWS,
        "{rows}"
    );
    let mut table = Table::Rows(t);
    let mut asked = 0;
    let got = table.reserve_room_if(|b| {
        asked = b;
        true
    });
    assert_eq!(got, Some(asked));
    let Table::Rows(mut t) = table else {
        unreachable!()
    };
    assert!(t.early_room().is_none(), "offered once");
    let size = t.memory_size();
    while at + 8192 <= PRESIZE_ROWS * 9 / 10 {
        apply(&mut t, &batch(&core, i(at)..i(at + 8192)));
        at += 8192;
    }
    // The index grows on its own; the rows and states do not.
    let parts: usize = t.parts.iter().map(super::super::Part::bytes).sum();
    assert!(parts <= size, "{parts} > {size}");
}

/// A refusal is final: the table is not asked again and grows as before.
#[test]
fn a_refused_room_is_not_asked_again() {
    let core = core();
    let mut t = local(&core);
    apply(&mut t, &batch(&core, 0..i(FIRST_ADAPT_ROWS + 1024)));
    apply(
        &mut t,
        &batch(
            &core,
            i(FIRST_ADAPT_ROWS + 1024)..i(FIRST_ADAPT_ROWS + 2048),
        ),
    );
    let before = t.memory_size();
    let mut table = Table::Rows(t);
    assert_eq!(table.reserve_room_if(|_| false), None);
    let mut asked = false;
    assert_eq!(
        table.reserve_room_if(|_| {
            asked = true;
            true
        }),
        None
    );
    assert!(!asked);
    let Table::Rows(t) = table else {
        unreachable!()
    };
    assert_eq!(t.memory_size(), before);
}

/// Keys that recur make few rows: no room is offered.
#[test]
fn recurring_keys_get_no_room() {
    let core = core();
    let mut t = local(&core);
    for _ in 0..(FIRST_ADAPT_ROWS / 4096) + 2 {
        apply(&mut t, &batch(&core, 0..4096));
    }
    assert!(t.adapt.as_ref().unwrap().next == ADAPT_ROWS);
    assert!(t.early_room().is_none());
}

/// Long key values: each partition's heap room follows its bytes a row,
/// and the reserved bytes are what `room_bytes` said.
#[test]
fn the_heap_room_follows_the_long_values_a_row() {
    let core = core_str();
    let mut t = local(&core);
    apply(&mut t, &long_keys(&core, 0..i(FIRST_ADAPT_ROWS)));
    apply(
        &mut t,
        &long_keys(&core, i(FIRST_ADAPT_ROWS)..i(FIRST_ADAPT_ROWS + 64)),
    );
    let room = t.early_room().unwrap();
    for (p, r) in t.parts.iter().zip(&room) {
        let len = p.rows.len() / t.stride;
        if let Some(per_row) = p.heap.len().checked_div(len) {
            assert!(per_row >= 200, "{per_row}");
            assert!(r.heap >= r.rows * 200, "{r:?}");
        }
    }
    let want = t.memory_size() + t.room_bytes(&room);
    t.reserve_room(&room);
    assert!(t.memory_size() >= want, "{} < {want}", t.memory_size());
    assert!(
        t.memory_size() - want <= want / 50,
        "{} vs {want}",
        t.memory_size()
    );
}
