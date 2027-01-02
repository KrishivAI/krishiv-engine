// SPDX-License-Identifier: Apache-2.0
//! Tests of the spread of large tables.

use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, LargeStringArray, StringArray};

use super::*;

const MB: u64 = 1 << 20;

fn router() -> Router {
    Router::new(vec!["lake".into()], 4, None)
}

fn table(name: &str) -> Target {
    router().resolve(Some(name)).unwrap()
}

fn wrote(name: &str, bytes: u64) -> (Target, Volume) {
    let volume = Volume {
        bytes,
        target: 128 * MB,
    };
    (table(name), volume)
}

#[test]
fn a_table_gets_one_salt_per_target_size_and_at_most_one_per_task() {
    let last = [
        wrote("empty", 0),
        wrote("small", 5 * MB),
        wrote("exact", 128 * MB),
        wrote("above", 128 * MB + 1),
        wrote("large", 1000 * MB),
        wrote("huge", u64::MAX),
    ];
    let spread = Spread::after(last, 16);
    let salts = |name| spread.of(&table(name));
    assert_eq!(salts("empty"), 1);
    assert_eq!(salts("small"), 1);
    assert_eq!(salts("exact"), 1);
    assert_eq!(salts("above"), 2);
    assert_eq!(salts("large"), 8);
    assert_eq!(salts("huge"), 16);
    assert_eq!(salts("never_seen"), 1);
}

#[test]
fn one_task_or_small_tables_spread_nothing() {
    assert!(Spread::after([wrote("huge", u64::MAX)], 1).is_empty());
    assert!(Spread::after([wrote("huge", u64::MAX)], 0).is_empty());
    assert!(Spread::after([wrote("small", MB)], 16).is_empty());
}

#[test]
fn a_target_size_of_zero_does_not_divide_by_zero() {
    let volume = Volume {
        bytes: 3,
        target: 0,
    };
    assert_eq!(Spread::after([(table("t"), volume)], 16).of(&table("t")), 3);
}

#[test]
fn rows_of_a_large_table_are_dealt_in_turn_across_batches() {
    let (router, spread) = (
        Arc::new(router()),
        Arc::new(Spread::after([wrote("large", 300 * MB)], 16)),
    );
    let mut salter = Salter::new(Arc::clone(&router), Arc::clone(&spread), 0);
    let first = salter.salts([Some("large"), Some("small"), Some("large"), None]);
    assert_eq!(first, [0, 0, 1, 0]);
    let second = salter.salts([Some("large"), Some("large"), Some("small")]);
    assert_eq!(second, [2, 0, 0]);
}

#[test]
fn producers_start_at_different_salts() {
    let (router, spread) = (
        Arc::new(router()),
        Arc::new(Spread::after([wrote("large", 300 * MB)], 16)),
    );
    let first = |producer| {
        Salter::new(Arc::clone(&router), Arc::clone(&spread), producer).salts([Some("large")])
    };
    assert_eq!(first(0), [0]);
    assert_eq!(first(1), [1]);
    assert_eq!(first(2), [2]);
    assert_eq!(first(3), [0]);
}

#[test]
fn a_name_that_does_not_resolve_gets_salt_zero() {
    let (router, spread) = (
        Arc::new(router()),
        Arc::new(Spread::after([wrote("large", 300 * MB)], 16)),
    );
    let mut salter = Salter::new(Arc::clone(&router), Arc::clone(&spread), 1);
    assert_eq!(salter.salts([Some(""), Some("a..b"), None]), [0, 0, 0]);
}

#[test]
fn nothing_is_resolved_when_no_table_is_large() {
    let (router, spread) = (Arc::new(router()), Arc::new(Spread::default()));
    let mut salter = Salter::new(Arc::clone(&router), Arc::clone(&spread), 7);
    assert_eq!(salter.salts([Some("a"), None, Some("b")]), [0, 0, 0]);
    assert!(salter.turns.is_empty());
}

#[test]
fn spellings_of_a_table_share_one_turn_and_the_name_cache_is_bounded() {
    let (router, spread) = (
        Arc::new(router()),
        Arc::new(Spread::after([wrote("large", 300 * MB)], 16)),
    );
    let mut salter = Salter::new(Arc::clone(&router), Arc::clone(&spread), 0);
    let spellings = [Some("large"), Some("`large`")];
    assert_eq!(salter.salts(spellings), [0, 1]);
    assert_eq!(salter.turns.len(), 1);
    let names: Vec<String> = (0..=MAX_NAMES).map(|at| format!("t{at}")).collect();
    salter.salts(names.iter().map(|name| Some(name.as_str())));
    assert!(salter.names.len() <= MAX_NAMES);
    // The table keeps its turn when the names are forgotten.
    assert_eq!(salter.salts([Some("large")]), [2]);
}

#[test]
fn the_salt_is_added_as_the_last_column() {
    let (router, spread) = (
        Arc::new(router()),
        Arc::new(Spread::after([wrote("large", 300 * MB)], 16)),
    );
    let mut salter = Salter::new(Arc::clone(&router), Arc::clone(&spread), 0);
    let names = [Some("large"), None, Some("large"), Some("small")];
    let spellings: [ArrayRef; 2] = [
        Arc::new(StringArray::from_iter(names)),
        Arc::new(LargeStringArray::from_iter(names)),
    ];
    // The second batch goes on where the first one stopped.
    for (names, salts) in spellings.into_iter().zip([[0, 0, 1, 0], [2, 0, 0, 0]]) {
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let batch =
            RecordBatch::try_from_iter_with_nullable([("id", ids, false), ("t", names, true)])
                .unwrap();
        let salted = salter.append(&batch, 1).unwrap();
        assert_eq!(salted.project(&[0, 1]).unwrap(), batch);
        assert_eq!(salted.num_columns(), 3);
        let last = salted.column(2).as_primitive::<Int32Type>();
        assert_eq!(last.values(), &salts);
        assert!(!salted.schema().field(2).is_nullable());
    }
}

#[test]
fn a_batch_without_rows_gets_an_empty_salt_column() {
    let (router, spread) = (Arc::new(router()), Arc::new(Spread::default()));
    let names: ArrayRef = Arc::new(StringArray::from(Vec::<&str>::new()));
    let batch = RecordBatch::try_from_iter([("t", names)]).unwrap();
    let salted = Salter::new(Arc::clone(&router), Arc::clone(&spread), 0)
        .append(&batch, 0)
        .unwrap();
    assert_eq!((salted.num_rows(), salted.num_columns()), (0, 2));
}
