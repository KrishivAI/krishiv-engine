// SPDX-License-Identifier: Apache-2.0
//! Tests of the instance limit: all or nothing, given back on every way out, never exceeded.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;

use krishiv_common::error::ErrorClass;

use super::*;

#[test]
fn a_reservation_over_the_free_count_takes_nothing() {
    let budget = InstanceBudget::new(199);
    let held = budget.reserve(100).unwrap();
    let refused = budget.reserve(100).unwrap_err();
    assert_eq!(refused.error_class(), ErrorClass::KrishivStateInstanceLimit);
    let text = refused.to_string();
    assert!(text.contains("needs 100 state store instances"), "{text}");
    assert!(text.contains("at most 199"), "{text}");
    assert_eq!(budget.reserved(), 100);
    let rest = budget.reserve(99).unwrap();
    assert_eq!((held.count(), rest.count()), (100, 99));
    drop(held);
    assert_eq!(budget.reserved(), 99);
}

#[test]
fn a_huge_need_is_refused_without_wrapping() {
    let budget = InstanceBudget::new(8);
    let _held = budget.reserve(1).unwrap();
    assert!(budget.reserve(usize::MAX).is_err());
    assert_eq!(budget.reserved(), 1);
}

#[test]
fn a_failed_start_and_a_panic_give_the_instances_back() {
    let budget = InstanceBudget::new(3);
    let failed: Result<(), KrishivError> = (|| {
        let _held = budget.reserve(3)?;
        budget.reserve(1).map(drop)
    })();
    assert!(failed.is_err());
    assert_eq!(budget.reserved(), 0);

    let panicked = catch_unwind(AssertUnwindSafe(|| {
        let _held = budget.reserve(3).unwrap();
        panic!("a task panicked");
    }));
    assert!(panicked.is_err());
    assert_eq!(budget.reserved(), 0);
}

#[test]
fn queries_starting_together_never_pass_the_limit() {
    let budget = InstanceBudget::new(10);
    let (start, taken) = (Barrier::new(8), Barrier::new(8));
    let won: usize = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    let held = budget.reserve(3);
                    // Every thread has tried before any gives its instances back.
                    taken.wait();
                    usize::from(held.is_ok())
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(won, 3);
    assert_eq!(budget.reserved(), 0);
}
