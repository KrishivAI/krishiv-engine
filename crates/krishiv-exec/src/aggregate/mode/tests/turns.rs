// SPDX-License-Identifier: Apache-2.0
//! Replays whose memory is charged once wait for each other.

use super::*;

/// A small group whose nested values are large takes turns too: every
/// replay hashes them in a buffer of its own.
#[test]
fn replays_of_large_values_take_turns() {
    // Two different structs of a text of `len` bytes, equally frequent.
    let mode_of = |len: usize, values: usize| {
        let text = |i: usize| format!("{}{i}", "0".repeat(len - 1));
        let texts = arrow_array::StringViewArray::from_iter_values((0..values).map(text));
        let field = arrow_schema::Field::new("s", DataType::Utf8View, true);
        let col: ArrayRef = Arc::new(arrow_array::StructArray::from(vec![(
            Arc::new(field),
            Arc::new(texts) as ArrayRef,
        )]));
        let mut a = ModeAcc::new(col.data_type().clone(), &AggregateFunction::Mode).unwrap();
        a.resize(1);
        a.fold(&vec![0; values], &col, &|_| true, None).unwrap();
        a.in_phases();
        a
    };
    assert!(!mode_of(1_000, 2).takes_turns(), "small values");
    assert!(!mode_of(WIDE_FROM, 1).takes_turns(), "no tie");
    let a = mode_of(WIDE_FROM, 2);
    assert!(a.takes_turns());
    let want = a.evaluate(&[0]).unwrap();
    let (send, got) = std::sync::mpsc::channel();
    std::thread::scope(|threads| {
        let turn = lock(&a.turn);
        let a = &a;
        threads.spawn(move || send.send(a.evaluate(&[0]).unwrap()).unwrap());
        let wait = std::time::Duration::from_millis(50);
        assert!(got.recv_timeout(wait).is_err());
        drop(turn);
        assert_eq!(&got.recv().unwrap(), &want);
    });
}

/// While a large group is replayed another waits, so that the one
/// allowance in the size is enough; a small one doesn't.
#[test]
fn large_replays_take_turns() {
    let small = u32::try_from(TURNS_FROM).unwrap() - 1;
    let mut a = acc();
    a.resize(2);
    let groups: Vec<u32> = (0..2 * small + 1).map(|i| u32::from(i >= small)).collect();
    let col = longs(i64::from(2 * small + 1), |i| i);
    a.fold(&groups, &col, &|_| true, None).unwrap();
    assert!(a.takes_turns(), "one phase builds a table too");
    a.in_phases();
    assert!(a.takes_turns());
    let mut few = acc();
    few.resize(1);
    let one = vec![0; small as usize];
    few.fold(&one, &col.slice(0, one.len()), &|_| true, None)
        .unwrap();
    few.in_phases();
    assert!(!few.takes_turns(), "small groups");
    let want = a.evaluate(&[1]).unwrap();
    let (send, got) = std::sync::mpsc::channel();
    std::thread::scope(|threads| {
        let turn = lock(&a.turn);
        a.evaluate(&[0]).unwrap();
        let a = &a;
        threads.spawn(move || send.send(a.evaluate(&[1]).unwrap()).unwrap());
        let wait = std::time::Duration::from_millis(50);
        assert!(got.recv_timeout(wait).is_err());
        drop(turn);
        assert_eq!(&got.recv().unwrap(), &want);
    });
}
