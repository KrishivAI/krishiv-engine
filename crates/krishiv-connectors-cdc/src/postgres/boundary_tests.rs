// SPDX-License-Identifier: Apache-2.0
//! Boundaries over made-up streams and over the recording of a real server.

use bytes::Bytes;

use super::*;

fn begin(commit: u64) -> Message {
    Message::Begin {
        commit: Lsn(commit),
        time: 0,
        xid: 1,
    }
}

fn commit(commit: u64, end: u64) -> Message {
    Message::Commit {
        commit: Lsn(commit),
        end: Lsn(end),
        time: 0,
    }
}

fn insert() -> Message {
    Message::Insert {
        relation: 1,
        new: vec![],
    }
}

/// Segments `(from, to]` for transactions given as `(commit record, end)`.
fn segments(from: u64, max_bytes: u64, transactions: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut b = Boundaries::new(Lsn(from), max_bytes);
    let mut out = vec![];
    for &(at, end) in transactions {
        let start = b.from();
        if let Step::CutBefore(to) = b.message(&begin(at)).unwrap() {
            out.push((start.0, to.0));
        }
        assert_eq!(b.message(&insert()), Ok(Step::Continue));
        assert_eq!(b.message(&commit(at, end)), Ok(Step::Boundary(Lsn(end))));
    }
    let start = b.from();
    out.push((start.0, b.cut().0));
    out
}

#[test]
fn segments_end_on_the_last_boundary_within_the_limit() {
    let transactions = [(110, 120), (140, 150), (190, 210), (220, 230)];
    assert_eq!(
        segments(100, 100, &transactions),
        [(100, 210), (210, 230)],
        "the third commit record starts within the limit"
    );
    // 190 is the limit, and the third commit record starts there.
    assert_eq!(segments(100, 90, &transactions), [(100, 150), (150, 230)]);
    assert_eq!(segments(100, 1_000, &transactions), [(100, 230)]);
}

#[test]
fn a_transaction_over_the_limit_is_a_segment_of_its_own() {
    let transactions = [(110, 120), (900, 910), (915, 920)];
    assert_eq!(
        segments(100, 50, &transactions),
        [(100, 120), (120, 910), (910, 920)]
    );
    assert_eq!(segments(100, 50, &[(900, 910)]), [(100, 910)]);
}

#[test]
fn a_keepalive_is_a_boundary_only_between_transactions() {
    let mut b = Boundaries::new(Lsn(100), 1_000);
    assert_eq!(b.keepalive(Lsn(100)), None);
    assert_eq!(b.keepalive(Lsn(130)), Some(Lsn(130)));
    b.message(&begin(150)).unwrap();
    assert!(b.in_transaction());
    assert_eq!(b.keepalive(Lsn(500)), None);
    assert_eq!(b.last(), Lsn(130));
    b.message(&commit(150, 160)).unwrap();
    // Sent before the commit was, and late.
    assert_eq!(b.keepalive(Lsn(140)), None);
    assert_eq!(b.last(), Lsn(160));
}

#[test]
fn a_cut_inside_a_transaction_leaves_it_to_the_next_segment() {
    let mut b = Boundaries::new(Lsn(100), 1_000);
    b.message(&begin(110)).unwrap();
    b.message(&commit(110, 120)).unwrap();
    b.message(&begin(130)).unwrap();
    assert_eq!(b.cut(), Lsn(120));
    assert_eq!(b.from(), Lsn(120));
    assert_eq!(b.message(&commit(130, 140)), Ok(Step::Boundary(Lsn(140))));
}

#[test]
fn a_stream_out_of_order_is_refused() {
    let new = || Boundaries::new(Lsn(100), 1_000);
    assert_eq!(
        new().message(&insert()),
        Err(OrderError::Outside { after: Lsn(100) })
    );
    assert_eq!(
        new().message(&commit(110, 120)),
        Err(OrderError::Outside { after: Lsn(100) })
    );
    assert_eq!(
        new().message(&begin(90)),
        Err(OrderError::Backwards {
            after: Lsn(100),
            commit: Lsn(90)
        })
    );
    let mut b = new();
    b.message(&begin(110)).unwrap();
    assert!(matches!(
        b.message(&begin(130)),
        Err(OrderError::Nested { .. })
    ));
    for wrong in [commit(111, 120), commit(110, 110)] {
        let mut b = new();
        b.message(&begin(110)).unwrap();
        assert!(matches!(
            b.message(&wrong),
            Err(OrderError::OtherCommit { .. })
        ));
        assert_eq!(b.last(), Lsn(100));
    }
}

/// With the smallest limit each transaction of the recording is one segment, and the segments join up.
#[test]
fn a_real_stream_is_cut_after_each_commit() {
    let mut messages = include_str!("../../tests/data/pgoutput-16.txt")
        .lines()
        .map(|line| {
            let hex = line.split_once(' ').unwrap().1;
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            Message::decode(Bytes::from(bytes)).unwrap()
        })
        .peekable();
    let Some(Message::Begin { commit, .. }) = messages.peek() else {
        panic!("a stream starts with a transaction");
    };
    let mut b = Boundaries::new(*commit, 1);
    let (mut cuts, mut ends) = (vec![], vec![]);
    for message in messages {
        match b.message(&message).unwrap() {
            Step::CutBefore(at) => cuts.push(at),
            Step::Boundary(end) => ends.push(end),
            Step::Continue => {}
        }
    }
    cuts.push(b.cut());
    assert_eq!(cuts, ends);
    assert_eq!(ends.len(), 9);
}
