// SPDX-License-Identifier: Apache-2.0
//! The fragments and edges of a join, and of a join below another.

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::physical::{
    OperatorId, StreamDedupKey, StreamDedupKind, StreamDedupPlan, StreamJoinBound,
    StreamJoinColumn, StreamJoinKey, StreamJoinRange, StreamJoinTime, StreamJoinType,
};
use krishiv_types::stream::SourceId;

use super::super::tests::{leaf, lowered_over, watermark};
use super::*;
use crate::source::StreamSource;
use crate::sources::memory::MemorySource;

fn sources(count: u32) -> Vec<Arc<dyn StreamSource>> {
    let time = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![Field::new("t", time, true)]));
    (0..count)
        .map(|id| Arc::new(MemorySource::new(SourceId(id), Arc::clone(&schema))) as _)
        .collect()
}

/// `left JOIN right ON left.t = right.t`, whose first columns are watermarked.
fn join(left: PhysNode, right: PhysNode) -> PhysNode {
    let side = |input| StreamJoinSide {
        input: Box::new(input),
        time: Some(StreamJoinTime {
            column: 0,
            window: false,
            late: true,
            keep_null: false,
        }),
        predicate: None,
    };
    let column = StreamJoinColumn {
        column: 0,
        field: None,
    };
    PhysNode::StreamSymmetricJoin(Box::new(StreamSymmetricJoinPlan {
        operator_id: OperatorId(0),
        join_type: StreamJoinType::Inner,
        left: side(left),
        right: side(right),
        keys: vec![StreamJoinKey {
            left: column,
            right: column,
            data_type: DataType::Timestamp,
            null_safe: false,
        }],
        bound: StreamJoinBound::Key(0),
        residual: None,
    }))
}

fn edges(input: &LocalInput) -> Vec<u32> {
    match input {
        LocalInput::Source(_) => Vec::new(),
        LocalInput::Edges(edges) => edges.iter().map(|e| e.0).collect(),
    }
}

#[test]
fn a_join_reads_a_fragment_of_each_input() {
    let root = join(watermark(0, leaf(), 5), watermark(1, leaf(), 7));
    let query = lowered_over(root, sources(2), vec![0]).unwrap();
    let ids: Vec<_> = query.sources().iter().map(|s| s.id().0).collect();
    assert_eq!(ids, [0, 1]);
    assert_eq!(query.feeds.len(), 2);
    for (at, feed) in (0..).zip(&query.feeds) {
        assert_eq!(feed.exchange.edge, EdgeId(at));
        // The event times are read by a stage after the source's.
        assert_eq!((feed.stages.len(), feed.guards.len()), (2, 1));
    }
    assert_eq!(edges(&query.input), [0, 1]);
    assert_eq!(query.delays_ms().len(), 2);
    let [descriptor] = &query.stateful()[..] else {
        panic!("one operator keeps state");
    };
    assert_eq!(descriptor.states.len(), 3, "{:?}", descriptor.states.keys());
}

/// What the join below returns when its rows expire is late for the watermark the operator above has already.
#[test]
fn an_operator_with_state_above_a_join_is_refused() {
    let below = || join(watermark(1, leaf(), 0), watermark(2, leaf(), 0));
    let dedup = |columns: &[usize], input| {
        let key = |column: &usize| StreamDedupKey {
            column: *column,
            field: None,
            data_type: DataType::Timestamp,
        };
        PhysNode::StreamDedup(StreamDedupPlan {
            operator_id: OperatorId(1),
            input: Box::new(input),
            keys: columns.iter().map(key).collect(),
            time: None,
            kind: StreamDedupKind::Keys,
        })
    };
    let refused = [
        ("a join", join(watermark(0, leaf(), 0), below())),
        ("a join", join(below(), watermark(0, leaf(), 0))),
        ("a join", join(watermark(0, below(), 0), leaf())),
        ("streaming deduplication", dedup(&[0], below())),
        ("streaming deduplication", dedup(&[], below())),
    ];
    for (what, root) in refused {
        let error = lowered_over(root, sources(3), vec![0]).unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        let text = error.to_string();
        assert!(
            text.contains(what) && text.contains("above a join of two streams"),
            "{text}"
        );
    }
    // A watermark alone keeps nothing.
    lowered_over(watermark(0, below(), 0), sources(2), vec![0]).unwrap();
}

#[test]
fn the_edges_of_a_later_input_follow_those_of_the_first() {
    let pair = |first| {
        let root = join(watermark(first, leaf(), 0), watermark(first + 1, leaf(), 0));
        lowered_over(root, sources(2), vec![0]).unwrap()
    };
    let mut query = pair(0);
    assert_eq!(query.feed(pair(2)).unwrap(), EdgeId(4));
    let written: Vec<_> = query.feeds.iter().map(|f| f.exchange.edge.0).collect();
    assert_eq!(written, [0, 1, 2, 3, 4]);
    assert_eq!(edges(&query.feeds[4].input), [2, 3]);
    assert_eq!(edges(&query.input), [0, 1]);
}

#[test]
fn a_join_without_a_bound_on_both_ends_is_refused_before_it_starts() {
    let PhysNode::StreamSymmetricJoin(mut root) =
        join(watermark(0, leaf(), 0), watermark(1, leaf(), 0))
    else {
        panic!("a join");
    };
    let open = StreamJoinRange {
        lower: None,
        upper: None,
    };
    root.bound = StreamJoinBound::Time {
        left: open,
        right: open,
    };
    let root = PhysNode::StreamSymmetricJoin(root);
    let error = lowered_over(root, sources(2), vec![0]).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        error.to_string().contains("time bound on both ends"),
        "{error}"
    );
}

#[test]
fn two_watermarks_with_one_id_are_an_internal_error() {
    let root = join(watermark(0, leaf(), 0), watermark(0, leaf(), 0));
    let error = lowered_over(root, sources(2), vec![0]).unwrap_err();
    assert!(
        error.to_string().contains("two watermarks with the id 0"),
        "{error}"
    );
}
