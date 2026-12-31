// SPDX-License-Identifier: Apache-2.0
//! The fragments and edges of a join, and of a join below another.

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::physical::{
    OperatorId, StreamJoinBound, StreamJoinColumn, StreamJoinKey, StreamJoinTime, StreamJoinType,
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

#[test]
fn the_edges_of_a_join_below_the_right_input_follow_the_left_ones() {
    let below = join(watermark(1, leaf(), 0), watermark(2, leaf(), 0));
    let root = join(watermark(0, leaf(), 0), below);
    let query = lowered_over(root, sources(3), vec![0]).unwrap();
    let written: Vec<_> = query.feeds.iter().map(|f| f.exchange.edge.0).collect();
    assert_eq!(written, [0, 1, 2, 3]);
    let read: Vec<_> = query.feeds.iter().map(|f| edges(&f.input)).collect();
    assert_eq!(read, [vec![], vec![], vec![], vec![1, 2]]);
    assert_eq!(edges(&query.input), [0, 3]);
    assert_eq!(query.stateful().len(), 2);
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
