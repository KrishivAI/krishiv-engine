// SPDX-License-Identifier: Apache-2.0
//! Plan nodes to deduplication specs.

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupTime};
use krishiv_state::MemoryBackend;
use krishiv_types::DataType;

use super::super::StreamDedup;
use super::*;
use crate::state_layout::test_layout;

/// `k BIGINT, t TIMESTAMP`.
fn schema() -> SchemaRef {
    let timestamp = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", timestamp, true),
    ]))
}

fn plan(kind: StreamDedupKind) -> StreamDedupPlan {
    StreamDedupPlan {
        operator_id: OperatorId(7),
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        keys: vec![StreamDedupKey {
            column: 0,
            field: None,
            data_type: DataType::Long,
        }],
        time: Some(StreamDedupTime {
            column: 1,
            window: false,
        }),
        kind,
    }
}

fn lower(plan: &StreamDedupPlan) -> Result<StreamDedupSpec> {
    let layout = test_layout(&dedup_state_names(plan)?);
    let backend = Arc::new(MemoryBackend::new());
    dedup_spec(plan, schema(), backend, layout, Vec::new())
}

#[test]
fn a_plan_becomes_the_spec_of_its_operator() {
    let within = StreamDedupKind::WithinWatermark {
        delay_us: 10_000_000,
    };
    for (kind, expected) in [
        (StreamDedupKind::Keys, DedupKind::Keys),
        (
            within,
            DedupKind::WithinWatermark {
                delay_us: 10_000_000,
            },
        ),
    ] {
        let spec = lower(&plan(kind)).unwrap();
        assert_eq!(spec.operator, StateOperatorId(7));
        assert_eq!(spec.kind, expected);
        let key = &spec.keys[0];
        assert_eq!((key.ordinal, key.field), (0, None));
        assert_eq!(key.data_type, DataType::Long);
        let time = spec.time.unwrap();
        assert_eq!((time.ordinal, time.window), (1, false));
        StreamDedup::new(spec).unwrap();
    }
}

#[test]
fn a_window_key_keeps_its_field() {
    let mut window = plan(StreamDedupKind::Keys);
    window.keys[0].field = Some(1);
    window.time = Some(StreamDedupTime {
        column: 1,
        window: true,
    });
    let spec = lower(&window).unwrap();
    assert_eq!(spec.keys[0].field, Some(1));
    assert!(spec.time.unwrap().window);
}

#[test]
fn a_plan_that_is_no_deduplication_is_refused() {
    let within = |delay_us| plan(StreamDedupKind::WithinWatermark { delay_us });
    let mut no_key = plan(StreamDedupKind::Keys);
    no_key.keys.clear();
    let mut no_time = within(0);
    no_time.time = None;
    for (plan, fault) in [
        (no_key, "without a key"),
        (no_time, "without an event time"),
        (within(-1), "negative delay"),
    ] {
        let error = lower(&plan).unwrap_err().to_string();
        assert!(error.contains(fault), "{error}");
    }
}
