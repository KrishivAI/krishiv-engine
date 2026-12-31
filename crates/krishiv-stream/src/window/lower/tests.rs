// SPDX-License-Identifier: Apache-2.0
//! Plan nodes to window specs, and the plans that are refused.

use std::collections::BTreeMap;

use arrow_schema::{DataType as ArrowType, Field, Schema, TimeUnit};
use krishiv_exec::SortKey;
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode, StreamDedupKey, StreamDedupTime};
use krishiv_exec::window::{FrameUnits, WindowFrame, WindowFunction, WindowFunctionPlan};
use krishiv_kernels::datetime::FixedOffset;
use krishiv_state::MemoryBackend;
use krishiv_types::DataType;

use super::*;

fn key(column: usize, field: Option<usize>, data_type: DataType) -> StreamDedupKey {
    StreamDedupKey {
        column,
        field,
        data_type,
    }
}

/// `rank() OVER (PARTITION BY k, t ORDER BY o DESC)` over `k BIGINT, t TIMESTAMP, o BIGINT`.
fn plan() -> StreamWindowPlan {
    StreamWindowPlan {
        operator_id: OperatorId(7),
        input: Box::new(PhysNode::Range(RangeNode {
            start: 0,
            end: 1,
            step: 1,
            num_slices: None,
            output: krishiv_plan::AttrId(0),
        })),
        partition_by: vec![
            key(0, None, DataType::Long),
            key(1, None, DataType::Timestamp),
        ],
        order_by: vec![SortKey {
            column: 2,
            descending: true,
            nulls_first: false,
        }],
        functions: vec![WindowFunctionPlan {
            function: WindowFunction::Rank,
            frame: WindowFrame::whole(FrameUnits::Rows),
            filter: None,
            name: "r".to_owned(),
        }],
        retracts: true,
        time: Some(StreamDedupTime {
            column: 1,
            window: false,
        }),
        output: StreamWindowOutput::Changelog,
    }
}

fn lower(plan: &StreamWindowPlan) -> Result<StreamWindowSpec> {
    let timestamp = ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let schema = Schema::new(vec![
        Field::new("k", ArrowType::Int64, true),
        Field::new("t", timestamp, true),
        Field::new("o", ArrowType::Int64, true),
    ]);
    let session = WindowSession {
        ansi: true,
        zone: ZoneRef::Fixed(FixedOffset(3600)),
        moments: MomentRules::default(),
        spill: None,
    };
    let backend = Arc::new(MemoryBackend::new());
    let name = window_state_name(plan, &schema)?;
    let layout = OperatorLayout::assign([name.as_str()], &BTreeMap::new(), &mut 6)?;
    window_spec(plan, Arc::new(schema), session, backend, layout, Vec::new())
}

#[test]
fn a_plan_becomes_the_spec_of_its_operator() {
    let spec = lower(&plan()).unwrap();
    assert_eq!(spec.operator, StateOperatorId(7));
    let keys = spec.partition_by.iter().map(|k| (k.ordinal, k.field));
    assert_eq!(keys.collect::<Vec<_>>(), [(0, None), (1, None)]);
    assert_eq!(spec.order_by, plan().order_by);
    assert_eq!(spec.functions, plan().functions);
    assert!(spec.ansi && spec.retracts && spec.spill.is_none());
    assert!(matches!(spec.zone, ZoneRef::Fixed(FixedOffset(3600))));
    assert!(spec.time.is_some_and(|t| t.ordinal == 1 && !t.window));
    assert_eq!(spec.output, WindowOutput::Changelog);
    StreamWindow::new(spec).unwrap();

    let append = StreamWindowPlan {
        output: StreamWindowOutput::Append,
        ..plan()
    };
    assert_eq!(lower(&append).unwrap().output, WindowOutput::Append);
}

#[test]
fn plans_no_operator_can_run_are_refused() {
    let refused = [
        (
            StreamWindowPlan {
                functions: Vec::new(),
                ..plan()
            },
            "a stream window without a function",
        ),
        (
            StreamWindowPlan {
                time: None,
                output: StreamWindowOutput::Append,
                ..plan()
            },
            "a stream window without an event time",
        ),
        (
            StreamWindowPlan {
                partition_by: vec![key(0, None, DataType::Long)],
                ..plan()
            },
            "a stream window whose event time is not a partition column",
        ),
    ];
    for (plan, text) in refused {
        let error = lower(&plan).err().unwrap().to_string();
        assert!(error.contains(text), "{error}");
    }
}
