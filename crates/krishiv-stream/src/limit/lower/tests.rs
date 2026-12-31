// SPDX-License-Identifier: Apache-2.0
//! Plan nodes to limit specs.

use std::collections::BTreeMap;

use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_exec::physical::{OperatorId, PhysNode, RangeNode};
use krishiv_state::MemoryBackend;

use super::super::STATE_NAME;
use super::*;

#[test]
fn a_plan_becomes_the_spec_of_its_operator() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("k", ArrowType::Int64, true)]));
    let layout = OperatorLayout::assign([STATE_NAME], &BTreeMap::new(), &mut 6).unwrap();
    // LIMIT 0 is a limit too.
    for limit in [0, 3] {
        let plan = StreamLimitPlan {
            operator_id: OperatorId(7),
            input: Box::new(PhysNode::Range(RangeNode {
                start: 0,
                end: 1,
                step: 1,
                num_slices: None,
                output: krishiv_plan::AttrId(0),
            })),
            limit,
        };
        let backend = Arc::new(MemoryBackend::new());
        let spec = limit_spec(
            &plan,
            Arc::clone(&schema),
            backend,
            layout.clone(),
            Vec::new(),
        );
        assert_eq!(spec.operator, StateOperatorId(7));
        assert_eq!(spec.limit, limit);
        assert_eq!(spec.schema, schema);
        assert_eq!(spec.layout, layout);
        assert!(spec.restore.is_empty());
    }
}
