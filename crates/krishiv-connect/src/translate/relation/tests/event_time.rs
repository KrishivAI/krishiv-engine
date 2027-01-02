// SPDX-License-Identifier: Apache-2.0
//! Tests of the relations that need an event time.

use super::*;

#[test]
fn a_watermark_reads_its_delay_before_its_column() {
    let watermark = |column: &str, delay: &str| {
        relation(RelType::WithWatermark(Box::new(pb::WithWatermark {
            input: input(),
            event_time: column.to_owned(),
            delay_threshold: delay.to_owned(),
        })))
    };
    let PlanNode::EventTimeWatermark {
        column, delay_ms, ..
    } = node(&watermark("`event.ts`", "1 minute 5 seconds"))
    else {
        panic!("not a watermark");
    };
    assert_eq!(delay_ms, 65_000);
    let ExprNode::Column(column) = &column.node else {
        panic!("not a column: {column:?}");
    };
    assert_eq!(column.name, ["event.ts"]);
    assert_eq!(
        code(&watermark("`ts", "soon")),
        ErrorClass::CannotParseInterval
    );
    assert_eq!(
        code(&watermark("ts", "-1 second")),
        ErrorClass::KrishivWatermarkDelayNegative
    );
    assert_eq!(
        code(&watermark("`ts", "1 second")),
        ErrorClass::InvalidAttributeNameSyntax
    );
}
