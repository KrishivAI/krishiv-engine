// SPDX-License-Identifier: Apache-2.0
//! `withWatermark` of a stream: [`PhysNode::StreamWatermark`].

use std::sync::Arc;

use krishiv_plan::{Expr, LogicalPlan};
use krishiv_types::stream::WatermarkId;

use super::build::{Planned, Planner, column_of, internal};
use crate::error::Result;
use crate::physical::{PhysNode, StreamWatermarkPlan};

impl Planner<'_> {
    /// `input`'s rows with `column` as their event time, `delay_ms` behind which the watermark stays.
    pub(super) fn event_time_watermark(
        &mut self,
        input: &Arc<LogicalPlan>,
        column: &Expr,
        delay_ms: i64,
    ) -> Result<Planned> {
        // Numbered before the watermarks below it, so an id is the node's place in the plan.
        let id = WatermarkId(self.watermarks);
        self.watermarks += 1;
        let planned = self.plan(input)?;
        let position = column_of(column)
            .and_then(|c| planned.layout.iter().position(|l| *l == c))
            .ok_or_else(|| internal("a watermark's event time is no column of its input"))?;
        let delay_us = delay_ms
            .checked_mul(1000)
            .ok_or_else(|| internal("a watermark's delay does not fit in microseconds"))?;
        let detail = format!(
            "{}, delay {delay_ms} ms",
            planned.schema.field(position).name()
        );
        let (schema, layout) = (Arc::clone(&planned.schema), planned.layout.clone());
        Ok(planned.wrap(
            |input| {
                PhysNode::StreamWatermark(StreamWatermarkPlan {
                    id,
                    input,
                    column: position,
                    delay_us,
                })
            },
            schema,
            layout,
            ("StreamWatermark", detail),
        ))
    }
}
