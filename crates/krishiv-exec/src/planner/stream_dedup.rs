// SPDX-License-Identifier: Apache-2.0
//! `dropDuplicates` and `dropDuplicatesWithinWatermark` of a stream: [`PhysNode::StreamDedup`].

use std::sync::Arc;

use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{Expr, LogicalPlan};
use krishiv_types::DataType;

use super::aggregate::next_stream_operator;
use super::build::{Planned, Planner, column_of, internal, list, unsupported};
use crate::error::Result;
use crate::physical::{
    PhysNode, StreamDedupKey, StreamDedupKind, StreamDedupPlan, StreamDedupTime,
};

impl Planner<'_> {
    /// The first row of each of `keys`: for ever or until the watermark reaches the event time among them, or with
    /// `within_watermark` until it reaches the first row's event time plus the delay.
    pub(super) fn stream_deduplicate(
        &mut self,
        input: &Arc<LogicalPlan>,
        keys: &[Arc<Expr>],
        within_watermark: bool,
    ) -> Result<Planned> {
        // `dropDuplicates([])`: Spark's query starts and then fails with STREAM_FAILED.
        if keys.is_empty() {
            return Err(unsupported("a stream deduplication over no columns"));
        }
        let times = EventTimes::of(input);
        let mut timed = (input.resolved_output().into_iter().flatten())
            .filter_map(|c| Some((times.delay_ms(input, c.id)?, c)));
        let time = timed.next();
        // Spark's query starts and then fails with STREAM_FAILED.
        if timed.next().is_some() {
            return Err(unsupported(
                "a stream deduplication over more than one event time column",
            ));
        }
        let planned = self.plan(input)?;
        let operator_id = next_stream_operator(&planned.node)
            .ok_or_else(|| internal("a stream deduplication over rows that are no stream"))?;
        let position = |id| planned.layout.iter().position(|l| *l == id);

        let mut parts = Vec::with_capacity(keys.len());
        for key in keys {
            let column = column_of(key)
                .and_then(position)
                .ok_or_else(|| internal("a deduplication's key is no column of its input"))?;
            let field = planned.schema.field(column);
            let data_type = DataType::from_arrow_field(field)?;
            // The window that is the event time is keyed by its start and end, as its exchange is.
            match (&data_type, &time) {
                (DataType::Struct(ends), Some((_, c))) if position(c.id) == Some(column) => {
                    let ends = ends.fields().iter().enumerate();
                    parts.extend(ends.map(|(at, end)| StreamDedupKey {
                        column,
                        field: Some(at),
                        data_type: end.data_type().clone(),
                    }));
                }
                _ => parts.push(StreamDedupKey {
                    column,
                    field: None,
                    data_type,
                }),
            }
        }
        let kind = match &time {
            Some((delay_ms, _)) if within_watermark => StreamDedupKind::WithinWatermark {
                delay_us: delay_ms
                    .checked_mul(1000)
                    .ok_or_else(|| internal("a watermark's delay does not fit in microseconds"))?,
            },
            None if within_watermark => {
                return Err(internal(
                    "a deduplication within the watermark without an event time",
                ));
            }
            _ => StreamDedupKind::Keys,
        };
        let time = match time {
            Some((_, c)) => Some(StreamDedupTime {
                column: position(c.id)
                    .ok_or_else(|| internal("a deduplication's event time is not in its input"))?,
                window: matches!(c.data_type, DataType::Struct(_)),
            }),
            None => None,
        };
        let name = if within_watermark {
            "StreamDedupWithinWatermark"
        } else {
            "StreamDedup"
        };
        let detail = list(keys);
        let (schema, layout) = (Arc::clone(&planned.schema), planned.layout.clone());
        Ok(planned.wrap(
            |input| {
                PhysNode::StreamDedup(StreamDedupPlan {
                    operator_id,
                    input,
                    keys: parts,
                    time,
                    kind,
                })
            },
            schema,
            layout,
            (name, detail),
        ))
    }
}
