// SPDX-License-Identifier: Apache-2.0
//! Resolves [`PlanNode::EventTimeWatermark`], `withWatermark(column, delay)`: Spark's `EventTimeWatermark` with its
//! checks of the column, and Spark's `EliminateEventTimeWatermark`, which drops the node over a batch input before the
//! column is looked at. The delay was read when the method was called ([`crate::event_time::watermark_delay_ms`]).

use std::sync::Arc;

use krishiv_common::error::{EventTimeIsNotOnTimestampType, EventTimeMustBeTopLevelColumn};
use krishiv_types::DataType;

use super::AnalysisError;
use super::coerce::quoted_type;
use super::exprs::pretty;
use super::resolve::{Env, Rel, Resolver};
use crate::{Expr, ExprNode, LogicalPlan, PlanNode, ResolvedExpr};

const OPERATOR: &str = "EventTimeWatermark";

impl Resolver<'_> {
    /// Resolves one [`PlanNode::EventTimeWatermark`] over `input`.
    pub(super) fn event_time_watermark(
        &mut self,
        p: &LogicalPlan,
        input: &Arc<LogicalPlan>,
        column: &Arc<Expr>,
        delay_ms: i64,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let c = self.child(input, env)?;
        if !self.streams(&c.plan) {
            return Ok(c);
        }
        let b = self.bind(column, &Self::cx(&c.out, &[&c], env, OPERATOR))?;
        let ExprNode::Resolved(ResolvedExpr::Column(event_time)) = &b.expr.node else {
            return Err(AnalysisError::new(
                EventTimeMustBeTopLevelColumn {
                    event_expr: pretty(&b.shown(), self.ctx.conf.session_zone),
                },
                p.origin,
            ));
        };
        if !is_event_time(&event_time.data_type) {
            return Err(AnalysisError::new(
                EventTimeIsNotOnTimestampType {
                    event_name: format!("`{}`", event_time.name.replace('`', "``")),
                    event_type: quoted_type(Some(&event_time.data_type)),
                },
                p.origin,
            ));
        }
        let node = PlanNode::EventTimeWatermark {
            input: Arc::clone(&c.plan),
            column: Arc::clone(&b.expr),
            delay_ms,
        };
        let mut r = self.make(p.origin, node, c.out.to_vec(), &[&c]);
        r.hidden = Arc::clone(&c.hidden);
        Ok(r)
    }
}

/// Whether a column of type `t` can be the event time: a `TIMESTAMP`, or a window of them.
fn is_event_time(t: &DataType) -> bool {
    match t {
        DataType::Timestamp => true,
        DataType::Struct(s) => s
            .fields()
            .iter()
            .find(|f| f.name() == "end")
            .is_some_and(|f| *f.data_type() == DataType::Timestamp),
        _ => false,
    }
}
