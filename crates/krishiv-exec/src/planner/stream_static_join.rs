// SPDX-License-Identifier: Apache-2.0
//! The join of a stream with a batch plan (S13): [`PhysNode::StreamStaticJoin`].
//!
//! The stream is the probe side whatever side it is written on, so the join never returns a static row without a
//! match; Spark refuses the joins that would (`krishiv_plan::analyzer::check_streaming`). Keys and the residual are a
//! batch join's. What a batch plan chooses by size is fixed here: the static side is the build side and every task
//! holds all of it, because the operator keeps it from one batch to the next. It publishes no runtime filter, as a
//! source's batch is read before the join runs.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Expr, ExprNode, JoinKind, Literal, LogicalPlan, ResolvedExpr,
};

use super::aggregate::reads_stream;
use super::build::{Planned, Planner, internal, list, unsupported};
use super::explain::ExplainNode;
use super::join::{JoinKeys, join_keys, residual_of, split_and};
use super::properties::Placement;
use crate::error::Result;
use crate::join::JoinType;
use crate::physical::{HashJoinPlan, JoinDistribution, PhysNode, StreamStaticJoinPlan, hash_join};
use crate::values::Producer;

impl Planner<'_> {
    /// The join of `planned`, the left and the right input, of which one reads a stream: the left one if
    /// `stream_left`. `logical` is the other one's logical plan, whose columns fix the order of the static rows'.
    pub(super) fn stream_static_join(
        &mut self,
        planned: (Planned, Planned),
        logical: &Arc<LogicalPlan>,
        stream_left: bool,
        kind: JoinKind,
        on: Option<&Arc<Expr>>,
    ) -> Result<Planned> {
        let (left, right) = planned;
        let left_ids: HashSet<AttrId> = left.layout.iter().copied().collect();
        let right_ids: HashSet<AttrId> = right.layout.iter().copied().collect();
        let mut conjuncts = Vec::new();
        if let Some(on) = on {
            split_and(on, &mut conjuncts);
        }
        let JoinKeys {
            mut keys,
            residual,
            null_aware,
        } = join_keys(kind, &conjuncts, &left_ids, &right_ids);
        let join_type = match (kind, stream_left) {
            (JoinKind::Inner | JoinKind::Cross, _) => JoinType::Inner,
            (JoinKind::LeftOuter | JoinKind::Single, true) | (JoinKind::RightOuter, false) => {
                JoinType::LeftOuter
            }
            (JoinKind::LeftSemi, true) => JoinType::LeftSemi,
            (JoinKind::LeftAnti, true) if null_aware => JoinType::NullAwareAnti,
            (JoinKind::LeftAnti, true) => JoinType::LeftAnti,
            (JoinKind::Existence(_), true) => JoinType::Existence,
            _ => return Err(unsupported("this type of join of a stream and a table")),
        };
        if kind == JoinKind::Single && keys.is_empty() {
            return Err(unsupported("a scalar subquery join without equality keys"));
        }
        if keys.is_empty() {
            // Every row meets every static row: one key that is equal on both sides.
            let one = || Arc::new(Expr::new(ExprNode::Literal(Literal::Integer(1))));
            keys.push((one(), one(), false));
        }
        let (stream, table) = if stream_left {
            (left, right)
        } else {
            for key in &mut keys {
                std::mem::swap(&mut key.0, &mut key.1);
            }
            (right, left)
        };
        if reads_stream(&table.node) {
            return Err(internal("the static side of a join reads a stream"));
        }
        let table = self.in_logical_order(table, logical, on)?;
        let stream_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.0)).collect();
        let table_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.1)).collect();
        let (stream, stream_keys) = self.with_columns(stream, &stream_exprs)?;
        let (table, table_keys) = self.with_columns(table, &table_exprs)?;
        let (stream, stream_keys, table, table_keys) =
            self.unify_join_keys(stream, stream_keys, table, table_keys)?;

        let mut layout = stream.layout.clone();
        if matches!(join_type, JoinType::Inner | JoinType::LeftOuter) {
            layout.extend(&table.layout);
        }
        if let JoinKind::Existence(id) = kind {
            layout.push(id);
        }
        let mut detail = format!(
            "{join_type:?}, stream keys={}, static keys={}",
            list(&stream_exprs),
            list(&table_exprs)
        );
        if !residual.is_empty() {
            let r: Vec<String> = residual.iter().map(ToString::to_string).collect();
            detail.push_str(&format!(", residual: {}", r.join(" AND ")));
        }
        let join = HashJoinPlan {
            residual: residual_of(&stream, &table, &residual),
            probe: Box::new(stream.node),
            build: Box::new(table.node),
            join_type,
            probe_keys: stream_keys,
            build_keys: table_keys,
            null_safe: keys.iter().map(|k| k.2).collect(),
            single_match: kind == JoinKind::Single,
            distinct_build: false,
            runtime_filters: Vec::new(),
            distribution: JoinDistribution::Broadcast,
            select: None,
        };
        // Validates the join and gives its schema, over placeholder cells.
        let schema = hash_join(
            &stream.schema,
            &table.schema,
            &join,
            &self.env,
            None,
            &self.placeholder_values(std::iter::empty())?,
            Producer::default(),
        )?
        .schema();
        let plan = StreamStaticJoinPlan { join };
        if let Some(fault) = plan.fault() {
            return Err(internal(fault));
        }
        Ok(Planned {
            node: PhysNode::StreamStaticJoin(Box::new(plan)),
            schema,
            layout,
            explain: ExplainNode::new(
                "StreamStaticJoin",
                detail,
                vec![stream.explain, table.explain],
            ),
            sites: Vec::new(),
            placement: Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// `table` with the columns of `logical` in their logical order, then those only the condition `on` reads (the
    /// results of its Python UDFs). The static side is planned again when its files change, and a join in it may then
    /// put its sides the other way round; the operator needs the columns where the first plan had them.
    fn in_logical_order(
        &mut self,
        table: Planned,
        logical: &Arc<LogicalPlan>,
        on: Option<&Arc<Expr>>,
    ) -> Result<Planned> {
        let output = logical
            .resolved_output()
            .ok_or_else(|| internal("the static side of a join without output"))?;
        let mut order: Vec<Arc<Expr>> = Vec::with_capacity(table.layout.len());
        let mut ids: Vec<AttrId> = Vec::with_capacity(table.layout.len());
        let mut read = Vec::new();
        if let Some(on) = on {
            columns_of(on, &mut read);
        }
        for c in output.iter().chain(&read) {
            // A column nothing above reads may be missing; the stream's columns are.
            if table.layout.contains(&c.id) && !ids.contains(&c.id) {
                ids.push(c.id);
                order.push(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Column(c.clone()),
                ))));
            }
        }
        if ids == table.layout {
            return Ok(table);
        }
        self.project(table, &order)
    }
}

/// The columns `e` reads, in the order it names them.
fn columns_of(e: &Expr, out: &mut Vec<BoundColumn>) {
    if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node {
        out.push(c.clone());
    }
    e.for_each_child(&mut |c| columns_of(c, out));
}
