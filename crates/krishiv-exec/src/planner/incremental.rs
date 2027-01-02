// SPDX-License-Identifier: Apache-2.0
//! The physical plan of ΔQ, the change plan one incremental refresh runs (0.4 M1 design §2).
//!
//! [`plan_incremental`] walks the [`IvmPlan`] and gives each node its physical form: a source scan becomes a
//! [`PhysNode::StreamDeltaScan`], a linear node the filter or projection a batch plan has, and an operator with state
//! its stream node under the operator id [`IvmPlan::operator_ids`] gives it. The plan has no exchange: whoever runs
//! it cuts it at the operators with state and moves the rows by their keys.
//!
//! What this version does not plan is refused with `UNSUPPORTED_FEATURE`, and the refresh recomputes the view: Python
//! functions.
//!
//! The term of a recursive CTE is part of its node, which runs it once per level. What the term reads besides the
//! loop is an input of the node ([`LoopTerm`]), so it runs once.
//!
//! A constant relation is the leaf a batch plan has; whoever runs the plan gives its rows once, in the first refresh.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use krishiv_optimizer::ivm::{as_of_ties, maintained_join_condition};
use krishiv_plan::ivm::reason::RecomputeCause;
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{
    AsOfDirection, AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind,
    GeneratorKind, Grouping, JoinCondition, JoinKind, Literal, LogicalPlan, PlanNode, ResolvedExpr,
    ResolvedFunction, TableVersion, contains_finalize_state,
};

use super::PlanningContext;
use super::aggregate::replace;
use super::build::{
    Planned, Planner, column_of, columns, has_subquery, internal, loop_limits, loop_schema,
    one_row, orders, range_node, select, unsupported,
};
use super::eval::canonical_carrier;
use super::explain::ExplainNode;
use super::join::{equality, sides, split_and};
use super::properties::Placement;
use super::python_udf::{has_python_aggregate_udf, has_python_udf};
use crate::aggregate::{AggregateFunction, distinct_arguments};
use crate::error::Result;
use crate::join::JoinType;
use crate::physical::{
    DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, Residual, StreamAggregatePlan,
    StreamAsOfJoinPlan, StreamDedupKey, StreamDeltaJoinPlan, StreamDeltaLoopPlan,
    StreamDeltaScanPlan, StreamDistinctPlan, StreamMatchJoinPlan, StreamTopNOutput, StreamTopNPlan,
    StreamWindowOutput, StreamWindowPlan,
};
use crate::window::{FrameUnits, RankLike, WindowFrame, WindowFunction};

/// The physical plan of `delta`, whose output is the changes of the view's columns, in the view's order.
///
/// # Errors
/// `UNSUPPORTED_FEATURE` for a node this version does not plan (the module docs list them), and the planner's own
/// errors otherwise.
pub fn plan_incremental(delta: &IvmPlan, cx: &PlanningContext) -> Result<PhysicalPlan> {
    let run = || {
        let root = delta.of();
        let output = root
            .resolved_output()
            .ok_or_else(|| internal("the view's plan has no resolved output"))?;
        let mut planner = Planner::new(cx, root);
        let planned = planner.delta(delta, &mut 0)?;
        let mut planned = select(planned, &output, "Project")?;
        if root.reads_through_barrier() {
            planned.explain.drop_facts();
        }
        Ok(PhysicalPlan::new(
            planned.node,
            planned.schema,
            planned.explain,
            planner.env.to_plan(),
        )
        .with_warnings(planner.warnings))
    };
    krishiv_common::stack::on_big_stack(run)
        .ok_or_else(|| internal("cannot start a planner thread"))?
}

/// The recursive term being planned, which [`Planner::delta`] cuts at what does not read the loop.
pub(super) struct LoopTerm {
    /// The loop's id in the logical plan.
    id: u32,
    /// The relations the term reads besides the loop, in the order it reads them.
    inputs: Vec<PhysNode>,
}

/// Whether `node` reads the loop `id`.
fn reads_loop(node: &IvmPlan, id: u32) -> bool {
    match (node.op(), &node.of().node) {
        (IvmOp::LoopDelta, PlanNode::UnionLoopRef { id: read, .. }) => *read == id,
        _ => node.inputs().iter().any(|input| reads_loop(input, id)),
    }
}

impl Planner<'_> {
    /// The changes `node` gives, as an input of the loop when `node` is the part of a recursive term that does not
    /// read it.
    fn delta(&mut self, node: &IvmPlan, last: &mut u32) -> Result<Planned> {
        let base = (self.term).take_if(|term| !reads_loop(node, term.id));
        let Some(mut term) = base else {
            return self.delta_node(node, last);
        };
        let mut planned = self.delta_node(node, last)?;
        term.inputs.push(planned.node);
        // Input 0 is the anchor.
        planned.node = PhysNode::LoopRef {
            id: u32::try_from(term.inputs.len())
                .map_err(|_| internal("a recursive term reads too many relations"))?,
            layout: planned.layout.clone(),
        };
        self.term = Some(term);
        Ok(planned)
    }

    /// The changes `node` gives. `last` is the operator id given last: ids are pre-order positions, as in
    /// [`IvmPlan::operator_ids`].
    fn delta_node(&mut self, node: &IvmPlan, last: &mut u32) -> Result<Planned> {
        // The view's own table serves a declared key, so the changes below it are the plan's. The node has an id
        // of its own outside the count.
        if let IvmOp::ServeIndex { .. } = node.op() {
            return self.delta_input(node, last);
        }
        *last = last
            .checked_add(1)
            .ok_or_else(|| internal("more operators than ids"))?;
        let id = OperatorId(*last);
        refuse_expressions(node.of())?;
        match node.op() {
            IvmOp::Constant => constant(node.of()),
            IvmOp::DeltaScan { from, to } => self.delta_scan(node.of(), *from, *to),
            IvmOp::Linear if matches!(node.of().node, PlanNode::Union { .. }) => {
                self.delta_union(node, last)
            }
            IvmOp::Linear => {
                let child = self.delta_input(node, last)?;
                self.delta_linear(node.of(), child)
            }
            IvmOp::IncDistinct => {
                let child = self.delta_input(node, last)?;
                self.delta_distinct(node.of(), child, id)
            }
            IvmOp::IncAggregate => {
                let child = self.delta_input(node, last)?;
                self.delta_aggregate(node.of(), child, |plan| {
                    PhysNode::StreamIncAggregate(StreamAggregatePlan {
                        operator_id: id,
                        ..plan
                    })
                })
            }
            IvmOp::RecomputeGroups(RecomputeCause::WindowPartition) => {
                let child = self.delta_input(node, last)?;
                self.delta_window(node.of(), child, id)
            }
            IvmOp::TopN { offset, limit } => {
                let child = self.delta_input(node, last)?;
                self.delta_top_n(node.of(), child, id, *offset, *limit)
            }
            IvmOp::RecomputeGroups(_) => {
                let child = self.delta_input(node, last)?;
                self.delta_aggregate(node.of(), child, |plan| {
                    PhysNode::StreamRecomputeGroups(StreamAggregatePlan {
                        operator_id: id,
                        ..plan
                    })
                })
            }
            IvmOp::DeltaJoin | IvmOp::DeltaMatchJoin | IvmOp::DeltaThetaJoin => {
                self.delta_join(node, id, last)
            }
            IvmOp::DeltaAsOf => self.delta_as_of(node, id, last),
            IvmOp::DeltaLoop => self.delta_loop(node, id, last),
            IvmOp::LoopDelta => self.delta_loop_ref(node.of()),
            op => Err(unsupported(&format!(
                "{} in an incremental refresh",
                op.name()
            ))),
        }
    }

    /// The changes of the one input of `node`.
    fn delta_input(&mut self, node: &IvmPlan, last: &mut u32) -> Result<Planned> {
        match node.inputs() {
            [input] => self.delta(input, last),
            _ => Err(unsupported(&format!(
                "a {} of several inputs in an incremental refresh",
                relation(&node.of().node)
            ))),
        }
    }

    /// The changes of a `UNION ALL` are those of its inputs, in the union's columns. `UNION` is a distinct over one.
    fn delta_union(&mut self, node: &IvmPlan, last: &mut u32) -> Result<Planned> {
        let PlanNode::Union { inputs, .. } = &node.of().node else {
            return Err(internal(
                "the changes of a union of a node that is no union",
            ));
        };
        let planned = node
            .inputs()
            .iter()
            .map(|input| self.delta(input, last))
            .collect::<Result<_>>()?;
        self.union_of(node.of(), inputs, planned)
    }

    /// A recursive CTE: its anchor and the relations its term reads are the inputs, and the term runs inside the node.
    fn delta_loop(&mut self, node: &IvmPlan, id: OperatorId, last: &mut u32) -> Result<Planned> {
        let PlanNode::UnionLoop {
            id: loop_id,
            max_level,
            limit,
            output,
            ..
        } = &node.of().node
        else {
            return Err(internal("a maintained recursion is no recursive CTE"));
        };
        let [anchor, term] = node.inputs() else {
            return Err(internal("a maintained recursion has other than two inputs"));
        };
        if limit.is_some() {
            return Err(unsupported(
                "a LIMIT of a recursive common table expression in an incremental refresh",
            ));
        }
        let anchor = self.delta(anchor, last)?;
        if anchor.schema.fields().len() != output.len() {
            return Err(internal("a recursive CTE whose anchor has another width"));
        }
        let schema = loop_schema(&anchor.schema, output);
        self.loops.insert(*loop_id, Arc::clone(&schema));
        let outer = self.term.replace(LoopTerm {
            id: *loop_id,
            inputs: Vec::new(),
        });
        let planned = self.delta(term, last);
        self.loops.remove(loop_id);
        let term = std::mem::replace(&mut self.term, outer);
        let planned = planned?;
        let read = term
            .ok_or_else(|| internal("a recursive term lost its inputs"))?
            .inputs;
        if planned.schema.fields().len() != output.len() {
            return Err(internal(
                "a recursive CTE whose recursive term has another width",
            ));
        }
        let layout: Vec<AttrId> = output.iter().map(|c| c.id).collect();
        let limits = loop_limits(&self.cx.config, *max_level);
        let explain = ExplainNode::new(
            "StreamDeltaLoop",
            format!("#{loop_id} [{}]", columns(output)),
            vec![anchor.explain, planned.explain],
        );
        Ok(Planned {
            ordering: Vec::new(),
            node: PhysNode::StreamDeltaLoop(StreamDeltaLoopPlan {
                operator_id: id,
                inputs: std::iter::once(anchor.node).chain(read).collect(),
                term: Box::new(planned.node),
                layout: layout.clone(),
                nullable: output.iter().map(|c| c.nullable).collect(),
                limits,
            }),
            schema,
            layout,
            explain,
            sites: Vec::new(),
            placement: Placement::Unknown,
        })
    }

    /// The change of the previous level, which a recursive term reads.
    fn delta_loop_ref(&mut self, of: &LogicalPlan) -> Result<Planned> {
        let PlanNode::UnionLoopRef { id, output } = &of.node else {
            return Err(internal("the change of a level of a node that is no loop"));
        };
        let mut planned = self.loop_ref(*id, output)?;
        planned.node = PhysNode::LoopRef {
            id: 0,
            layout: planned.layout.clone(),
        };
        Ok(planned)
    }

    fn delta_scan(
        &mut self,
        of: &Arc<LogicalPlan>,
        from: Option<TableVersion>,
        to: Option<TableVersion>,
    ) -> Result<Planned> {
        let PlanNode::Scan(scan) = &of.node else {
            return Err(internal("a change scan of a node that is no scan"));
        };
        let mut planned = self.scan_reading(of, scan, None, false, None)?;
        let PhysNode::Scan(scan) = planned.node else {
            return Err(internal("a planned scan is no scan"));
        };
        planned.node = PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan { scan, from, to }));
        planned.explain.name = "StreamDeltaScan".to_owned();
        // A change is read whether or not a join partner exists: no runtime filter may reach the scan.
        planned.sites.clear();
        planned.placement = Placement::Unknown;
        planned.ordering.clear();
        Ok(planned)
    }

    fn delta_linear(&mut self, of: &LogicalPlan, mut input: Planned) -> Result<Planned> {
        match &of.node {
            PlanNode::Filter { predicate, .. } => self.filter(input, predicate),
            PlanNode::Project { exprs, .. } => self.project(input, exprs),
            PlanNode::Shift { offset, .. } => {
                for id in &mut input.layout {
                    id.0 =
                        id.0.checked_add(*offset)
                            .ok_or_else(|| internal("attribute id overflow"))?;
                }
                // Both name columns by the ids below the shift.
                input.sites.clear();
                input.placement = Placement::Unknown;
                input.ordering.clear();
                Ok(input)
            }
            PlanNode::Generate {
                kind: GeneratorKind::PythonUdtf,
                ..
            } => Err(unsupported(
                "a lateral Python table function in an incremental refresh",
            )),
            PlanNode::Generate {
                kind,
                outer,
                arg,
                output,
                ..
            } => self.generate(input, *kind, *outer, arg, output),
            PlanNode::Expand {
                projections,
                output,
                ..
            } => self.expand(input, projections, output),
            // A table has no order and the exchanges are the operators' own. Nothing is moved below a security
            // barrier: this planner pushes no predicate.
            PlanNode::SubqueryAlias { .. }
            | PlanNode::Hint { .. }
            | PlanNode::JoinHint { .. }
            | PlanNode::Sort { .. }
            | PlanNode::Repartition { .. }
            | PlanNode::SecurityBarrier { .. } => Ok(input),
            _ => Err(unsupported(&format!(
                "{} in an incremental refresh",
                relation(&of.node)
            ))),
        }
    }

    /// An aggregate with calls: the batch plan's aggregate and the projections over it, with the aggregate replaced
    /// by the stream node `make` builds. `make` sets the operator id.
    fn delta_aggregate(
        &mut self,
        of: &LogicalPlan,
        mut input: Planned,
        make: impl FnOnce(StreamAggregatePlan) -> PhysNode,
    ) -> Result<Planned> {
        let PlanNode::Aggregate {
            grouping,
            aggregates,
            unsorted_map_keys_from,
            ..
        } = &of.node
        else {
            return Err(internal("a maintained aggregate is no aggregate"));
        };
        // One phase: the operator's input is moved by the group key before it.
        input.placement = Placement::Single;
        let mut planned =
            self.aggregate(input, grouping, aggregates, *unsorted_map_keys_from, None)?;
        planned.placement = Placement::Unknown;
        let mut node = &mut planned.node;
        while let PhysNode::Project { input, .. } | PhysNode::Filter { input, .. } = node {
            node = input;
        }
        let PhysNode::Aggregate { .. } = node else {
            return Err(internal("a planned aggregate has no aggregate"));
        };
        let PhysNode::Aggregate {
            input,
            mut aggregate,
        } = std::mem::replace(node, PhysNode::OneRow)
        else {
            return Err(internal("a planned aggregate has no aggregate"));
        };
        // The operators keep one set of distinct arguments per group.
        distinct_arguments(&aggregate.aggregates, &aggregate.distinct)?;
        aggregate.sorted_key = None;
        let stream = make(StreamAggregatePlan {
            input,
            operator_id: OperatorId(0),
            aggregate,
            time: None,
        });
        rename(
            &mut planned.explain,
            "HashAggregate",
            match stream {
                PhysNode::StreamIncAggregate(_) => "StreamIncAggregate",
                _ => "StreamRecomputeGroups",
            },
        );
        *node = stream;
        Ok(planned)
    }

    /// Window functions: the batch plan's window without its sort, which the operator does over each partition the
    /// refresh changed.
    fn delta_window(
        &mut self,
        of: &LogicalPlan,
        input: Planned,
        id: OperatorId,
    ) -> Result<Planned> {
        let PlanNode::Window {
            exprs,
            partition_by,
            order_by,
            ..
        } = &of.node
        else {
            return Err(internal("a maintained window is no window"));
        };
        let input = unplaced(input);
        let planned = self.window(of, input, exprs, partition_by, order_by, None)?;
        stream_window(planned, id)
    }

    /// The rows of a global sort in `[offset, offset + limit)`. The top-N operator keeps the first rows alone, so a
    /// range that starts later, or has no end, numbers every row and filters by the number.
    fn delta_top_n(
        &mut self,
        of: &LogicalPlan,
        input: Planned,
        id: OperatorId,
        offset: u64,
        limit: Option<u64>,
    ) -> Result<Planned> {
        let PlanNode::Sort { order, .. } = &of.node else {
            return Err(internal("a maintained limit is not over a sort"));
        };
        let input = unplaced(input);
        if let (0, Some(limit @ 1..)) = (offset, limit) {
            let (input, order_by) = self.sort_keys(input, order)?;
            let (schema, layout) = (Arc::clone(&input.schema), input.layout.clone());
            let detail = format!("{limit}, {}", orders(order));
            let mut planned = input.wrap(
                |input| {
                    PhysNode::StreamTopN(StreamTopNPlan {
                        operator_id: id,
                        input,
                        partition_by: Vec::new(),
                        order_by,
                        function: RankLike::RowNumber,
                        limit,
                        retracts: true,
                        time: None,
                        output: StreamTopNOutput::Changelog,
                    })
                },
                schema,
                layout,
                ("StreamTopN", detail),
            );
            forget_places(&mut planned);
            return Ok(planned);
        }
        // `count(*)` over the rows so far is `row_number()` as a BIGINT.
        let number = BoundColumn {
            id: self.fresh_id(),
            name: "_row_number".to_owned(),
            data_type: krishiv_types::DataType::Long,
            nullable: false,
        };
        let counts = [(WindowFrame::running(FrameUnits::Rows), number.clone())];
        let planned = self.window_with(of, input, &[], &[], order, None, &counts)?;
        let mut planned = stream_window(planned, id)?;
        // No table has more rows than a BIGINT counts.
        let bound = |rows: u64| i64::try_from(rows).unwrap_or(i64::MAX);
        if offset > 0 {
            planned = self.filter(planned, &compare(Builtin::Gt, &number, bound(offset)))?;
        }
        if let Some(limit) = limit {
            let end = bound(offset.saturating_add(limit));
            planned = self.filter(planned, &compare(Builtin::LtEq, &number, end))?;
        }
        Ok(planned)
    }

    /// `SELECT DISTINCT`, or a `GROUP BY` without an aggregate call: the distinct keys, then the output expressions
    /// over them.
    fn delta_distinct(
        &mut self,
        of: &LogicalPlan,
        input: Planned,
        id: OperatorId,
    ) -> Result<Planned> {
        let (keys, outputs) = match &of.node {
            PlanNode::Distinct { input: below } => {
                let output = below
                    .resolved_output()
                    .ok_or_else(|| internal("a distinct without output"))?;
                return Ok(distinct(select(input, &output, "Project")?, id));
            }
            PlanNode::Aggregate {
                grouping: Grouping::GroupBy(keys),
                aggregates,
                ..
            } => (keys, aggregates),
            _ => {
                return Err(unsupported(&format!(
                    "a distinct of {} in an incremental refresh",
                    relation(&of.node)
                )));
            }
        };
        // Collated keys give back a representative through a call.
        if keys.is_empty() || outputs.iter().any(|e| has_aggregate_call(e)) {
            return Err(unsupported(
                "a GROUP BY without a key, or over collated keys, in an incremental refresh",
            ));
        }
        let mut unique: Vec<Arc<Expr>> = Vec::with_capacity(keys.len());
        let mut names: Vec<String> = Vec::with_capacity(keys.len());
        for key in keys {
            let name = krishiv_plan::identity_string(key);
            if !names.contains(&name) {
                names.push(name);
                unique.push(Arc::clone(key));
            }
        }
        let (input, at) = self.with_columns(input, &unique)?;
        let mut columns: Vec<BoundColumn> = Vec::with_capacity(at.len());
        let mut computed: HashMap<String, BoundColumn> = HashMap::new();
        for ((key, name), at) in unique.iter().zip(names).zip(at) {
            let field = input.schema.field(at);
            let column = BoundColumn {
                id: input.column_attr(at)?,
                name: key.to_string(),
                data_type: krishiv_types::DataType::from_arrow_field(field)?,
                nullable: field.is_nullable(),
            };
            // An attribute reads its own column by id.
            if column_of(key).is_none() {
                computed.insert(name, column.clone());
            }
            if columns.iter().all(|c| c.id != column.id) {
                columns.push(column);
            }
        }
        let exprs: Vec<Arc<Expr>> = columns.into_iter().map(column).collect();
        let planned = distinct(self.project(input, &exprs)?, id);
        let outputs = outputs
            .iter()
            .map(|e| replace(e, &computed, &HashMap::new()))
            .collect::<Result<Vec<_>>>()?;
        self.project(planned, &outputs)
    }

    fn delta_join(&mut self, node: &IvmPlan, id: OperatorId, last: &mut u32) -> Result<Planned> {
        let PlanNode::Join { kind, .. } = &node.of().node else {
            return Err(internal("a maintained join is no join"));
        };
        let condition = maintained_join_condition(node)?;
        // Each input with the count of its own columns and its key columns.
        let mut sides: Vec<(Planned, usize, Vec<usize>)> = Vec::with_capacity(node.inputs().len());
        for arranged in node.inputs() {
            // A join without an equality keeps its inputs as they are, by no key.
            if matches!(node.op(), IvmOp::DeltaThetaJoin) {
                let input = self.delta(arranged, last)?;
                let own = input.layout.len();
                sides.push((input, own, Vec::new()));
                continue;
            }
            let IvmOp::Arrange { keys } = arranged.op() else {
                return Err(internal("a maintained join's input is not arranged"));
            };
            *last = last
                .checked_add(1)
                .ok_or_else(|| internal("more operators than ids"))?;
            if keys.len() != condition.null_safe.len() {
                return Err(internal("a maintained join's inputs have different keys"));
            }
            for key in keys {
                refuse_expression(key)?;
            }
            let input = self.delta_input(arranged, last)?;
            let own = input.layout.len();
            let (input, keys) = self.with_columns(input, keys)?;
            sides.push((input, own, keys));
        }
        for slot in 0..condition.null_safe.len() {
            self.unify_slot(&mut sides, slot)?;
        }
        let mut layout: Vec<Vec<AttrId>> = Vec::with_capacity(sides.len());
        let mut fields: Vec<Vec<arrow_schema::Field>> = Vec::with_capacity(sides.len());
        let mut inputs = Vec::with_capacity(sides.len());
        let mut explain = Vec::with_capacity(sides.len());
        for (input, own, keys) in sides {
            layout.push(input.layout.iter().take(own).copied().collect());
            fields.push(
                input
                    .schema
                    .fields()
                    .iter()
                    .take(own)
                    .map(|f| f.as_ref().clone())
                    .collect(),
            );
            explain.push(input.explain);
            inputs.push(DeltaJoinInput {
                input: input.node,
                keys,
                projection: (0..own).collect(),
            });
        }
        let detail = format!(
            "{kind:?}, null-safe keys {:?}, residual [{}]",
            condition.null_safe,
            condition
                .residual
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let residual = (!condition.residual.is_empty()).then(|| Residual {
            layout: layout.concat(),
            conjuncts: condition.residual,
        });
        let null_safe = condition.null_safe;
        let (name, node) = if matches!(node.op(), IvmOp::DeltaJoin | IvmOp::DeltaThetaJoin) {
            let plan = StreamDeltaJoinPlan {
                operator_id: id,
                inputs,
                null_safe,
                residual,
            };
            ("StreamDeltaJoin", PhysNode::StreamDeltaJoin(plan))
        } else {
            let join_type = match_join_output(*kind, &mut layout, &mut fields)?;
            let plan = StreamMatchJoinPlan {
                operator_id: id,
                inputs,
                join_type,
                null_safe,
                residual,
            };
            ("StreamMatchJoin", PhysNode::StreamMatchJoin(plan))
        };
        Ok(Planned {
            node,
            schema: Arc::new(arrow_schema::Schema::new(fields.concat())),
            layout: layout.concat(),
            explain: ExplainNode::new(name, detail, explain),
            sites: Vec::new(),
            placement: Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// An as-of join that keeps both inputs by key and as-of value. Its keys are the `=` conjuncts between the
    /// sides; every other conjunct is the residual, which a right row must pass to be taken.
    fn delta_as_of(&mut self, node: &IvmPlan, id: OperatorId, last: &mut u32) -> Result<Planned> {
        let PlanNode::AsOfJoin {
            kind,
            condition,
            as_of,
            ..
        } = &node.of().node
        else {
            return Err(internal("a maintained as-of join is none"));
        };
        let forward = match as_of.direction {
            AsOfDirection::Backward => false,
            AsOfDirection::Forward => true,
            _ => {
                return Err(unsupported(
                    "a nearest as-of join in an incremental refresh",
                ));
            }
        };
        if as_of.tolerance.is_some() || as_of.distance.is_some() || as_of.distance_on_every_pair {
            return Err(unsupported(
                "an as-of join with a tolerance or a distance in an incremental refresh",
            ));
        }
        let left_outer = match kind {
            JoinKind::Inner => false,
            JoinKind::LeftOuter => true,
            _ => return Err(unsupported("an as-of join other than inner or left outer")),
        };
        let ties = as_of_ties(as_of).ok_or_else(|| {
            unsupported("an as-of join on values it casts in an incremental refresh")
        })?;
        let [left, right] = node.inputs() else {
            return Err(internal("a maintained as-of join has no two inputs"));
        };
        let (left, right) = (self.delta(left, last)?, self.delta(right, last)?);

        let mut conjuncts = Vec::new();
        match condition {
            JoinCondition::On(on) => split_and(on, &mut conjuncts),
            JoinCondition::None => {}
            _ => {
                return Err(internal(
                    "an as-of join's USING reached the physical planner unexpanded",
                ));
            }
        }
        let ids = |input: &Planned| input.layout.iter().copied().collect::<HashSet<_>>();
        let (left_ids, right_ids) = (ids(&left), ids(&right));
        let (mut left_exprs, mut right_exprs) = (Vec::new(), Vec::new());
        let mut residual = Vec::new();
        for conjunct in conjuncts {
            let key = equality(conjunct)
                .filter(|(_, _, null_safe)| !null_safe)
                .and_then(|(l, r, _)| sides(l, r, &left_ids, &right_ids));
            if let Some((l, r)) = key {
                refuse_expression(&l)?;
                refuse_expression(&r)?;
                left_exprs.push(l);
                right_exprs.push(r);
            } else {
                residual.push(Arc::new(conjunct.clone()));
            }
        }
        let keys = left_exprs.len();
        // The value is a slot after the keys: both sides compare it in one Arrow type.
        left_exprs.push(Arc::clone(&as_of.left));
        right_exprs.push(Arc::clone(&as_of.right));
        let mut inputs = Vec::with_capacity(2);
        for (input, exprs) in [(left, left_exprs), (right, right_exprs)] {
            let own = input.layout.len();
            let (input, slots) = self.with_columns(input, &exprs)?;
            inputs.push((input, own, slots));
        }
        for slot in 0..=keys {
            self.unify_slot(&mut inputs, slot)?;
        }

        let mut layout: Vec<Vec<AttrId>> = Vec::with_capacity(2);
        let mut fields: Vec<Vec<arrow_schema::Field>> = Vec::with_capacity(2);
        let mut values = Vec::with_capacity(2);
        let mut tie_columns = Vec::new();
        let mut planned = Vec::with_capacity(2);
        let mut explain = Vec::with_capacity(2);
        for (side, (mut input, own, mut slots)) in inputs.into_iter().enumerate() {
            if side == 1 {
                (input, tie_columns) = self.with_columns(input, &ties)?;
            }
            values.push(slots.pop().ok_or_else(|| internal("as-of value arity"))?);
            layout.push(input.layout.iter().take(own).copied().collect());
            let own_fields = input.schema.fields().iter().take(own);
            fields.push(own_fields.map(|f| f.as_ref().clone()).collect());
            explain.push(input.explain);
            planned.push(DeltaJoinInput {
                input: input.node,
                keys: slots,
                projection: (0..own).collect(),
            });
        }
        let &[left_value, right_value] = values.as_slice() else {
            return Err(internal("as-of value arity"));
        };
        let op = as_of.direction.sql_operator(as_of.allow_exact);
        let detail = format!(
            "{kind:?}, {} {} {}, {keys} keys, residual [{}]",
            as_of.left,
            op.unwrap_or("nearest"),
            as_of.right,
            residual
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let residual = (!residual.is_empty()).then(|| Residual {
            layout: layout.concat(),
            conjuncts: residual,
        });
        if left_outer {
            match_join_output(JoinKind::LeftOuter, &mut layout, &mut fields)?;
        }
        Ok(Planned {
            node: PhysNode::StreamAsOfJoin(StreamAsOfJoinPlan {
                operator_id: id,
                inputs: planned,
                left_value,
                right_value,
                ties: tie_columns,
                forward,
                allow_exact: as_of.allow_exact,
                left_outer,
                residual,
            }),
            schema: Arc::new(arrow_schema::Schema::new(fields.concat())),
            layout: layout.concat(),
            explain: ExplainNode::new("StreamAsOfJoin", detail, explain),
            sites: Vec::new(),
            placement: Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// Key slot `slot` in one Arrow type on every side: sides that store one Spark `STRING` or `BINARY` in different
    /// encodings compare in its canonical carrier.
    fn unify_slot(
        &mut self,
        sides: &mut Vec<(Planned, usize, Vec<usize>)>,
        slot: usize,
    ) -> Result<()> {
        let mut types = Vec::with_capacity(sides.len());
        for (input, _, keys) in sides.iter() {
            let key = keys.get(slot).ok_or_else(|| internal("join key arity"))?;
            types.push(input.stored(*key)?.clone());
        }
        let Some(first) = types.first() else {
            return Ok(());
        };
        if types.iter().all(|t| t == first) {
            return Ok(());
        }
        let carrier = canonical_carrier(first)
            .filter(|c| {
                types
                    .iter()
                    .all(|t| canonical_carrier(t).as_ref() == Some(c))
            })
            .ok_or_else(|| internal("the sides of a join key have different types"))?;
        let mut unified = Vec::with_capacity(sides.len());
        for ((mut input, own, mut keys), stored) in std::mem::take(sides).into_iter().zip(types) {
            if stored != carrier
                && let Some(key) = keys.get_mut(slot)
            {
                (input, *key) = self.recast_key(input, *key, &carrier)?;
            }
            unified.push((input, own, keys));
        }
        *sides = unified;
        Ok(())
    }
}

/// The join type of a match join of `kind`; `layout` and `fields`, one entry per side, become its output.
fn match_join_output(
    kind: JoinKind,
    layout: &mut Vec<Vec<AttrId>>,
    fields: &mut Vec<Vec<arrow_schema::Field>>,
) -> Result<JoinType> {
    let mut pad = |side: usize| {
        for f in fields.get_mut(side).into_iter().flatten() {
            *f = f.clone().with_nullable(true);
        }
    };
    let join_type = match kind {
        JoinKind::LeftOuter => {
            pad(1);
            return Ok(JoinType::LeftOuter);
        }
        JoinKind::RightOuter => {
            pad(0);
            return Ok(JoinType::RightOuter);
        }
        JoinKind::FullOuter => {
            pad(0);
            pad(1);
            return Ok(JoinType::FullOuter);
        }
        JoinKind::LeftSemi => JoinType::LeftSemi,
        JoinKind::LeftAnti => JoinType::LeftAnti,
        JoinKind::Existence(_) => JoinType::Existence,
        _ => return Err(internal("a match join of a join that counts no matches")),
    };
    layout.truncate(1);
    fields.truncate(1);
    if let JoinKind::Existence(id) = kind {
        layout.push(vec![id]);
        fields.push(vec![arrow_schema::Field::new(
            "exists",
            arrow_schema::DataType::Boolean,
            false,
        )]);
    }
    Ok(join_type)
}

/// The distinct rows of `input`, over every column.
fn distinct(input: Planned, id: OperatorId) -> Planned {
    let keys: Vec<usize> = (0..input.layout.len()).collect();
    let (schema, layout) = (Arc::clone(&input.schema), input.layout.clone());
    input.wrap(
        |input| {
            PhysNode::StreamDistinct(StreamDistinctPlan {
                input,
                operator_id: id,
                keys,
                args: Vec::new(),
            })
        },
        schema,
        layout,
        ("StreamDistinct", String::new()),
    )
}

/// What a relation this version does not plan is called in the error.
fn relation(node: &PlanNode) -> &'static str {
    match node {
        PlanNode::Union { .. } => "UNION",
        PlanNode::Generate { .. } => "a generator",
        PlanNode::Expand { .. } => "a grouping-set expansion",
        PlanNode::ReplicateRows { .. } => "INTERSECT ALL or EXCEPT ALL",
        PlanNode::ColumnNames { .. } => "a column rename",
        PlanNode::Window { .. } => "a window",
        _ => "this relation",
    }
}

fn column(c: BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(c))))
}

/// Renames the first node called `from` on the way down from `node`.
fn rename(mut node: &mut ExplainNode, from: &str, to: &str) {
    while node.name != from {
        let Some(child) = node.children.first_mut() else {
            return;
        };
        node = child;
    }
    to.clone_into(&mut node.name);
}

/// A relation without a table: its leaf of the batch plan.
fn constant(of: &LogicalPlan) -> Result<Planned> {
    let mut planned = match &of.node {
        PlanNode::OneRowRelation => one_row(),
        PlanNode::Range {
            start,
            end,
            step,
            num_slices,
            output,
        } => range_node(*start, *end, *step, *num_slices, output),
        other => {
            return Err(unsupported(&format!(
                "{} in an incremental refresh",
                relation(other)
            )));
        }
    };
    forget_places(&mut planned);
    Ok(planned)
}

/// `input` as one partition in no order: an operator's input is moved by its key before it, and comes unsorted.
fn unplaced(mut input: Planned) -> Planned {
    input.placement = Placement::Single;
    input.ordering.clear();
    input
}

/// Changes have no order, their places are the exchanges', and no runtime filter may reach what is below a state.
fn forget_places(planned: &mut Planned) {
    planned.sites.clear();
    planned.placement = Placement::Unknown;
    planned.ordering.clear();
}

/// The planned window over its sort as the stream operator `id`, which sorts a partition itself.
fn stream_window(mut planned: Planned, id: OperatorId) -> Result<Planned> {
    let PhysNode::Window { input, window } = planned.node else {
        return Err(internal("a planned window is no window"));
    };
    let PhysNode::Sort { input, .. } = *input else {
        return Err(internal("a planned window has no sort"));
    };
    if window.functions.iter().any(|f| {
        matches!(&f.function, WindowFunction::Aggregate(call)
            if matches!(call.function, AggregateFunction::Udf(_)))
    }) {
        return Err(unsupported(
            "a window over an aggregate UDF in an incremental refresh",
        ));
    }
    let partition_by = (window.partition_by.iter())
        .map(|&column| {
            // The input's columns are the first of the window's.
            let field = planned.schema.fields().get(column);
            let field =
                field.ok_or_else(|| internal("a window partitions by a column it lacks"))?;
            Ok(StreamDedupKey {
                column,
                field: None,
                data_type: krishiv_types::DataType::from_arrow_field(field)?,
            })
        })
        .collect::<Result<_>>()?;
    planned.node = PhysNode::StreamWindow(StreamWindowPlan {
        operator_id: id,
        input,
        partition_by,
        order_by: window.order_by,
        functions: window.functions,
        retracts: true,
        time: None,
        output: StreamWindowOutput::Changelog,
    });
    rename(&mut planned.explain, "Window", "StreamWindow");
    if let [sort] = &mut planned.explain.children[..]
        && sort.name == "Sort"
    {
        planned.explain.children = std::mem::take(&mut sort.children);
    }
    forget_places(&mut planned);
    Ok(planned)
}

/// `column <op> than`.
fn compare(op: Builtin, column: &BoundColumn, than: i64) -> Expr {
    let column = Expr::new(ExprNode::Resolved(ResolvedExpr::Column(column.clone())));
    let than = Expr::new(ExprNode::Literal(Literal::Long(than)));
    Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(op),
            kind: FunctionKind::Scalar,
            args: vec![Arc::new(column), Arc::new(than)],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: krishiv_types::DataType::Boolean,
            nullable: false,
            deterministic: true,
        },
    )))
}

fn has_aggregate_call(e: &Expr) -> bool {
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
        && f.kind == FunctionKind::Aggregate
    {
        return true;
    }
    let mut found = false;
    e.for_each_child(&mut |c| found |= has_aggregate_call(c));
    found
}

/// Refuses a node with an expression no operator of a refresh evaluates.
fn refuse_expressions(node: &LogicalPlan) -> Result<()> {
    let mut refused = Ok(());
    node.for_each_expr(&mut |e| {
        if refused.is_ok() {
            refused = refuse_expression(e);
        }
    });
    refused
}

fn refuse_expression(e: &Expr) -> Result<()> {
    let what = if has_python_udf(e) || has_python_aggregate_udf(e) {
        "a Python function"
    } else if has_subquery(e) {
        "a subquery"
    } else if contains_finalize_state(e) {
        "a merged aggregate state"
    } else {
        return Ok(());
    };
    Err(unsupported(&format!("{what} in an incremental refresh")))
}
