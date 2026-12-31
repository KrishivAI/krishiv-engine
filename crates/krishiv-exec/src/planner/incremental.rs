// SPDX-License-Identifier: Apache-2.0
//! The physical plan of ΔQ, the change plan one incremental refresh runs (0.4 M1 design §2).
//!
//! [`plan_incremental`] walks the [`IvmPlan`] and gives each node its physical form: a source scan becomes a
//! [`PhysNode::StreamDeltaScan`], a linear node the filter or projection a batch plan has, and an operator with state
//! its stream node under the operator id [`IvmPlan::operator_ids`] gives it. The plan has no exchange: whoever runs
//! it cuts it at the operators with state and moves the rows by their keys.
//!
//! What this version does not plan is refused with `UNSUPPORTED_FEATURE`, and the refresh recomputes the view:
//! unions, generators and expansions, aggregates over DISTINCT arguments, windows, limits, as-of joins, joins without
//! an equality, recursion, constant relations and Python functions.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_optimizer::ivm::maintained_join_condition;
use krishiv_plan::ivm::reason::RecomputeCause;
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{
    AttrId, BoundColumn, Expr, ExprNode, FunctionKind, Grouping, JoinKind, LogicalPlan, PlanNode,
    ResolvedExpr, TableVersion, contains_finalize_state,
};

use super::PlanningContext;
use super::aggregate::replace;
use super::build::{Planned, Planner, column_of, has_subquery, internal, select, unsupported};
use super::eval::canonical_carrier;
use super::explain::ExplainNode;
use super::properties::Placement;
use super::python_udf::{has_python_aggregate_udf, has_python_udf};
use crate::error::Result;
use crate::join::JoinType;
use crate::physical::{
    DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, Residual, StreamAggregatePlan,
    StreamDeltaJoinPlan, StreamDeltaScanPlan, StreamDistinctPlan, StreamMatchJoinPlan,
};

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

impl Planner<'_> {
    /// The changes `node` gives. `last` is the operator id given last: ids are pre-order positions, as in
    /// [`IvmPlan::operator_ids`].
    fn delta(&mut self, node: &IvmPlan, last: &mut u32) -> Result<Planned> {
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
            IvmOp::DeltaScan { from, to } => self.delta_scan(node.of(), *from, *to),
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
            // Windows and grouped Python functions have no operator yet.
            IvmOp::RecomputeGroups(cause)
                if !matches!(
                    cause,
                    RecomputeCause::WindowPartition | RecomputeCause::GroupedMap
                ) =>
            {
                let child = self.delta_input(node, last)?;
                self.delta_aggregate(node.of(), child, |plan| {
                    PhysNode::StreamRecomputeGroups(StreamAggregatePlan {
                        operator_id: id,
                        ..plan
                    })
                })
            }
            IvmOp::DeltaJoin | IvmOp::DeltaMatchJoin => self.delta_join(node, id, last),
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
        if aggregate.distinct.contains(&true) {
            return Err(unsupported(
                "an aggregate over DISTINCT arguments in an incremental refresh",
            ));
        }
        aggregate.sorted_key = None;
        let stream = make(StreamAggregatePlan {
            input,
            operator_id: OperatorId(0),
            aggregate,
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
        let (name, node) = if matches!(node.op(), IvmOp::DeltaJoin) {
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
