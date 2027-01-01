// SPDX-License-Identifier: Apache-2.0
//! `GROUP BY` and aggregates.
//!
//! An `Aggregate` relation becomes three steps, as in Spark's physical
//! plan: a projection computing the grouping keys, the aggregates'
//! arguments and their filters, the hash aggregate (two of them for
//! `DISTINCT`), and a projection computing the output expressions from
//! the keys and the aggregates' results (`sum(a) / count(b)`, a key
//! under an alias). A call with a filter reads only the rows where its
//! mask column is true (Spark's `FILTER (WHERE ...)`); other aggregates
//! read all rows.
//!
//! A `PartialAggregate` is the hash aggregate alone, emitting states; a call
//! whose argument is a `StateInput` merges those states instead of reading
//! raw values (design P2-T167).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Schema};
use krishiv_common::error::LegacyErrorTemp3068;
use krishiv_functions::registry::{Lookup, builtins};
use krishiv_functions::signature::SparkProfile;
use krishiv_functions::sketch::count_min;
use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Grouping, Literal,
    LogicalPlan, NullOrdering, ResolvedExpr, ResolvedFunction, SortDirection,
};

use super::build::{Planned, Planner, column_of, internal, list, unsupported};
use super::properties::Distribution;
use super::session::SessionInput;
use crate::aggregate::{
    AggInput, AggregateExpr, AggregateFunction, AggregateOutput, BuiltValue, UdafCall, arity,
};
use crate::error::Result;
use crate::physical::{
    AggregatePlan, OperatorId, PhysNode, ProjectItemPlan, StreamAggregatePlan, StreamDedupTime,
    StreamSessionPlan, aggregate_node, aggregate_spec, merge_of,
};

/// The id of a stateful operator above `input` when it reads a stream, else
/// `None`: one above the greatest id below it, from 1 (0 is the serving-index
/// slot of an incremental view).
pub(super) fn next_stream_operator(input: &PhysNode) -> Option<OperatorId> {
    let mut greatest = 0;
    let mut streaming = false;
    let mut pending = vec![input];
    while let Some(node) = pending.pop() {
        match node {
            PhysNode::StreamSource(_) => streaming = true,
            PhysNode::StreamIncAggregate(a) => greatest = greatest.max(a.operator_id.0),
            PhysNode::StreamSessionAggregate(a) => greatest = greatest.max(a.operator_id.0),
            PhysNode::StreamDedup(d) => greatest = greatest.max(d.operator_id.0),
            _ => {}
        }
        pending.extend(node.children());
    }
    streaming.then(|| OperatorId(greatest + 1))
}

/// Whether `is` holds for `input` or a node below it.
fn below(input: &PhysNode, is: impl Fn(&PhysNode) -> bool) -> bool {
    let mut pending = vec![input];
    while let Some(node) = pending.pop() {
        if is(node) {
            return true;
        }
        pending.extend(node.children());
    }
    false
}

/// The event time among the grouping `keys` over the rows of `from`: the key whose column has a watermark, at its
/// position `columns` in `schema`.
fn event_time_key(
    from: &LogicalPlan,
    keys: &[Arc<Expr>],
    columns: &[usize],
    schema: &Schema,
) -> Result<Option<StreamDedupTime>> {
    let times = EventTimes::of(from);
    let mut timed = (keys.iter().zip(columns)).filter(|(key, _)| times.marks_expr(from, key));
    let Some((_, &column)) = timed.next() else {
        return Ok(None);
    };
    // One watermark cannot say which of them closes a group.
    if timed.next().is_some() {
        return Err(unsupported(
            "a streaming aggregate grouped by more than one event time column",
        ));
    }
    Ok(Some(StreamDedupTime {
        column,
        window: matches!(schema.field(column).data_type(), ArrowType::Struct(_)),
    }))
}

/// One aggregate call of the output expressions.
struct Call {
    /// Its text (redacted where it holds a secret): the name of its result.
    key: String,
    /// Its text with nothing redacted, which identifies equal calls (two calls
    /// differing only in an AES key are different calls). Never shown.
    ident: String,
    f: ResolvedFunction,
    /// The column of its result.
    id: AttrId,
}

impl Planner<'_> {
    pub(crate) fn aggregate(
        &mut self,
        input: Planned,
        grouping: &Grouping,
        outputs: &[Arc<Expr>],
        unsorted_map_keys_from: Option<usize>,
        logical: Option<(&LogicalPlan, &LogicalPlan)>,
        session: Option<&SessionInput>,
    ) -> Result<Planned> {
        let Grouping::GroupBy(keys) = grouping else {
            return Err(unsupported("ROLLUP, CUBE and GROUPING SETS"));
        };
        // Keys that other keys determine (ClickBench q36: `ip, ip - 1`) are
        // not hashed or exchanged: the output expressions compute them from
        // each group's key columns. Spark evaluates a grouping key on every
        // input row, so one that may raise is still computed on every row
        // below the aggregate, which reads all its input before its first
        // output row (`krishiv_optimizer::dependent_group_keys`).
        let dependent = krishiv_optimizer::dependent_group_keys(keys);
        let mut checks: Vec<Arc<Expr>> = Vec::new();
        let mut kept: Vec<Arc<Expr>> = Vec::with_capacity(keys.len());
        for (key, is_dependent) in keys.iter().zip(dependent) {
            if !is_dependent {
                kept.push(Arc::clone(key));
            } else if !krishiv_plan::runs_on_any_row(key, self.env.ansi) {
                checks.push(Arc::clone(key));
            }
        }
        let keys = &kept;
        // The aggregate calls, once each.
        let mut calls: Vec<Call> = Vec::new();
        for e in outputs {
            self.calls(e, &mut calls)?;
        }
        // Which key is the session, whose value is known only once the operator has merged the rows' windows.
        let session = match session {
            Some(s) => {
                let at = s.key(keys)?;
                let reads = |c: &Call| (c.f.args.iter().chain(&c.f.filter)).any(|e| s.read_by(e));
                if calls.iter().any(reads) {
                    return Err(unsupported(
                        "an aggregate function over the session window of a streaming query",
                    ));
                }
                if keys.len() < 2 {
                    return Err(LegacyErrorTemp3068 {}.into());
                }
                Some((s, at))
            }
            None => None,
        };
        // Step 1: keys, then each call's arguments, then each call's
        // filter (a boolean mask column when the call filters).
        let mut wanted: Vec<Arc<Expr>> = keys.clone();
        let mut arg_at = Vec::with_capacity(calls.len());
        let mut lowered = Vec::with_capacity(calls.len());
        for c in &calls {
            check_constants(&c.f)?;
            let l = lower(&c.f)
                .ok_or_else(|| unsupported(&format!("the aggregate function {}", c.f.id.name())))?;
            let args = state_input(&c.f).map_or(l.args, |(columns, _)| columns.to_vec());
            arg_at.push(wanted.len()..wanted.len() + args.len());
            wanted.extend(args);
            lowered.push(l.function);
        }
        let mut mask_at = Vec::with_capacity(calls.len());
        for c in &calls {
            mask_at.push(c.f.filter.as_ref().map(|f| {
                let at = wanted.len();
                wanted.push(Arc::clone(f));
                at
            }));
        }
        // Computed and not read: they raise where the per-row key would.
        wanted.extend(checks);
        // Python UDFs in keys and arguments run below (Spark's
        // `ExtractGroupingPythonUDFFromAggregate`).
        let (input, wanted) = self.extract_python(input, &wanted)?;
        let (input, columns) = self.with_columns(input, &wanted)?;
        let k = keys.len();
        let mut aggregates = Vec::with_capacity(calls.len());
        let mut distinct = Vec::with_capacity(calls.len());
        for (((c, at), function), mask) in calls.iter().zip(&arg_at).zip(lowered).zip(mask_at) {
            let args: Vec<usize> = columns[at.clone()].to_vec();
            let mask = mask.map(|m| columns[m]);
            let want = c.f.data_type.to_arrow();
            let agg = match state_input(&c.f) {
                Some(_) if matches!(function, AggregateFunction::Udf(_)) => {
                    return Err(unsupported("merging the states of an aggregate UDF"));
                }
                Some((_, raw_type)) if mask.is_none() => {
                    merging_expr(function, args, raw_type, &input.schema, c.key.clone())?
                }
                Some(_) => return Err(internal("a filter on a call merging states")),
                // A UDF call carries its whole Spark result type.
                None if matches!(function, AggregateFunction::Udf(_)) => udaf_state(
                    aggregate_expr(function, args, mask, &input.schema, c.key.clone())?,
                    self.env.udfs.as_ref(),
                )?,
                None => aggregate_expr(function, args, mask, &input.schema, c.key.clone())?
                    .with_array_result(&want),
            };
            if agg.result_type()? != want {
                return Err(internal(&format!(
                    "{} computes {} where the analyzer typed {want}",
                    c.key,
                    agg.result_type()?
                )));
            }
            aggregates.push(agg);
            distinct.push(c.f.distinct);
        }
        // Equal keys must meet in one partition; without keys, every row.
        let key_attrs: Vec<AttrId> = columns[..k]
            .iter()
            .map(|c| input.column_attr(*c))
            .collect::<Result<_>>()?;
        let required = if k == 0 {
            Distribution::Single
        } else {
            Distribution::Clustered(&key_attrs)
        };
        let mut detail = format!(
            "keys={}, functions=[{}]",
            list(keys),
            calls
                .iter()
                .map(|c| c.key.clone())
                .collect::<Vec<_>>()
                .join(", ")
        );
        // The logical aggregate's boundary (the distinct rewrite's first
        // aggregate before 4.3): keys map onto `columns[..k]` in order.
        let single = AggregatePlan {
            unsorted_map_keys_from,
            group_by: columns[..k].to_vec(),
            aggregates,
            distinct,
            output: AggregateOutput::Final,
            unique_keys: false,
            sorted_key: None,
        };
        // Sort aggregation (design `P3-sortagg-morsel-runs.md` §1): a
        // candidate only; the scan proves its key ranges at run time.
        // A streaming aggregate has none: it reads no file ranges.
        let stream_id = next_stream_operator(&input.node);
        let sorted_key = match stream_id {
            Some(_) => None,
            None => self.sorted_runs_candidate(&input, &single),
        };
        // The mark goes on the final aggregate only: when the two phases are
        // fused, that is the breaker whose `sorted_*` metrics say whether the
        // scan proved its ranges (unfused, the partial's sink prints them;
        // a partial phase ignores the key, §5).
        let partial_detail = detail.clone();
        if sorted_key.is_some() {
            detail.push_str(&format!(", sorted runs candidate: {}", list(&keys[..1])));
        }
        // What the aggregation holds, all its phases together.
        let memory = match logical {
            // A stream has no row count to estimate from.
            Some((node, from)) if stream_id.is_none() => {
                Some(self.aggregate_memory(node, from, &input, &single)?)
            }
            _ => None,
        };
        // Phases where rows must move (design P2-T174 §2.1): each task's
        // partial states cross the exchange instead of its rows.
        // Instantiation fuses the phases back into one aggregation on one
        // worker.
        let (input, plan) = if stream_id.is_some() {
            // One stateful operator: its state is the partial states, and its
            // rows reach the task owning their key group, not a partition.
            if single.distinct.iter().any(|d| *d) {
                return Err(unsupported("a DISTINCT aggregate of a streaming query"));
            }
            // The analyzer writes a session window as window functions over the sorted rows: right for all rows at
            // once, wrong for one batch of a stream.
            if below(&input.node, |n| matches!(n, PhysNode::Window { .. })) {
                return Err(unsupported(
                    "a session window or window function below an aggregate in a streaming query",
                ));
            }
            (input, single)
        } else if input.placement.satisfies(required) {
            (
                input,
                AggregatePlan {
                    sorted_key,
                    ..single
                },
            )
        } else if !single.distinct.iter().any(|d| *d) {
            // The partial carries the candidate: `fused_aggregate` copies it
            // into the one breaker; a partial run alone ignores it (§5).
            let partial = AggregatePlan {
                output: AggregateOutput::Partial,
                sorted_key,
                ..single
            };
            let plan = crate::physical::final_of(&partial)?;
            let partial =
                self.partial_node(input, partial, "PartialHashAggregate", &partial_detail)?;
            (self.require(partial, required)?, plan)
        } else if let Some([first, merge, last]) =
            crate::physical::distinct_phases(&single, single.unsorted_map_keys_from.is_some())
        {
            // Spark's plan for a distinct aggregate: the partial phase groups
            // by the keys and the distinct arguments, the exchange hashes the
            // keys, and after it a partial merge removes the pairs several
            // tasks sent before the final phase aggregates each distinct value
            // once.
            let darg_names: Vec<String> = first.group_by[k..]
                .iter()
                .map(|c| input.schema.field(*c).name().clone())
                .collect();
            let detail = format!(
                "keys={}, distinct=[{}], functions=[{}]",
                list(keys),
                darg_names.join(", "),
                calls
                    .iter()
                    .filter(|c| !c.f.distinct)
                    .map(|c| c.key.clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let first = self.partial_node(input, first, "PartialHashAggregate", &detail)?;
            let moved = self.require(first, required)?;
            let merged = self.partial_node(moved, merge, "PartialMergeHashAggregate", &detail)?;
            (merged, last)
        } else {
            (self.require(input, required)?, single)
        };
        // Validates the aggregate (over an input that is never run) and
        // gives its schema.
        let spec = aggregate_spec(&input.schema, &plan, &self.env, None);
        let schema = spec.output_schema()?;
        // Validated as the worker builds it by default (the planner has no
        // session config; the worker reads it at instantiation).
        aggregate_node(
            Arc::new(crate::physical::Unbuilt),
            spec,
            &plan.distinct,
            crate::aggregate::distinct_count_at_merge(None),
            plan.unsorted_map_keys_from.is_some(),
        )?;
        let time = match (stream_id, logical) {
            (Some(_), Some((_, from))) => {
                event_time_key(from, keys, &plan.group_by, &input.schema)?
            }
            _ => None,
        };
        let mut layout: Vec<AttrId> = plan.group_by.iter().map(|c| input.layout[*c]).collect();
        layout.extend(calls.iter().map(|c| c.id));
        // Grouping keys keep their attributes: a filter on one drops whole
        // groups, which the producer above would drop anyway.
        let sites = super::runtime_filter::kept(&input.sites, &layout[..k]);
        let placement = input.placement.clone().restrict(&layout);
        let child = Box::new(input.node);
        let (name, node) = match stream_id {
            Some(operator_id) if let Some((_, at)) = session => {
                let column = plan.group_by[at];
                if time.is_some_and(|t| t.column != column) {
                    return Err(unsupported(
                        "a streaming aggregate grouped by more than one event time column",
                    ));
                }
                (
                    "StreamSessionAggregate",
                    PhysNode::StreamSessionAggregate(StreamSessionPlan {
                        input: child,
                        operator_id,
                        aggregate: plan,
                        session: column,
                        watermark: time.is_some(),
                    }),
                )
            }
            Some(operator_id) => (
                "StreamIncAggregate",
                PhysNode::StreamIncAggregate(StreamAggregatePlan {
                    input: child,
                    operator_id,
                    aggregate: plan,
                    time,
                }),
            ),
            None => (
                "HashAggregate",
                PhysNode::Aggregate {
                    input: child,
                    aggregate: plan,
                },
            ),
        };
        let mut agg = Planned {
            ordering: Vec::new(),
            node,
            schema,
            layout,
            explain: super::explain::ExplainNode::new(name, detail, vec![input.explain])
                .with_facts(super::NodeFacts {
                    memory,
                    ..Default::default()
                }),
            sites,
            placement,
        };
        // The filters on the session, which its rows alone do not answer.
        if let Some((s, at)) = session {
            let field = agg.schema.field(at);
            let column = BoundColumn {
                id: agg.layout[at],
                name: field.name().clone(),
                data_type: krishiv_types::DataType::from_arrow(field.data_type())?,
                nullable: field.is_nullable(),
            };
            for filter in s.above(&column, &agg.layout)? {
                agg = self.filter(agg, &filter)?;
            }
        }
        // Step 3: the output expressions over keys and results.
        let mut key_ids: HashMap<String, BoundColumn> = HashMap::new();
        for (i, e) in keys.iter().enumerate() {
            if column_of(e).is_none() {
                let field = agg.schema.field(i);
                let data_type = krishiv_types::DataType::from_arrow(field.data_type())?;
                key_ids.insert(
                    krishiv_plan::identity_string(e),
                    BoundColumn {
                        id: agg.layout[i],
                        name: e.to_string(),
                        data_type,
                        nullable: field.is_nullable(),
                    },
                );
            }
        }
        let call_ids: HashMap<&str, BoundColumn> = calls
            .iter()
            .map(|c| {
                (
                    c.ident.as_str(),
                    BoundColumn {
                        id: c.id,
                        name: c.key.clone(),
                        data_type: c.f.data_type.clone(),
                        nullable: c.f.nullable,
                    },
                )
            })
            .collect();
        let rewritten = outputs
            .iter()
            .map(|e| replace(e, &key_ids, &call_ids))
            .collect::<Result<Vec<_>>>()?;
        // Python UDFs over keys and results run above the aggregate.
        let (agg, rewritten) = self.extract_python(agg, &rewritten)?;
        self.project(agg, &rewritten)
    }

    /// The input column of `plan`'s one grouping key when the aggregate may
    /// run sorted (design `P3-sortagg-morsel-runs.md` §1): no distinct call,
    /// an `Int8..Int64` key that is a plain column of a scan reached through
    /// filters and column-only projections, no `count_min_sketch` (its copies
    /// are reserved on the hash path only), `krishiv.exec.agg.sortedRuns` on
    /// and `krishiv.deterministicOrder` off.
    fn sorted_runs_candidate(&self, input: &Planned, plan: &AggregatePlan) -> Option<usize> {
        use krishiv_common::config::{ConfigValue, DETERMINISTIC_ORDER, EXEC_AGG_SORTED_RUNS};
        let flag = |entry| self.cx.config.get(entry).and_then(ConfigValue::as_bool);
        if flag(&EXEC_AGG_SORTED_RUNS) != Some(true) || flag(&DETERMINISTIC_ORDER) == Some(true) {
            return None;
        }
        let [key] = plan.group_by[..] else {
            return None;
        };
        if plan.distinct.iter().any(|d| *d)
            || crate::aggregate::copies_large_groups(&plan.aggregates)
        {
            return None;
        }
        let integer = matches!(
            input.schema.field(key).data_type(),
            arrow_schema::DataType::Int8
                | arrow_schema::DataType::Int16
                | arrow_schema::DataType::Int32
                | arrow_schema::DataType::Int64
        );
        (integer && scan_column(&input.node, key)).then_some(key)
    }

    /// The partial phase `plan` of an aggregation over `input`: its keys keep
    /// their attributes, each state column gets a fresh one.
    fn partial_node(
        &mut self,
        input: Planned,
        plan: AggregatePlan,
        name: &str,
        detail: &str,
    ) -> Result<Planned> {
        let spec = aggregate_spec(&input.schema, &plan, &self.env, None);
        let schema = spec.output_schema()?;
        // Validated as the worker builds it by default (the planner has no
        // session config; the worker reads it at instantiation).
        aggregate_node(
            Arc::new(crate::physical::Unbuilt),
            spec,
            &plan.distinct,
            crate::aggregate::distinct_count_at_merge(None),
            plan.unsorted_map_keys_from.is_some(),
        )?;
        let k = plan.group_by.len();
        let mut layout: Vec<AttrId> = plan.group_by.iter().map(|c| input.layout[*c]).collect();
        for _ in k..schema.fields().len() {
            layout.push(self.fresh_id());
        }
        let sites = super::runtime_filter::kept(&input.sites, &layout[..k]);
        let placement = input.placement.clone().restrict(&layout);
        Ok(Planned {
            ordering: Vec::new(),
            node: PhysNode::Aggregate {
                input: Box::new(input.node),
                aggregate: plan,
            },
            schema,
            layout,
            explain: super::explain::ExplainNode::new(name, detail, vec![input.explain]),
            sites,
            placement,
        })
    }

    /// The partial phase of an aggregation: the keys, which keep their
    /// attributes, then `states`. Unmerged, it needs no distribution: a later
    /// aggregate merges what each task's rows left. `merged` (design F-C2b),
    /// it has one row per key over the whole input: one aggregation where the
    /// input's placement already clusters the keys, else the partial phase,
    /// an exchange on the keys and a merge phase ([`merge_of`]); the plan
    /// emitting the merged rows carries
    /// [`unique_keys`](crate::physical::AggregatePlan::unique_keys).
    pub(crate) fn partial_aggregate(
        &mut self,
        input: Planned,
        keys: &[Arc<Expr>],
        calls: &[Arc<Expr>],
        states: &[BoundColumn],
        merged: bool,
    ) -> Result<Planned> {
        if keys.iter().any(|k| column_of(k).is_none()) {
            return Err(internal("a partial aggregate key that is not a column"));
        }
        let mut wanted: Vec<Arc<Expr>> = keys.to_vec();
        let mut arg_at = Vec::with_capacity(calls.len());
        let mut functions = Vec::with_capacity(calls.len());
        let mut names = Vec::with_capacity(calls.len());
        for e in calls {
            let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
                return Err(internal(&format!("{e} is not a partial aggregate call")));
            };
            if f.kind != FunctionKind::Aggregate || f.distinct || f.filter.is_some() {
                return Err(internal(&format!("{e} cannot run as a partial aggregate")));
            }
            check_constants(f)?;
            let l = lower(f)
                .ok_or_else(|| unsupported(&format!("the aggregate function {}", f.id.name())))?;
            if matches!(l.function, AggregateFunction::Udf(_)) {
                return Err(unsupported("a partial aggregate of an aggregate UDF"));
            }
            // A call over `StateInput` merges a previous partial's states and
            // emits them again (the partial merge of `distinct_phases`; a
            // rollup level computed from its parent, `rollup_chain`).
            let merge = state_input(f);
            let args = merge.map_or(l.args, |(columns, _)| columns.to_vec());
            arg_at.push(wanted.len()..wanted.len() + args.len());
            wanted.extend(args);
            functions.push((l.function, merge.map(|(_, raw)| raw.clone())));
            names.push(e.to_string());
        }
        let (input, columns) = self.with_columns(input, &wanted)?;
        let k = keys.len();
        let mut aggregates = Vec::with_capacity(calls.len());
        for (((function, raw), at), name) in functions.into_iter().zip(arg_at).zip(&names) {
            let args = columns[at].to_vec();
            aggregates.push(match raw {
                Some(raw) => merging_expr(function, args, &raw, &input.schema, name.clone())?,
                None => aggregate_expr(function, args, None, &input.schema, name.clone())?,
            });
        }
        let key_attrs: Vec<AttrId> = columns[..k]
            .iter()
            .map(|c| input.column_attr(*c))
            .collect::<Result<_>>()?;
        let clustered = if k == 0 {
            Distribution::Single
        } else {
            Distribution::Clustered(&key_attrs)
        };
        // Merged over input already clustered on the keys: rows equal on
        // every key are in one partition, so one breaker's finalize merges
        // them.
        let single_phase = merged && input.placement.satisfies(clustered);
        let plan = AggregatePlan {
            unsorted_map_keys_from: None,
            group_by: columns[..k].to_vec(),
            distinct: vec![false; aggregates.len()],
            aggregates,
            output: AggregateOutput::Partial,
            unique_keys: single_phase,
            sorted_key: None,
        };
        let spec = aggregate_spec(&input.schema, &plan, &self.env, None);
        let schema = spec.output_schema()?;
        // Validated as the worker builds it by default (the planner has no
        // session config; the worker reads it at instantiation).
        aggregate_node(
            Arc::new(crate::physical::Unbuilt),
            spec,
            &plan.distinct,
            crate::aggregate::distinct_count_at_merge(None),
            plan.unsorted_map_keys_from.is_some(),
        )?;
        // The optimizer typed the states without the executor's help.
        let produced = schema.fields().iter().skip(k).map(|f| f.data_type());
        let declared = states.iter().map(|c| c.data_type.to_arrow());
        if produced.len() != states.len() || !produced.eq(declared.collect::<Vec<_>>().iter()) {
            return Err(internal(&format!(
                "partial states {:?} where the plan declares {states:?}",
                schema.fields()
            )));
        }
        let detail = format!("keys={}, functions=[{}]", list(keys), names.join(", "));
        if merged && !single_phase {
            let merge = merge_of(&plan)?;
            let partial = self.partial_node(input, plan, "PartialHashAggregate", &detail)?;
            let moved = self.require(partial, clustered)?;
            let mut out = self.partial_node(moved, merge, "PartialMergeHashAggregate", &detail)?;
            // The merge phase's states are the plan's declared columns.
            out.layout.truncate(k);
            out.layout.extend(states.iter().map(|c| c.id));
            out.placement = out.placement.restrict(&out.layout);
            return Ok(out);
        }
        let mut layout: Vec<AttrId> = columns[..k].iter().map(|c| input.layout[*c]).collect();
        layout.extend(states.iter().map(|c| c.id));
        let sites = super::runtime_filter::kept(&input.sites, &layout[..k]);
        let placement = input.placement.clone().restrict(&layout);
        Ok(Planned {
            ordering: Vec::new(),
            node: PhysNode::Aggregate {
                input: Box::new(input.node),
                aggregate: plan,
            },
            schema,
            layout,
            explain: super::explain::ExplainNode::new(
                "PartialHashAggregate",
                detail,
                vec![input.explain],
            ),
            sites,
            placement,
        })
    }

    fn calls(&mut self, e: &Expr, out: &mut Vec<Call>) -> Result<()> {
        if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
            && f.kind == FunctionKind::Aggregate
        {
            let key = e.to_string();
            let ident = krishiv_plan::identity_string(e);
            if !out.iter().any(|c| c.ident == ident) {
                if !matches!(f.id, FunctionId::Registry { .. } | FunctionId::Udf { .. }) {
                    return Err(unsupported(&format!("the aggregate {key}")));
                }
                let id = self.fresh_id();
                out.push(Call {
                    key,
                    ident,
                    f: f.clone(),
                    id,
                });
            }
            return Ok(());
        }
        let mut result = Ok(());
        e.for_each_child(&mut |c| {
            if result.is_ok() {
                result = self.calls(c, out);
            }
        });
        result
    }
}

/// Whether column `column` of `node` is a top-level column of a scan, reached
/// through `Filter`s and column-only `Project` items alone (the allow list of
/// design `P3-sortagg-morsel-runs.md` §1: nothing that holds rows across
/// batches, no fan-in).
fn scan_column(node: &PhysNode, column: usize) -> bool {
    match node {
        // Only Parquet declares row-group statistics (§1): a file read of
        // another format is no candidate. A table by name is resolved at
        // run time, whose `sorted_bounds` then says why it is off.
        PhysNode::Scan(scan) => {
            let other_format = matches!(
                &scan.scan.source,
                krishiv_plan::ReadSource::Files { format, .. } if !format.eq_ignore_ascii_case("parquet")
            );
            !other_format
                && scan.decided.is_none()
                && scan.projection.get(column).is_some_and(|p| p.0.len() == 1)
        }
        PhysNode::Filter { input, .. } => scan_column(input, column),
        PhysNode::Project { input, items, .. } => match items.get(column) {
            Some(ProjectItemPlan::Column { index, .. }) => scan_column(input, *index),
            _ => false,
        },
        _ => false,
    }
}

/// `e` with aggregate calls and computed grouping keys replaced by the
/// columns holding them.
pub(super) fn replace(
    e: &Arc<Expr>,
    keys: &HashMap<String, BoundColumn>,
    calls: &HashMap<&str, BoundColumn>,
) -> Result<Arc<Expr>> {
    Arc::clone(e).transform_down(&mut |x: Arc<Expr>| {
        if matches!(x.node, ExprNode::Resolved(ResolvedExpr::Alias { .. })) {
            return Ok::<_, krishiv_common::error::KrishivError>(x);
        }
        let text = krishiv_plan::identity_string(&x);
        let found = calls.get(text.as_str()).or_else(|| keys.get(&text));
        Ok(match found {
            Some(c) => Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                c.clone(),
            )))),
            None => x,
        })
    })
}

/// An aggregate call as the executor runs it: the function and the
/// argument expressions it reads (`first(x, flag)` reads `x`; `count(1)`
/// reads none). The one place that maps registry functions to executor
/// ones, for aggregates and window aggregates alike. Some aggregates are
/// defined by another, whose accumulator they reuse (the output keeps their
/// own name): `count_if(c)` is `count(nullif(c, false))`, `bool_and` and
/// `every` are `min`, `bool_or`, `some` and `any` are `max` (the registry
/// types their argument as `boolean`).
pub(super) struct Lowered {
    pub(super) function: AggregateFunction,
    pub(super) args: Vec<Arc<Expr>>,
}

/// The `lgConfigK` literal of an `hll_sketch_agg` call: its value, `0` for a NULL (Spark reads `null` as an
/// `Int` 0), `None` for anything that is not a constant.
fn integer_literal(e: &Arc<Expr>) -> Option<i64> {
    match &e.node {
        ExprNode::Literal(Literal::Integer(v)) => Some(i64::from(*v)),
        ExprNode::Literal(Literal::Null(_)) => Some(0),
        _ => None,
    }
}

/// The constants of the HLL aggregates, checked as Spark checks them when it builds the first buffer:
/// `HLL_K_MUST_BE_CONSTANT` for an `lgConfigK` that is not a literal, `HLL_INVALID_LG_K` for one outside
/// `4..=21` (a NULL is 0).
pub(super) fn check_constants(f: &ResolvedFunction) -> Result<()> {
    if f.id.name() == "hll_sketch_agg"
        && let Some(k) = f.args.get(1)
    {
        let Some(v) = integer_literal(k) else {
            return Err(krishiv_common::error::HllKMustBeConstant {
                function: "`hll_sketch_agg`".to_owned(),
            }
            .into());
        };
        krishiv_functions::sketch::hll::check_lg_k(i32::try_from(v).unwrap_or(i32::MAX))?;
    }
    // Theta: `THETA_LG_NOM_ENTRIES_MUST_BE_CONSTANT` for a size that is not a literal, `SKETCH_INVALID_LG_NOM_ENTRIES`
    // for one outside `4..=26` (a NULL is 0), named after the aggregate.
    // Built-ins only: a native aggregate UDF may carry the same name.
    if matches!(f.id, FunctionId::Registry { .. })
        && matches!(f.id.name(), "theta_sketch_agg" | "theta_union_agg")
        && let Some(k) = f.args.get(1)
    {
        let name = f.id.name();
        let Some(v) = integer_literal(k) else {
            return Err(krishiv_common::error::ThetaLgNomEntriesMustBeConstant {
                function: format!("`{name}`"),
            }
            .into());
        };
        krishiv_functions::sketch::theta::check_lg_nom(i32::try_from(v).unwrap_or(i32::MAX), name)?;
    }
    if matches!(f.id, FunctionId::Registry { .. })
        && matches!(f.id.name(), "approx_top_k" | "approx_top_k_accumulate")
    {
        top_k_sizes(f)?;
    }
    if matches!(f.id, FunctionId::Registry { .. })
        && f.id.name() == "count_min_sketch"
        && let (Some(eps), Some(confidence)) = (
            f.args.get(1).and_then(|a| double_literal(a)),
            f.args.get(2).and_then(|a| double_literal(a)),
        )
        && count_min::serialized_len(count_min::depth(confidence), count_min::width(eps)).is_none()
    {
        return Err(crate::aggregate::unsupported(
            "a count_min_sketch of more than 2 GiB (eps is too small)".to_owned(),
        ));
    }
    Ok(())
}

/// An `INT` literal: `Some(Some(v))`, `Some(None)` for a NULL, `None` for anything else.
fn int_or_null(e: &Expr) -> Option<Option<i32>> {
    match &e.node {
        ExprNode::Literal(Literal::Integer(v)) => Some(Some(*v)),
        ExprNode::Literal(Literal::Null(_)) => Some(None),
        // The implicit cast of a `BIGINT` size: NULL when it overflows outside ANSI ([`size_cast_overflow`] raises
        // the ANSI overflow first).
        ExprNode::Cast {
            expr,
            to: krishiv_types::DataType::Integer,
            ..
        } => match &expr.node {
            ExprNode::Literal(Literal::Long(v)) => Some(i32::try_from(*v).ok()),
            _ => None,
        },
        _ => None,
    }
}

/// `CAST_OVERFLOW` of a size argument that is an ANSI cast of a `BIGINT` literal past `INT` (Spark raises it when
/// it evaluates the size).
fn size_cast_overflow(e: &Expr) -> Result<()> {
    if let ExprNode::Cast {
        expr,
        to: krishiv_types::DataType::Integer,
        mode: krishiv_plan::CastMode::Ansi | krishiv_plan::CastMode::Default,
    } = &e.node
        && let ExprNode::Literal(Literal::Long(v)) = &expr.node
        && i32::try_from(*v).is_err()
    {
        return Err(krishiv_common::error::CastOverflow {
            value: format!("{v}L"),
            source_type: "\"BIGINT\"".to_owned(),
            target_type: "\"INT\"".to_owned(),
        }
        .into());
    }
    Ok(())
}

/// The `k` (`approx_top_k` only) and `maxItemsTracked` of an `approx_top_k` or `approx_top_k_accumulate` call (the
/// analyzer wrote the omitted ones), checked as Spark checks them when it builds the first buffer: `checkK`
/// (`APPROX_TOP_K_NULL_ARG`, `APPROX_TOP_K_NON_POSITIVE_ARG`), then `checkMaxItemsTracked` (`APPROX_TOP_K_NULL_ARG`,
/// `..._EXCEEDS_LIMIT`, `APPROX_TOP_K_NON_POSITIVE_ARG`, `..._LESS_THAN_K`). `Ok(None)` for a size that is not a
/// literal (the analyzer refused it).
fn top_k_sizes(f: &ResolvedFunction) -> Result<Option<(Option<i32>, i32)>> {
    use krishiv_functions::registry::approx_top_k::{check_max_items_tracked, non_positive};
    let null = |arg: &str| -> krishiv_common::error::KrishivError {
        krishiv_common::error::ApproxTopKNullArg {
            arg_name: format!("`{arg}`"),
        }
        .into()
    };
    let agg = f.id.name() == "approx_top_k";
    for size in f.args.iter().skip(1) {
        size_cast_overflow(size)?;
    }
    let k = if agg {
        let Some(k) = f.args.get(1).and_then(|e| int_or_null(e)) else {
            return Ok(None);
        };
        let k = k.ok_or_else(|| null("k"))?;
        if k <= 0 {
            return Err(non_positive("k", i64::from(k)));
        }
        Some(k)
    } else {
        None
    };
    let Some(max) = f
        .args
        .get(if agg { 2 } else { 1 })
        .and_then(|e| int_or_null(e))
    else {
        return Ok(None);
    };
    let max = max.ok_or_else(|| null("maxItemsTracked"))?;
    check_max_items_tracked(i64::from(max))?;
    if let Some(k) = k
        && max < k
    {
        return Err(krishiv_common::error::ApproxTopKMaxItemsTrackedLessThanK {
            max_items_tracked: max.to_string(),
            k: k.to_string(),
        }
        .into());
    }
    Ok(Some((k, max)))
}

/// The value of a `double` literal.
fn double_literal(e: &Expr) -> Option<f64> {
    match &e.node {
        ExprNode::Literal(krishiv_plan::Literal::Double(v)) => Some(*v),
        _ => None,
    }
}

/// The element type of a KLL aggregate's name.
fn kll_type(name: &str) -> Option<krishiv_functions::sketch::kll::KllType> {
    use krishiv_functions::sketch::kll::KllType;
    match name.rsplit('_').next()? {
        "bigint" => Some(KllType::Bigint),
        "float" => Some(KllType::Float),
        "double" => Some(KllType::Double),
        _ => None,
    }
}

/// The folded `k` of a KLL aggregate call: `Some(Some(k))` given, `Some(None)` omitted; `None` when it is not a
/// literal in `8..=65535` (the analyzer checked it).
fn kll_k(f: &ResolvedFunction) -> Option<Option<u16>> {
    match f.args.get(1) {
        None => Some(None),
        Some(e) => u16::try_from(integer_literal(e)?).ok().map(Some),
    }
}

/// The `lgNomEntries` and mode of a Tuple aggregate call (the analyzer checked them): `lg_at` and `mode_at` are their
/// argument positions; an omitted one takes Spark's default (12, `sum`). `None` when one is not a literal.
fn tuple_constants(
    f: &ResolvedFunction,
    lg_at: Option<usize>,
    mode_at: usize,
) -> Option<(u8, krishiv_functions::sketch::tuple::Mode)> {
    use krishiv_functions::sketch::tuple::Mode;
    let lg = match lg_at.and_then(|i| f.args.get(i)) {
        None => 12,
        Some(e) => u8::try_from(integer_literal(e)?).ok()?,
    };
    let mode = match f.args.get(mode_at) {
        None => Mode::Sum,
        Some(e) => match &e.node {
            ExprNode::Literal(Literal::String(m)) => Mode::parse(m, f.id.name()).ok()?,
            _ => return None,
        },
    };
    Some((lg, mode))
}

/// `None` for a function the executor does not run as an aggregate.
pub(super) fn lower(f: &ResolvedFunction) -> Option<Lowered> {
    // Before the names: a UDF may be called as a built-in is (`count`).
    // Its argument columns and state are filled by `aggregate_expr` and
    // `udaf_state`.
    if let FunctionId::Udf { name, version } = &f.id {
        let call = UdafCall {
            name: name.clone(),
            version: *version,
            args: Vec::new(),
            arg_types: Vec::new(),
            result: f.data_type.clone(),
            nullable: f.nullable,
            state: Vec::new(),
        };
        return Some(Lowered {
            function: AggregateFunction::Udf(Box::new(call)),
            args: f.args.clone(),
        });
    }
    // `first(x, ignoreNulls)`: the analyzer checked the flag is a boolean
    // literal.
    let ignore_nulls = matches!(
        f.args.get(1).map(|a| &a.node),
        Some(ExprNode::Literal(krishiv_plan::Literal::Boolean(true)))
    );
    let value: Vec<Arc<Expr>> = f.args.iter().take(1).cloned().collect();
    let (function, args) = match f.id.name() {
        "count" => (
            AggregateFunction::Count,
            f.args
                .iter()
                .filter(|a| !non_null_literal(a))
                .cloned()
                .collect(),
        ),
        "count_if" => (
            AggregateFunction::Count,
            vec![null_if_false(f.args.first()?)?],
        ),
        "sum" => (AggregateFunction::Sum, f.args.clone()),
        "try_sum" if f.args.len() == 1 => (AggregateFunction::TrySum, f.args.clone()),
        "avg" | "mean" => (AggregateFunction::Avg, f.args.clone()),
        "try_avg" if f.args.len() == 1 => (AggregateFunction::TryAvg, f.args.clone()),
        // The collation rewrite adds the key of a collated value.
        "max" if f.args.len() == 2 => (AggregateFunction::MaxByKeyFirst, f.args.clone()),
        "min" if f.args.len() == 2 => (AggregateFunction::MinByKeyFirst, f.args.clone()),
        "min" | "bool_and" | "every" => (AggregateFunction::Min, f.args.clone()),
        "max" | "bool_or" | "some" | "any" => (AggregateFunction::Max, f.args.clone()),
        "first" | "first_value" => (AggregateFunction::First { ignore_nulls }, value),
        "last" | "last_value" => (AggregateFunction::Last { ignore_nulls }, value),
        "any_value" => (AggregateFunction::AnyValue { ignore_nulls }, value),
        "max_by" if f.args.len() == 2 => (AggregateFunction::MaxBy, f.args.clone()),
        "min_by" if f.args.len() == 2 => (AggregateFunction::MinBy, f.args.clone()),
        "collect_list" if f.args.len() == 1 => (AggregateFunction::CollectList, f.args.clone()),
        "collect_set" if f.args.len() == 1 => (AggregateFunction::CollectSet, f.args.clone()),
        "vector_sum" if f.args.len() == 1 => (AggregateFunction::VectorSum, f.args.clone()),
        "vector_avg" if f.args.len() == 1 => (AggregateFunction::VectorAvg, f.args.clone()),
        "stddev" | "std" | "stddev_samp" if f.args.len() == 1 => {
            (AggregateFunction::StddevSamp, f.args.clone())
        }
        "stddev_pop" if f.args.len() == 1 => (AggregateFunction::StddevPop, f.args.clone()),
        "variance" | "var_samp" if f.args.len() == 1 => {
            (AggregateFunction::VarSamp, f.args.clone())
        }
        "var_pop" if f.args.len() == 1 => (AggregateFunction::VarPop, f.args.clone()),
        "skewness" if f.args.len() == 1 => (AggregateFunction::Skewness, f.args.clone()),
        "kurtosis" if f.args.len() == 1 => (AggregateFunction::Kurtosis, f.args.clone()),
        "__product" if f.args.len() == 1 => (AggregateFunction::Product, f.args.clone()),
        "corr" if f.args.len() == 2 => (AggregateFunction::Corr, f.args.clone()),
        "covar_samp" if f.args.len() == 2 => (AggregateFunction::CovarSamp, f.args.clone()),
        "covar_pop" if f.args.len() == 2 => (AggregateFunction::CovarPop, f.args.clone()),
        "regr_count" if f.args.len() == 2 => (AggregateFunction::RegrCount, f.args.clone()),
        // Spark's `RegrAvgX(y, x)` is `Average(IF(y IS NOT NULL AND x IS NOT NULL, x,
        // NULL))`: a plain sum over a count, not the running mean the other
        // moments keep (they differ in the last bit, and an infinity gives NaN
        // in the running mean).
        "regr_avgx" if f.args.len() == 2 => (
            AggregateFunction::Avg,
            vec![value_where_other_present(&f.args[0], &f.args[1])],
        ),
        "regr_avgy" if f.args.len() == 2 => (
            AggregateFunction::Avg,
            vec![value_where_other_present(&f.args[1], &f.args[0])],
        ),
        "regr_sxx" if f.args.len() == 2 => (AggregateFunction::RegrSxx, f.args.clone()),
        "regr_syy" if f.args.len() == 2 => (AggregateFunction::RegrSyy, f.args.clone()),
        "regr_sxy" if f.args.len() == 2 => (AggregateFunction::RegrSxy, f.args.clone()),
        "regr_slope" if f.args.len() == 2 => (AggregateFunction::RegrSlope, f.args.clone()),
        "regr_intercept" if f.args.len() == 2 => (AggregateFunction::RegrIntercept, f.args.clone()),
        "regr_r2" if f.args.len() == 2 => (AggregateFunction::RegrR2, f.args.clone()),
        "bit_and" if f.args.len() == 1 => (AggregateFunction::BitAnd, f.args.clone()),
        "bit_or" if f.args.len() == 1 => (AggregateFunction::BitOr, f.args.clone()),
        "bit_xor" if f.args.len() == 1 => (AggregateFunction::BitXor, f.args.clone()),
        "count_min_sketch" if f.args.len() == 4 => {
            // The analyzer folded the constants and checked their ranges.
            let (eps, confidence) = (double_literal(&f.args[1])?, double_literal(&f.args[2])?);
            let seed = i32::try_from(integer_literal(&f.args[3])?).ok()?;
            (
                AggregateFunction::CountMinSketch {
                    depth: count_min::depth(confidence),
                    width: count_min::width(eps),
                    seed,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "bitmap_construct_agg" if f.args.len() == 1 => {
            (AggregateFunction::BitmapConstructAgg, f.args.clone())
        }
        "bitmap_or_agg" if f.args.len() == 1 => (AggregateFunction::BitmapOrAgg, f.args.clone()),
        "bitmap_and_agg" if f.args.len() == 1 => (AggregateFunction::BitmapAndAgg, f.args.clone()),
        "hll_sketch_agg" if f.args.len() == 2 => {
            let k = integer_literal(&f.args[1])?;
            let lg_k = u8::try_from(k).ok()?;
            (
                AggregateFunction::HllSketchAgg { lg_k },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "theta_sketch_agg" if f.args.len() == 2 => {
            let lg_nom = u8::try_from(integer_literal(&f.args[1])?).ok()?;
            (
                AggregateFunction::ThetaSketchAgg { lg_nom },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "theta_union_agg" if f.args.len() == 2 => {
            let lg_nom = u8::try_from(integer_literal(&f.args[1])?).ok()?;
            (
                AggregateFunction::ThetaUnionAgg { lg_nom },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "theta_intersection_agg" if f.args.len() == 1 => {
            (AggregateFunction::ThetaIntersectionAgg, f.args.clone())
        }
        "kll_sketch_agg_bigint" | "kll_sketch_agg_float" | "kll_sketch_agg_double"
            if matches!(f.args.len(), 1 | 2) =>
        {
            let k = kll_k(f)?.unwrap_or(krishiv_functions::sketch::kll::DEFAULT_K);
            (
                AggregateFunction::KllSketchAgg {
                    ty: kll_type(f.id.name())?,
                    k,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "kll_merge_agg_bigint" | "kll_merge_agg_float" | "kll_merge_agg_double"
            if matches!(f.args.len(), 1 | 2) =>
        {
            (
                AggregateFunction::KllMergeAgg {
                    ty: kll_type(f.id.name())?,
                    k: kll_k(f)?,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "approx_top_k" if f.args.len() == 3 => {
            let (Some(k), max) = top_k_sizes(f).ok()?? else {
                return None;
            };
            (
                AggregateFunction::ApproxTopK { k, max },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "approx_top_k_accumulate" if f.args.len() == 2 => {
            let (_, max) = top_k_sizes(f).ok()??;
            (
                AggregateFunction::ApproxTopKAccumulate { max },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "approx_top_k_combine" if f.args.len() == 2 => {
            let max = int_or_null(&f.args[1])??;
            (
                AggregateFunction::ApproxTopKCombine {
                    max: (max != krishiv_functions::registry::approx_top_k::VOID_MAX_ITEMS_TRACKED)
                        .then_some(max),
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "tuple_sketch_agg_double" | "tuple_sketch_agg_integer"
            if (2..=4).contains(&f.args.len()) =>
        {
            let (lg_nom, mode) = tuple_constants(f, Some(2), 3)?;
            (
                AggregateFunction::TupleSketchAgg {
                    integer: f.id.name().ends_with("integer"),
                    lg_nom,
                    mode,
                },
                vec![Arc::clone(&f.args[0]), Arc::clone(&f.args[1])],
            )
        }
        "tuple_union_agg_double" | "tuple_union_agg_integer" if (1..=3).contains(&f.args.len()) => {
            let (lg_nom, mode) = tuple_constants(f, Some(1), 2)?;
            (
                AggregateFunction::TupleUnionAgg {
                    integer: f.id.name().ends_with("integer"),
                    lg_nom,
                    mode,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "tuple_intersection_agg_double" | "tuple_intersection_agg_integer"
            if matches!(f.args.len(), 1 | 2) =>
        {
            let (_, mode) = tuple_constants(f, None, 1)?;
            (
                AggregateFunction::TupleIntersectionAgg {
                    integer: f.id.name().ends_with("integer"),
                    mode,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "hll_union_agg" if f.args.len() == 2 => {
            // A NULL flag reads as false (Spark's `null.asInstanceOf[Boolean]`).
            let allow = match &f.args[1].node {
                ExprNode::Literal(Literal::Boolean(b)) => *b,
                ExprNode::Literal(Literal::Null(_)) => false,
                _ => return None,
            };
            (
                AggregateFunction::HllUnionAgg {
                    allow_different: allow,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "mode" => mode_lower(f)?,
        "listagg" => listagg_lower(f)?,
        "percentile" if f.args.len() == 3 => {
            let (percentages, array) = doubles_arg(&f.args[1])?;
            (
                AggregateFunction::Percentile {
                    percentages,
                    array,
                    reverse: false,
                },
                vec![Arc::clone(&f.args[0]), Arc::clone(&f.args[2])],
            )
        }
        "median" if f.args.len() == 1 => (
            AggregateFunction::Percentile {
                percentages: vec![0.5],
                array: false,
                reverse: false,
            },
            vec![Arc::clone(&f.args[0]), long_lit(1)],
        ),
        "percentile_approx" | "approx_percentile" if f.args.len() == 3 => {
            let (percentages, array) = doubles_arg(&f.args[1])?;
            let ExprNode::Literal(krishiv_plan::Literal::Long(accuracy)) = &f.args[2].node else {
                return None;
            };
            (
                AggregateFunction::PercentileApprox {
                    percentages,
                    array,
                    accuracy: *accuracy,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "percentile_cont" if f.args.len() == 4 => {
            let (percentages, array) = doubles_arg(&f.args[1])?;
            let ExprNode::Literal(krishiv_plan::Literal::Boolean(reverse)) = &f.args[2].node else {
                return None;
            };
            (
                AggregateFunction::Percentile {
                    percentages,
                    array,
                    reverse: *reverse,
                },
                vec![Arc::clone(&f.args[0]), long_lit(1)],
            )
        }
        "percentile_disc" if f.args.len() == 4 => {
            let (percentages, array) = doubles_arg(&f.args[1])?;
            let ExprNode::Literal(krishiv_plan::Literal::Boolean(reverse)) = &f.args[2].node else {
                return None;
            };
            let ExprNode::Literal(krishiv_plan::Literal::Boolean(legacy)) = &f.args[3].node else {
                return None;
            };
            (
                AggregateFunction::PercentileDisc {
                    percentages,
                    array,
                    reverse: *reverse,
                    legacy: *legacy,
                },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "histogram_numeric" if f.args.len() == 2 => {
            let ExprNode::Literal(krishiv_plan::Literal::Integer(nb)) = &f.args[1].node else {
                return None;
            };
            (
                AggregateFunction::HistogramNumeric { nb: *nb },
                vec![Arc::clone(&f.args[0])],
            )
        }
        "approx_count_distinct" if f.args.len() == 2 => {
            let rsd = double_arg(&f.args[1])?;
            let p = crate::aggregate::precision_for(rsd)?;
            (
                AggregateFunction::ApproxCountDistinct { p },
                vec![Arc::clone(&f.args[0])],
            )
        }
        _ => return None,
    };
    Some(Lowered { function, args })
}

/// `mode(col[, deterministic])`: the analyzer types the ordered forms
/// and keeps the value with a folded tie-break flag (largest when true)
/// as the second argument; the executor reads the value alone.
fn mode_lower(f: &ResolvedFunction) -> Option<(AggregateFunction, Vec<Arc<Expr>>)> {
    let value = Arc::clone(f.args.first()?);
    Some(match f.args.get(1).map(|a| &a.node) {
        None => match built(&value, BuiltValue::MAX_DEPTH) {
            BuiltValue::Read => (AggregateFunction::Mode, vec![value]),
            made => (AggregateFunction::ModeBuilt { value: made }, vec![value]),
        },
        Some(ExprNode::Literal(Literal::Boolean(largest))) => (
            if *largest {
                AggregateFunction::ModeMax
            } else {
                AggregateFunction::ModeMin
            },
            vec![value],
        ),
        _ => return None,
    })
}

/// How `e`, the value of a `mode`, makes a struct or an array. What isn't
/// known to make one as Spark's `CreateNamedStruct` and `CreateArray` do
/// counts as read, and so does one made below `levels` others. A cast that
/// changes only what may be NULL is the analyzer's: it gives the items of an
/// `array` one type, where Spark compares types without their nullability
/// and adds no cast.
fn built(e: &Expr, levels: usize) -> BuiltValue {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => built(expr, levels),
        ExprNode::Cast { expr, to, .. }
            if made_type(expr).is_some_and(|from| from.equals_ignore_nullability(to)) =>
        {
            built(expr, levels)
        }
        ExprNode::Literal(Literal::Struct { .. } | Literal::Array { .. }) => BuiltValue::Literal,
        ExprNode::Resolved(ResolvedExpr::Function(f)) => {
            let (FunctionId::Registry { name, .. }, Some(below)) = (&f.id, levels.checked_sub(1))
            else {
                return BuiltValue::Read;
            };
            let parts = |args: &mut dyn Iterator<Item = &Arc<Expr>>| {
                BuiltValue::Parts(args.map(|a| built(a, below)).collect())
            };
            match name.as_str() {
                "named_struct" => parts(&mut f.args.iter().skip(1).step_by(2)),
                "struct" | "array" => parts(&mut f.args.iter()),
                _ => BuiltValue::Read,
            }
        }
        _ => BuiltValue::Read,
    }
}

/// The type of `e` when it is a literal or a function's result, the only
/// expressions that make a struct or an array.
fn made_type(e: &Expr) -> Option<krishiv_types::DataType> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => made_type(expr),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(f.data_type.clone()),
        ExprNode::Literal(l) => l.data_type(),
        _ => None,
    }
}

/// `listagg(expr[, delimiter])` with its `WITHIN GROUP` ordering: the
/// analyzer folds the delimiter to a literal and keeps the value, the
/// delimiter and the ordering keys as the arguments; the executor reads
/// the value and the ordering keys, with the fused delimiter.
fn listagg_lower(f: &ResolvedFunction) -> Option<(AggregateFunction, Vec<Arc<Expr>>)> {
    let value = Arc::clone(f.args.first()?);
    // The ordering keys follow the value and the delimiter.
    let orders = f.within_group.len();
    if f.args.len() != orders + 2 {
        return None;
    }
    let delimiter = match f.args.get(1).map(|a| &a.node) {
        Some(ExprNode::Literal(Literal::String(s))) => s.as_bytes().to_vec(),
        Some(ExprNode::Literal(Literal::Binary(b))) => b.clone(),
        Some(ExprNode::Literal(Literal::Null(_))) => Vec::new(),
        _ => return None,
    };
    let dirs = f
        .within_group
        .iter()
        .map(|o| {
            (
                o.direction == SortDirection::Descending,
                o.nulls == NullOrdering::NullsFirst,
            )
        })
        .collect();
    let mut args = vec![value];
    args.extend(f.args.iter().skip(2).cloned());
    Some((
        AggregateFunction::ListAgg {
            delimiter,
            orders: dirs,
        },
        args,
    ))
}

/// A folded percentage list: `Literal::Double(v)` is one percentage, the
/// analyzer-built array of doubles is several (in order); anything else is
/// not an analyzer-lowered call.
fn doubles_arg(e: &Arc<Expr>) -> Option<(Vec<f64>, bool)> {
    match &e.node {
        ExprNode::Literal(krishiv_plan::Literal::Double(v)) => Some((vec![*v], false)),
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if f.id.name() == "array"
                && f.args.iter().all(|a| {
                    matches!(&a.node, ExprNode::Literal(krishiv_plan::Literal::Double(_)))
                }) =>
        {
            Some((
                f.args
                    .iter()
                    .map(|a| match &a.node {
                        ExprNode::Literal(krishiv_plan::Literal::Double(v)) => *v,
                        _ => f64::NAN,
                    })
                    .collect(),
                true,
            ))
        }
        _ => None,
    }
}

/// A folded double: `Literal::Double`, or a decimal literal read as
/// correctly rounded (as Spark's `Decimal.toDouble` reads it).
fn double_arg(e: &Arc<Expr>) -> Option<f64> {
    match &e.node {
        ExprNode::Literal(krishiv_plan::Literal::Double(v)) => Some(*v),
        ExprNode::Literal(krishiv_plan::Literal::Decimal {
            unscaled,
            data_type,
        }) => Some(crate::aggregate::decimal_to_double(
            *unscaled,
            i8::try_from(data_type.scale()).unwrap_or(i8::MAX),
        )),
        _ => None,
    }
}

/// `Literal::Long(v)`, for a synthesized frequency of one.
fn long_lit(v: i64) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(krishiv_plan::Literal::Long(v))))
}

/// `CASE WHEN other IS NOT NULL THEN value END` (`value` where `other` is
/// present, else NULL), over two `double` arguments.
fn value_where_other_present(other: &Arc<Expr>, value: &Arc<Expr>) -> Arc<Expr> {
    let call = |id: Builtin, args: Vec<Arc<Expr>>, data_type: krishiv_types::DataType| {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(id),
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                nullable: !matches!(data_type, krishiv_types::DataType::Boolean),
                data_type,
                deterministic: true,
            },
        ))))
    };
    let present = call(
        Builtin::IsNotNull,
        vec![Arc::clone(other)],
        krishiv_types::DataType::Boolean,
    );
    let absent = Arc::new(Expr::literal(krishiv_plan::Literal::Null(Some(
        krishiv_types::DataType::Double,
    ))));
    call(
        Builtin::When,
        vec![present, Arc::clone(value), absent],
        krishiv_types::DataType::Double,
    )
}

/// `nullif(c, false)`: `c` where it is true, else NULL, so `count` of it
/// counts the rows where `c` is true.
fn null_if_false(c: &Arc<Expr>) -> Option<Arc<Expr>> {
    let profile = SparkProfile::ALL.into_iter().max()?;
    let Lookup::Found(def) = builtins().lookup("nullif", profile) else {
        return None;
    };
    Some(Arc::new(Expr::new(ExprNode::Resolved(
        ResolvedExpr::Function(ResolvedFunction {
            id: FunctionId::Registry {
                name: def.name.to_owned(),
                id: def.id,
            },
            kind: FunctionKind::Scalar,
            args: vec![
                Arc::clone(c),
                Arc::new(Expr::literal(krishiv_plan::Literal::Boolean(false))),
            ],
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type: krishiv_types::DataType::Boolean,
            nullable: true,
            deterministic: true,
        }),
    ))))
}

/// The executor's aggregate `function` over columns `args` with boolean
/// mask column `mask` (`FILTER (WHERE ...)`; `None` reads all rows), of
/// `schema`. Spark's STRING and BINARY are views here whatever carrier a
/// registered table uses; the accumulators read any carrier.
/// The arrow type an aggregate reads `t` as.
fn view_type(t: &arrow_schema::DataType) -> arrow_schema::DataType {
    match t {
        arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8 => {
            arrow_schema::DataType::Utf8View
        }
        arrow_schema::DataType::Binary | arrow_schema::DataType::LargeBinary => {
            arrow_schema::DataType::BinaryView
        }
        t => t.clone(),
    }
}

/// The state columns and raw argument type of a call merging partial states.
fn state_input(f: &ResolvedFunction) -> Option<(&[Arc<Expr>], &krishiv_types::DataType)> {
    match f.args.as_slice() {
        [arg] => match &arg.node {
            ExprNode::Resolved(ResolvedExpr::StateInput { columns, raw_type }) => {
                Some((columns, raw_type))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The aggregate merging the state columns `args` of `function` over a raw
/// argument of type `raw_type`.
fn merging_expr(
    function: AggregateFunction,
    args: Vec<usize>,
    raw_type: &krishiv_types::DataType,
    schema: &arrow_schema::Schema,
    name: String,
) -> Result<AggregateExpr> {
    let expr = AggregateExpr {
        function,
        args,
        input: AggInput::State,
        arg_type: view_type(&raw_type.to_arrow()),
        name,
        mask: None,
        element: None,
    };
    let fields = expr.state_fields()?;
    let read = expr.args.iter().map(|a| schema.field(*a).data_type());
    if fields.len() != expr.args.len() || !read.eq(fields.iter().map(Field::data_type)) {
        return Err(internal(&format!(
            "{} merges columns {:?} where its states are {fields:?}",
            expr.name, expr.args
        )));
    }
    Ok(expr)
}

/// The aggregate a [`ResolvedExpr::FinalizeState`] runs over its state
/// columns, which are the columns `0..columns.len()` of `schema`: the merge
/// call `function(StateInput(columns))` lowered as the final phase lowers it
/// (design F-C2b (b): one source of truth for the final step). Refuses an
/// aggregate UDF (its states never merge) and a result type other than the
/// analyzer's, as the final aggregate does.
pub(crate) fn finalize_expr(
    function: &ResolvedFunction,
    columns: &[Arc<Expr>],
    raw_type: &krishiv_types::DataType,
    schema: &arrow_schema::Schema,
) -> Result<AggregateExpr> {
    if function.kind != FunctionKind::Aggregate || function.distinct || function.filter.is_some() {
        return Err(internal(&format!(
            "{} cannot finalize states",
            function.id.name()
        )));
    }
    let mut f = function.clone();
    f.args = vec![Arc::new(Expr::new(ExprNode::Resolved(
        ResolvedExpr::StateInput {
            columns: columns.to_vec(),
            raw_type: raw_type.clone(),
        },
    )))];
    check_constants(&f)?;
    let l =
        lower(&f).ok_or_else(|| unsupported(&format!("the aggregate function {}", f.id.name())))?;
    if matches!(l.function, AggregateFunction::Udf(_)) {
        return Err(unsupported("merging the states of an aggregate UDF"));
    }
    let name = format!("finalize({})", f.id.name());
    let agg = merging_expr(
        l.function,
        (0..columns.len()).collect(),
        raw_type,
        schema,
        name,
    )?;
    let want = f.data_type.to_arrow();
    if agg.result_type()? != want {
        return Err(internal(&format!(
            "{} computes {} where the analyzer typed {want}",
            agg.name,
            agg.result_type()?
        )));
    }
    Ok(agg)
}

pub(super) fn aggregate_expr(
    function: AggregateFunction,
    args: Vec<usize>,
    mask: Option<usize>,
    schema: &arrow_schema::Schema,
    name: String,
) -> Result<AggregateExpr> {
    let typed = |a: &usize| view_type(schema.field(*a).data_type());
    if let AggregateFunction::Udf(mut call) = function {
        call.arg_types = args
            .iter()
            .map(|a| {
                krishiv_types::DataType::from_arrow_field(schema.field(*a)).map_err(|e| {
                    internal(&format!("aggregate UDF argument {}: {e}", schema.field(*a)))
                })
            })
            .collect::<Result<_>>()?;
        call.args = args
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let field = schema.field(*a);
                let t = krishiv_types::arrow::client_arrow_type(&typed(a));
                Field::new(format!("arg{i}"), t, field.is_nullable())
            })
            .collect();
        return Ok(AggregateExpr {
            function: AggregateFunction::Udf(call),
            args,
            input: crate::aggregate::AggInput::Raw,
            arg_type: arrow_schema::DataType::Null,
            name,
            mask,
            element: None,
        });
    }
    if matches!(
        function,
        AggregateFunction::MaxBy
            | AggregateFunction::MinBy
            | AggregateFunction::MaxByKeyFirst
            | AggregateFunction::MinByKeyFirst
    ) {
        let [value, key] = args[..] else {
            return Err(internal("max_by without a value and a key"));
        };
        let mut expr =
            AggregateExpr::by(function, (value, key), (typed(&value), typed(&key)), name);
        expr.mask = mask;
        return Ok(expr);
    }
    if let AggregateFunction::ListAgg { .. } = function {
        let [value, orders @ ..] = &args[..] else {
            return Err(internal("listagg without a value"));
        };
        let mut expr = AggregateExpr::listagg(
            function,
            *value,
            typed(value),
            orders.to_vec(),
            orders.iter().map(&typed).collect(),
            name,
        );
        expr.mask = mask;
        return Ok(expr);
    }
    if function != AggregateFunction::Count && args.len() != arity(&function) {
        return Err(internal("an aggregate with the wrong number of arguments"));
    }
    let arg_type = args.first().map_or(arrow_schema::DataType::Null, typed);
    Ok(AggregateExpr {
        function,
        args,
        input: crate::aggregate::AggInput::Raw,
        arg_type,
        name,
        mask,
        element: None,
    })
}

/// `agg` with the state its aggregate UDF declares, from the session's
/// library (other aggregates unchanged).
pub(super) fn udaf_state(
    mut agg: AggregateExpr,
    udfs: Option<&Arc<krishiv_udf_sdk::UdfLibrary>>,
) -> Result<AggregateExpr> {
    if let AggregateFunction::Udf(call) = &mut agg.function {
        let env = crate::aggregate::UdafEnv::of(udfs, None);
        crate::aggregate::plan_udaf_state(call, env.as_ref())?;
    }
    Ok(agg)
}

fn non_null_literal(e: &Expr) -> bool {
    matches!(&e.node, ExprNode::Literal(l) if !matches!(l, krishiv_plan::Literal::Null(_)))
}

#[cfg(test)]
mod udaf_arg_type_tests {
    use super::*;
    use arrow_schema::{DataType, Schema};

    fn call() -> UdafCall {
        UdafCall {
            name: "f".to_owned(),
            version: 1,
            args: Vec::new(),
            arg_types: Vec::new(),
            result: krishiv_types::DataType::Long,
            nullable: true,
            state: Vec::new(),
        }
    }

    /// The Spark types of a UDF call's arguments are read from the input
    /// fields' Spark type tag; a tag that is not a type is an internal error.
    #[test]
    fn an_aggregate_udf_reads_its_spark_argument_types_off_the_input() {
        let tagged = |tag: &str| {
            Field::new("a", DataType::Int64, true).with_metadata(std::collections::HashMap::from([
                (
                    krishiv_types::arrow::SPARK_TYPE_METADATA_KEY.to_owned(),
                    tag.to_owned(),
                ),
            ]))
        };
        let build = |tag: &str| {
            aggregate_expr(
                AggregateFunction::Udf(Box::new(call())),
                vec![0],
                None,
                &Schema::new(vec![tagged(tag)]),
                "n".to_owned(),
            )
        };
        let AggregateFunction::Udf(c) = build("bigint").unwrap().function else {
            panic!("not a UDF call");
        };
        assert_eq!(c.arg_types, vec![krishiv_types::DataType::Long]);
        let e = build("not a type").unwrap_err();
        assert!(e.to_string().contains("aggregate UDF argument"), "{e}");
    }
}

#[cfg(test)]
mod built_tests {
    use super::*;

    fn built(e: &Expr) -> BuiltValue {
        super::built(e, BuiltValue::MAX_DEPTH)
    }

    fn call(name: &str, args: Vec<Expr>) -> Expr {
        typed(name, args, krishiv_types::DataType::Null)
    }

    fn typed(name: &str, args: Vec<Expr>, data_type: krishiv_types::DataType) -> Expr {
        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Registry {
                    name: name.to_owned(),
                    id: 0,
                },
                kind: FunctionKind::Scalar,
                args: args.into_iter().map(Arc::new).collect(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type,
                nullable: true,
                deterministic: true,
            },
        )))
    }

    /// The analyzer's cast of an array to the same type with items that may
    /// be NULL makes nothing; a cast to another type does.
    #[test]
    fn a_mode_s_value_is_made_under_a_cast_of_nullability_only() {
        use krishiv_types::{ArrayType, DataType};
        let of = |item, nullable| DataType::Array(Arc::new(ArrayType::new(item, nullable)));
        let array = || {
            typed(
                "array",
                vec![Expr::column(["a"])],
                of(DataType::Long, false),
            )
        };
        let made = BuiltValue::Parts(vec![BuiltValue::Read]);
        let nullable = array().cast(of(DataType::Long, true));
        assert_eq!(built(&nullable), made);
        assert_eq!(
            built(&call("array", vec![nullable])),
            BuiltValue::Parts(vec![made])
        );
        let other = array().cast(of(DataType::String, true));
        assert_eq!(built(&other), BuiltValue::Read);
        let column = Expr::column(["a"]).cast(of(DataType::Long, true));
        assert_eq!(built(&column), BuiltValue::Read);
    }

    /// The parts of a made value are those of its values, not of its field
    /// names; what another function returns counts as read.
    #[test]
    fn a_mode_s_value_is_made_by_struct_and_array_only() {
        let col = || Expr::column(["a"]);
        let name = || Expr::new(ExprNode::Literal(Literal::String("n".to_owned())));
        let read = || BuiltValue::Read;
        assert_eq!(built(&col()), read());
        assert_eq!(
            built(&call("coalesce", vec![call("array", vec![])])),
            read()
        );
        assert_eq!(
            built(&call(
                "named_struct",
                vec![name(), col(), name(), call("array", vec![col(), col()])]
            )),
            BuiltValue::Parts(vec![read(), BuiltValue::Parts(vec![read(), read()])])
        );
        assert_eq!(
            built(&call("struct", vec![call("if", vec![col()]), col()])),
            BuiltValue::Parts(vec![read(), read()])
        );
    }

    /// The planner makes nothing that `BuiltValue::fits` refuses.
    #[test]
    fn a_mode_s_value_made_deeper_than_the_limit_counts_as_read() {
        let e = (0..100).fold(Expr::column(["a"]), |e, _| call("array", vec![e]));
        let made =
            (0..BuiltValue::MAX_DEPTH).fold(BuiltValue::Read, |v, _| BuiltValue::Parts(vec![v]));
        assert_eq!(built(&e), made);
    }
}
