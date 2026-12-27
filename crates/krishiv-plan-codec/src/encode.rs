// SPDX-License-Identifier: Apache-2.0
//! `PhysicalPlan` to `krishiv.plan.v1`. Nothing here recurses: nodes,
//! expressions and explain nodes are collected in post-order with an
//! explicit stack, and each is written after the entries it refers to.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_exec::AsOfMergeDirection;
use krishiv_exec::JoinType;
use krishiv_exec::aggregate::{
    AggInput, AggregateExpr, AggregateFunction, AggregateOutput, UdafCall,
};
use krishiv_exec::physical::{
    AggregatePlan, ExchangePlan, ExprEnv, HashJoinPlan, HashScheme, JoinDistribution,
    NestedLoopPlan, Partitioning, PhysNode, PhysicalPlan, ProbeSelect, ProjectItemPlan, Residual,
    ScanFilter, ScanNode, SortMergeJoinPlan, SubqueryPlan, SubqueryValueKind, TableWriteRequest,
    WritePlan,
};
use krishiv_exec::planner::{ExplainNode, RowLevelOperation, WriteMode};
use krishiv_exec::window::{FrameBound, FrameUnits, RankLike, WindowFunction, WindowFunctionPlan};
use krishiv_exec::{FetchSlot, RowStageSettings, SortKey};
use krishiv_io::ColumnPath;
use krishiv_plan::{
    AttrId, BoundColumn, CastMode, Expr, ExprNode, FunctionId, FunctionKind, Literal, Origin,
    ReadSource, ResolvedExpr, ResolvedFunction, Scan,
};
use krishiv_types::DataType;

use crate::arrow::{schema_bytes, type_bytes};
use crate::encode_filter::{exchange_filter, join_filter, scan_filter};
use crate::encode_units::{day_time_field, year_month_field};
use crate::error::{CodecError, Result};
use crate::features::arrow_type_is_nested;
use crate::features::{Feature, legacy_level, plan_features};
use crate::proto as pb;
use crate::write_base::{encode_base, encode_read};
use crate::{EPOCH, FORMAT_VERSION};

/// Encodes `plan` as `krishiv.plan.v1` bytes. Deterministic: the same plan
/// always gives the same bytes.
///
/// # Errors
/// [`CodecError::Unsupported`] for an unresolved expression, an inline
/// secret or a URL with credentials in a source's options or paths (a plan
/// carries `secret(scope, key)` references only, ADR 0038), or a node kind
/// this version does not know.
pub fn encode(plan: &PhysicalPlan) -> Result<Vec<u8>> {
    use prost::Message as _;
    Ok(to_message(plan)?.encode_to_vec())
}

/// Bytes that tell two plans apart and are never decoded: [`encode`], but a
/// plan it refuses because it cannot travel still has them. A connector
/// read counts its name, options and declared schema; an inline secret or a
/// URL with credentials in a source's options or paths counts as present
/// only, so changing a password keeps the bytes.
///
/// # Errors
/// As [`encode`], without the refusals above.
pub fn identity(plan: &PhysicalPlan) -> Result<Vec<u8>> {
    use prost::Message as _;
    let e = Encoder {
        identity: true,
        ..Encoder::default()
    };
    Ok(message(plan, e)?.encode_to_vec())
}

/// [`encode`] without the final serialization.
///
/// # Errors
/// As [`encode`].
pub fn to_message(plan: &PhysicalPlan) -> Result<pb::PhysicalPlan> {
    message(plan, Encoder::default())
}

fn message(plan: &PhysicalPlan, mut e: Encoder) -> Result<pb::PhysicalPlan> {
    let features = plan_features(plan);
    for tree in plan.roots() {
        let order = post_order(tree, |n| {
            let mut v = n.children();
            v.extend(n.measure());
            v
        });
        for node in &order {
            let message = e.node(node)?;
            e.nodes.insert(std::ptr::from_ref(*node), e.table.len());
            e.table.push(message);
        }
    }
    let root = e.node_index(plan.root())?;
    let mut shared = Vec::with_capacity(plan.shared().len());
    for s in plan.shared() {
        let (explain, explain_root) = explain_table(&s.explain)?;
        shared.push(pb::SharedPlan {
            id: s.id.0,
            root: e.node_index(&s.plan)?,
            explain,
            explain_root,
            deterministic: s.deterministic,
            ordered: s.ordered,
        });
    }
    if plan
        .schema()
        .fields()
        .iter()
        .any(|f| arrow_type_is_nested(f.data_type()))
    {
        e.nested.set(true);
    }
    if e.nested.get() != features.contains(&Feature::NestedTypes) {
        return Err(CodecError::Unsupported(
            "nested types where the feature header does not list them (an engine bug)".to_owned(),
        ));
    }
    let (explain, explain_root) = explain_table(plan.explain())?;
    Ok(pb::PhysicalPlan {
        format_version: FORMAT_VERSION,
        min_reader_version: legacy_level(&features),
        nodes: e.table,
        root,
        schema: schema_bytes(plan.schema()),
        explain,
        explain_root,
        warnings: plan.warnings().to_vec(),
        // `plan_features` listed `second_offsets` exactly where the plan formats offsets and the
        // session keeps their seconds, the one case the flag is written true.
        env: Some(env(plan.env(), features.contains(&Feature::SecondOffsets))?),
        exprs: e.exprs,
        features: features.iter().map(|f| f.id().to_owned()).collect(),
        epoch: EPOCH,
        shared,
    })
}

/// The printable tree `root` as a post-order table, and its root's index.
fn explain_table(root: &ExplainNode) -> Result<(Vec<pb::ExplainNode>, u32)> {
    let order = post_order(root, |n| n.children.iter().collect());
    let mut table = Vec::with_capacity(order.len());
    let mut ids: HashMap<*const ExplainNode, u32> = HashMap::new();
    for node in &order {
        let children = node
            .children
            .iter()
            .map(|c| ids[&std::ptr::from_ref(c)])
            .collect();
        ids.insert(std::ptr::from_ref(*node), index(table.len())?);
        table.push(pb::ExplainNode {
            name: node.name.clone(),
            detail: node.detail.clone(),
            children,
        });
    }
    let at = ids[&std::ptr::from_ref(root)];
    Ok((table, at))
}

/// `root` and everything below it, children before parents.
fn post_order<'a, T>(root: &'a T, children: impl Fn(&'a T) -> Vec<&'a T>) -> Vec<&'a T> {
    let mut out = Vec::new();
    let mut stack = vec![(root, false)];
    while let Some((node, done)) = stack.pop() {
        if done {
            out.push(node);
        } else {
            stack.push((node, true));
            // Reversed, so the first child is written first.
            stack.extend(children(node).into_iter().rev().map(|c| (c, false)));
        }
    }
    out
}

fn index(n: usize) -> Result<u32> {
    u32::try_from(n).map_err(|_| CodecError::Unsupported("more than 2^32 entries".to_owned()))
}

/// The wire form of `env`. A Spark version the decoder does not accept (`decode.rs`: 4.0, 4.1
/// and 4.3; absent is 4.2) is refused here, so no writer sends bytes its reader calls corrupt.
fn env(env: &ExprEnv, formats_offsets: bool) -> Result<pb::ExprEnv> {
    if let Some(line) = env.spark_version.as_deref()
        && !matches!(line, "4.0" | "4.1" | "4.3")
    {
        return Err(CodecError::Unsupported(format!(
            "the Spark version {line:?} in the expression environment"
        )));
    }
    Ok(pb::ExprEnv {
        ansi: env.ansi,
        zone: env.zone,
        zone_name: env.zone_name.as_deref().map(str::to_owned),
        query_start_micros: env.query_start_micros,
        user: env.user.to_string(),
        legacy_statistical_aggregate: env.legacy_statistical_aggregate,
        map_key_dedup_last_win: env.map_key_dedup_last_win.then_some(true),
        legacy_java_charsets: env.legacy_java_charsets.then_some(true),
        legacy_coding_error_action: env.legacy_coding_error_action.then_some(true),
        legacy_time_parser: env.legacy_time_parser.then_some(true),
        exception_time_parser: env.exception_time_parser.then_some(true),
        // True only where it matters and is listed as a feature; false always, so a 3.5-profile
        // plan decodes as it was written (absent is true for a plan without the calls).
        second_offsets: if env.no_second_offsets {
            Some(false)
        } else {
            formats_offsets.then_some(true)
        },
        binary_output_style: env.binary_output_style.as_deref().map(str::to_owned),
        spark_version: env.spark_version.as_deref().map(str::to_owned),
    })
}

#[derive(Default)]
pub(crate) struct Encoder {
    /// Written nodes.
    table: Vec<pb::Node>,
    /// The index of each written node.
    nodes: HashMap<*const PhysNode, usize>,
    /// Written expressions.
    exprs: Vec<pb::Expr>,
    /// The index of each written expression, by `Arc` identity, so a
    /// shared subexpression is written once.
    expr_ids: HashMap<*const Expr, u32>,
    /// Whether a nested type was written: checked against the header,
    /// which [`plan_features`] derives from the plan on its own.
    pub(crate) nested: Cell<bool>,
    /// Whether the bytes are for [`identity`] only.
    identity: bool,
}

fn layout(layout: &[AttrId]) -> Vec<u64> {
    layout.iter().map(|a| a.0).collect()
}

pub(crate) fn indexes(v: &[usize]) -> Vec<u64> {
    v.iter().map(|i| *i as u64).collect()
}

impl Encoder {
    pub(crate) fn source(&self, source: &ReadSource) -> Result<pb::ReadSource> {
        read_source_as(source, &self.nested, self.identity)
    }

    pub(crate) fn node_index(&self, node: &PhysNode) -> Result<u32> {
        let at = self.nodes.get(&std::ptr::from_ref(node)).copied();
        at.ok_or_else(|| CodecError::Unsupported("a node written out of order".to_owned()))
            .and_then(index)
    }

    fn node(&mut self, node: &PhysNode) -> Result<pb::Node> {
        use pb::node::Kind;
        let kind = match node {
            PhysNode::Window { input, window } => Kind::Window(pb::WindowNode {
                input: self.node_index(input)?,
                partition_by: indexes(&window.partition_by),
                order_by: window.order_by.iter().map(sort_key).collect(),
                functions: window
                    .functions
                    .iter()
                    .map(|f| window_function(f, &self.nested))
                    .collect::<Result<_>>()?,
            }),
            PhysNode::WindowGroupLimit { input, limit } => {
                Kind::WindowGroupLimit(pb::WindowGroupLimitNode {
                    input: self.node_index(input)?,
                    partition_by: indexes(&limit.partition_by),
                    order_by: limit.order_by.iter().map(sort_key).collect(),
                    function: match limit.function {
                        RankLike::RowNumber => pb::RankLikeFunction::RowNumber,
                        RankLike::Rank => pb::RankLikeFunction::Rank,
                        RankLike::DenseRank => pb::RankLikeFunction::DenseRank,
                    }
                    .into(),
                    limit: limit.limit,
                })
            }
            PhysNode::Scan(scan) => Kind::Scan(self.scan(scan)?),
            PhysNode::OneRow => Kind::OneRow(pb::Empty {}),
            PhysNode::ExchangeSource {
                id,
                partitioning: p,
                schema,
            } => Kind::ExchangeSource(pb::ExchangeSourceNode {
                id: id.0,
                partitioning: Some(partitioning(p)),
                schema: flagged_schema_bytes(schema, &self.nested),
            }),
            PhysNode::StreamExchangeSource { edge, keys, schema } => {
                Kind::StreamExchangeSource(pb::StreamExchangeSourceNode {
                    edge: edge.0,
                    keys: indexes(keys),
                    schema: flagged_schema_bytes(schema, &self.nested),
                })
            }
            PhysNode::SharedRead { id, layout } => Kind::SharedRead(pb::SharedReadNode {
                id: id.0,
                layout: layout.iter().map(|a| a.0).collect(),
            }),
            PhysNode::UnionLoop {
                id,
                anchor,
                recursive,
                layout: l,
                nullable,
                limits,
            } => Kind::UnionLoop(pb::UnionLoopNode {
                nullable: nullable.clone(),
                id: *id,
                anchor: self.node_index(anchor)?,
                recursive: self.node_index(recursive)?,
                layout: layout(l),
                limits: Some(pb::LoopLimits {
                    level: limits.level,
                    rows: limits.rows,
                    pushed_limit: limits.pushed_limit,
                }),
            }),
            PhysNode::LoopRef { id, layout: l } => Kind::LoopRef(pb::LoopRefNode {
                id: *id,
                layout: layout(l),
            }),
            PhysNode::Range(r) => Kind::Range(pb::RangeNode {
                start: r.start,
                end: r.end,
                step: r.step,
                num_slices: r.num_slices,
                output: r.output.0,
            }),
            PhysNode::Filter {
                input,
                layout: l,
                predicate,
                subqueries,
            } => Kind::Filter(pb::FilterNode {
                input: self.node_index(input)?,
                layout: layout(l),
                predicate: self.expr(predicate)?,
                subqueries: self.subqueries(subqueries)?,
            }),
            PhysNode::Project {
                input,
                layout: l,
                items,
                nullable,
                subqueries,
            } => Kind::Project(pb::ProjectNode {
                input: self.node_index(input)?,
                layout: layout(l),
                items: items
                    .iter()
                    .map(|i| self.item(i))
                    .collect::<Result<Vec<_>>>()?,
                nullable: nullable
                    .as_ref()
                    .map(|v| pb::BoolList { values: v.clone() }),
                subqueries: self.subqueries(subqueries)?,
            }),
            PhysNode::Limit {
                input,
                offset,
                limit,
            } => Kind::Limit(pb::LimitNode {
                input: self.node_index(input)?,
                limit: *limit,
                offset: *offset,
            }),
            PhysNode::Tail { input, limit } => Kind::Tail(pb::TailNode {
                input: self.node_index(input)?,
                limit: *limit,
            }),
            PhysNode::Sample {
                input,
                lower,
                upper,
                seed,
            } => Kind::Sample(pb::SampleNode {
                input: self.node_index(input)?,
                lower: *lower,
                upper: *upper,
                seed: *seed,
            }),
            PhysNode::CollectMetrics {
                input,
                name,
                measure,
                instance,
                limit,
            } => Kind::CollectMetrics(pb::CollectMetricsNode {
                input: self.node_index(input)?,
                name: name.clone(),
                measure: self.node_index(measure)?,
                instance: *instance,
                limit: *limit,
            }),
            PhysNode::ReplicateRows {
                input,
                layout: l,
                count,
                subqueries,
            } => Kind::ReplicateRows(pb::ReplicateRowsNode {
                input: self.node_index(input)?,
                layout: layout(l),
                count: self.expr(count)?,
                subqueries: self.subqueries(subqueries)?,
            }),
            PhysNode::PythonEval {
                input,
                layout: l,
                calls,
            } => Kind::PythonEval(pb::PythonEvalNode {
                input: self.node_index(input)?,
                layout: layout(l),
                calls: calls
                    .iter()
                    .map(|c| {
                        Ok(pb::PythonCall {
                            call: self.expr(&c.call)?,
                            output: c.output.0,
                        })
                    })
                    .collect::<Result<_>>()?,
            }),
            PhysNode::PythonMap { input, udf } => Kind::PythonMap(pb::PythonMapNode {
                input: self.node_index(input)?,
                udf: Some(self.python_relation(udf)?),
            }),
            PhysNode::PythonUdtf { input, udf, call } => Kind::PythonUdtf(pb::PythonUdtfNode {
                input: self.node_index(input)?,
                udf: Some(self.python_relation(udf)?),
                arg_names: call
                    .arg_names
                    .iter()
                    .map(|n| pb::PythonUdtfArgName { name: n.clone() })
                    .collect(),
                table: call.table.as_ref().map(|t| pb::PythonUdtfTable {
                    position: t.position as u64,
                    columns: indexes(&t.columns),
                    names: t.names.clone(),
                    partition_child_indexes: indexes(&t.partition_child_indexes),
                }),
                carried: indexes(&call.carried),
                analyzed: call.analyzed.clone(),
            }),
            PhysNode::PythonGroupMap { input, keys, udf } => {
                Kind::PythonGroupMap(pb::PythonGroupMapNode {
                    input: self.node_index(input)?,
                    keys: indexes(keys),
                    udf: Some(self.python_relation(udf)?),
                })
            }
            PhysNode::PythonCoGroupMap {
                input,
                keys,
                side,
                udf,
            } => Kind::PythonCoGroupMap(pb::PythonCoGroupMapNode {
                input: self.node_index(input)?,
                keys: indexes(keys),
                side: u64::try_from(*side).map_err(|_| {
                    CodecError::Unsupported("a side column out of range".to_owned())
                })?,
                udf: Some(self.python_relation(udf)?),
            }),
            PhysNode::PythonAggregate {
                input,
                layout: l,
                keys,
                key_values,
                calls,
                window,
            } => Kind::PythonAggregate(pb::PythonAggregateNode {
                input: self.node_index(input)?,
                layout: layout(l),
                keys: indexes(keys),
                key_values: indexes(key_values),
                window: window.as_ref().map(|bounded| pb::PythonWindow {
                    bounded: bounded.clone(),
                }),
                calls: calls
                    .iter()
                    .map(|c| {
                        Ok(pb::PythonCall {
                            call: self.expr(&c.call)?,
                            output: c.output.0,
                        })
                    })
                    .collect::<Result<_>>()?,
            }),
            PhysNode::Generate {
                input,
                layout: l,
                kind,
                outer,
                arg,
                subqueries,
            } => Kind::Generate(pb::GenerateNode {
                input: self.node_index(input)?,
                layout: layout(l),
                kind: match kind {
                    krishiv_plan::GeneratorKind::Explode => pb::GeneratorKind::Explode,
                    krishiv_plan::GeneratorKind::PosExplode => pb::GeneratorKind::PosExplode,
                    krishiv_plan::GeneratorKind::Inline => pb::GeneratorKind::Inline,
                    krishiv_plan::GeneratorKind::VariantExplode => {
                        pb::GeneratorKind::VariantExplode
                    }
                    krishiv_plan::GeneratorKind::PythonUdtf => pb::GeneratorKind::PythonUdtf,
                }
                .into(),
                outer: *outer,
                arg: self.expr(arg)?,
                subqueries: self.subqueries(subqueries)?,
            }),
            PhysNode::Sort { input, keys } => Kind::Sort(pb::SortNode {
                input: self.node_index(input)?,
                keys: keys.iter().map(sort_key).collect(),
            }),
            PhysNode::LateFetch {
                input,
                scan,
                file_col,
                row_col,
                output,
            } => Kind::LateFetch(pb::LateFetchNode {
                input: self.node_index(input)?,
                scan: Some(self.scan(scan)?),
                file_col: *file_col as u64,
                row_col: *row_col as u64,
                output: output.iter().map(fetch_slot).collect(),
            }),
            PhysNode::TopN {
                input,
                keys,
                limit,
                bound,
            } => Kind::TopN(pb::TopNNode {
                input: self.node_index(input)?,
                keys: keys.iter().map(sort_key).collect(),
                limit: *limit,
                bound: bound.map(|b| b.0),
            }),
            PhysNode::Aggregate { input, aggregate } => {
                Kind::Aggregate(self.aggregate(input, aggregate)?)
            }
            PhysNode::HashJoin(join) => Kind::HashJoin(self.hash_join(join)?),
            PhysNode::StreamDeltaScan(s) => Kind::StreamDeltaScan(self.stream_delta_scan(s)?),
            PhysNode::StreamDeltaJoin(j) => Kind::StreamDeltaJoin(self.stream_delta_join(j)?),
            PhysNode::StreamIncAggregate(a) => Kind::StreamIncAggregate(self.stream_aggregate(a)?),
            PhysNode::StreamRecomputeGroups(a) => {
                Kind::StreamRecomputeGroups(self.stream_aggregate(a)?)
            }
            PhysNode::StreamSource(s) => Kind::StreamSource(self.stream_source(s)?),
            PhysNode::StreamDistinct(d) => Kind::StreamDistinct(self.stream_distinct(d)?),
            PhysNode::SortMergeJoin(join) => Kind::SortMergeJoin(self.merge_join(join)?),
            PhysNode::NestedLoopJoin(join) => Kind::NestedLoopJoin(self.nested_loop(join)?),
            PhysNode::Union { inputs } => Kind::Union(pb::UnionNode {
                inputs: inputs
                    .iter()
                    .map(|i| self.node_index(i))
                    .collect::<Result<_>>()?,
            }),
            PhysNode::WriteFiles { input, write } => Kind::WriteFiles(pb::WriteFilesNode {
                input: self.node_index(input)?,
                write: write
                    .as_ref()
                    .map(|w| write_plan(w, &self.nested))
                    .transpose()?,
            }),
            PhysNode::TableWrite {
                input,
                table,
                request,
            } => Kind::TableWrite(self.table_write(input, table, request)?),
            PhysNode::Exchange(exchange) => Kind::Exchange(self.exchange(exchange)?),
            PhysNode::StreamExchange(e) => Kind::StreamExchange(pb::StreamExchangeNode {
                edge: e.edge.0,
                input: self.node_index(&e.input)?,
                keys: indexes(&e.keys),
                schema: flagged_schema_bytes(&e.schema, &self.nested),
            }),
            PhysNode::Expand {
                input,
                layout: l,
                projections,
                nullable,
                subqueries,
            } => Kind::Expand(pb::ExpandNode {
                input: self.node_index(input)?,
                layout: layout(l),
                projections: projections
                    .iter()
                    .map(|items| {
                        Ok(pb::ExpandProjection {
                            items: items.iter().map(|i| self.item(i)).collect::<Result<_>>()?,
                        })
                    })
                    .collect::<Result<_>>()?,
                nullable: nullable.clone(),
                subqueries: self.subqueries(subqueries)?,
            }),
        };
        Ok(pb::Node { kind: Some(kind) })
    }

    fn subqueries(&mut self, subqueries: &[SubqueryPlan]) -> Result<Vec<pb::SubqueryPlan>> {
        subqueries
            .iter()
            .map(|s| {
                Ok(pb::SubqueryPlan {
                    id: s.id.0,
                    kind: match s.kind {
                        SubqueryValueKind::Scalar => pb::SubqueryValueKind::Scalar,
                        SubqueryValueKind::Exists => pb::SubqueryValueKind::Exists,
                    } as i32,
                    data_type: arrow_bytes(&s.data_type, &self.nested),
                    plan: self.node_index(&s.plan)?,
                })
            })
            .collect()
    }

    fn item(&mut self, item: &ProjectItemPlan) -> Result<pb::ProjectItem> {
        use pb::project_item::Kind;
        Ok(pb::ProjectItem {
            kind: Some(match item {
                ProjectItemPlan::Column { index, name } => Kind::Column(pb::ProjectColumn {
                    index: *index as u64,
                    name: name.clone(),
                }),
                ProjectItemPlan::Expr { name, expr } => Kind::Expr(pb::ProjectExpr {
                    name: name.clone(),
                    expr: self.expr(expr)?,
                }),
                ProjectItemPlan::NullOf { index, name } => Kind::NullOf(pb::ProjectNullOf {
                    index: *index as u64,
                    name: name.clone(),
                }),
            }),
        })
    }

    pub(crate) fn aggregate(
        &self,
        input: &PhysNode,
        plan: &AggregatePlan,
    ) -> Result<pb::AggregateNode> {
        if plan
            .unsorted_map_keys_from
            .is_some_and(|k| k > plan.group_by.len())
        {
            return Err(CodecError::Unsupported(
                "an aggregate whose map-order boundary is past its keys".to_owned(),
            ));
        }
        Ok(pb::AggregateNode {
            input: self.node_index(input)?,
            group_by: indexes(&plan.group_by),
            aggregates: plan
                .aggregates
                .iter()
                .map(|a| aggregate_expr(a, &self.nested))
                .collect::<Result<_>>()?,
            distinct: plan.distinct.clone(),
            unsorted_map_keys_from: plan.unsorted_map_keys_from.map(|k| k as u64),
            output: match plan.output {
                AggregateOutput::Final => pb::AggregateOutput::Final,
                AggregateOutput::Partial => pb::AggregateOutput::Partial,
            } as i32,
            unique_keys: plan.unique_keys,
            sorted_key: plan.sorted_key.map(|k| k as u64),
        })
    }

    pub(crate) fn residual(&mut self, residual: Option<&Residual>) -> Result<Option<pb::Residual>> {
        residual
            .map(|r| {
                Ok(pb::Residual {
                    layout: layout(&r.layout),
                    conjuncts: r
                        .conjuncts
                        .iter()
                        .map(|c| self.expr(c))
                        .collect::<Result<_>>()?,
                })
            })
            .transpose()
    }

    fn hash_join(&mut self, join: &HashJoinPlan) -> Result<pb::HashJoinNode> {
        Ok(pb::HashJoinNode {
            probe: self.node_index(&join.probe)?,
            build: self.node_index(&join.build)?,
            join_type: join_type(join.join_type) as i32,
            probe_keys: indexes(&join.probe_keys),
            build_keys: indexes(&join.build_keys),
            null_safe: join.null_safe.clone(),
            residual: self.residual(join.residual.as_ref())?,
            runtime_filters: join.runtime_filters.iter().map(join_filter).collect(),
            distribution: distribution(join.distribution) as i32,
            single_match: join.single_match,
            distinct_build: join.distinct_build,
            select: join
                .select
                .as_ref()
                .map(|sel| self.probe_select(sel))
                .transpose()?,
        })
    }

    fn probe_select(&mut self, select: &ProbeSelect) -> Result<pb::ProbeSelect> {
        // The decoder reads an empty column list as no list, and refuses a
        // selection that selects nothing; the planner writes neither (a
        // probe has key columns), so the encoder refuses both too.
        if select.columns.as_ref().is_some_and(Vec::is_empty) {
            return Err(CodecError::Unsupported(
                "a probe selection with an empty column list".to_owned(),
            ));
        }
        if select.filter.is_none() && select.row_stage.is_none() {
            return Err(CodecError::Unsupported(
                "a probe selection that selects nothing".to_owned(),
            ));
        }
        Ok(pb::ProbeSelect {
            filter: select
                .filter
                .as_ref()
                .map(|f| {
                    Ok::<_, CodecError>(pb::ProbeFilter {
                        layout: layout(&f.layout),
                        predicate: self.expr(&f.predicate)?,
                    })
                })
                .transpose()?,
            row_stage: select.row_stage.as_ref().map(|r| pb::ProbeRowStage {
                scan: r.scan.0,
                columns: r
                    .columns
                    .iter()
                    .map(|c| pb::ProbeFilterColumn {
                        id: c.id.0,
                        column: c.column as u64,
                    })
                    .collect(),
            }),
            columns: select
                .columns
                .iter()
                .flatten()
                .map(|c| pb::ProbeColumn {
                    index: c.index as u64,
                    name: c.name.clone(),
                })
                .collect(),
        })
    }

    fn merge_join(&mut self, join: &SortMergeJoinPlan) -> Result<pb::SortMergeJoinNode> {
        Ok(pb::SortMergeJoinNode {
            probe: self.node_index(&join.probe)?,
            build: self.node_index(&join.build)?,
            join_type: join_type(join.join_type) as i32,
            probe_keys: indexes(&join.probe_keys),
            build_keys: indexes(&join.build_keys),
            null_safe: join.null_safe.clone(),
            residual: self.residual(join.residual.as_ref())?,
            single_match: join.single_match,
            as_of: match &join.as_of {
                None => None,
                Some(a) => Some(pb::AsOfMerge {
                    left_column: a.left_column as u64,
                    right_column: a.right_column as u64,
                    direction: match a.direction {
                        AsOfMergeDirection::Backward => pb::AsOfMergeDirection::Backward,
                        AsOfMergeDirection::Forward => pb::AsOfMergeDirection::Forward,
                    } as i32,
                    allow_exact: a.allow_exact,
                    distance: self.residual(a.distance.as_ref())?,
                    distance_on_every_pair: a.distance_on_every_pair,
                    sort: a.sort.map(|s| pb::AsOfSortColumns {
                        left: s.left as u64,
                        right: s.right as u64,
                        monotone: s.monotone,
                    }),
                    left_cast: self.residual(a.left_cast.as_ref())?,
                    right_cast: self.residual(a.right_cast.as_ref())?,
                    local_zone: a.local_zone.clone(),
                }),
            },
        })
    }

    fn nested_loop(&mut self, join: &NestedLoopPlan) -> Result<pb::NestedLoopJoinNode> {
        Ok(pb::NestedLoopJoinNode {
            probe: self.node_index(&join.probe)?,
            build: self.node_index(&join.build)?,
            join_type: join_type(join.join_type) as i32,
            residual: self.residual(join.residual.as_ref())?,
        })
    }

    fn exchange(&self, exchange: &ExchangePlan) -> Result<pb::ExchangeNode> {
        Ok(pb::ExchangeNode {
            id: exchange.id.0,
            input: self.node_index(&exchange.input)?,
            partitioning: Some(partitioning(&exchange.partitioning)),
            filters: exchange
                .filters
                .iter()
                .map(|f| exchange_filter(f, &self.nested))
                .collect(),
            schema: exchange
                .schema
                .as_deref()
                .map(|schema| flagged_schema_bytes(schema, &self.nested)),
        })
    }

    fn table_write(
        &mut self,
        input: &PhysNode,
        table: &Scan,
        request: &TableWriteRequest,
    ) -> Result<pb::TableWriteNode> {
        use pb::table_write_node::Request;
        let Scan {
            source,
            output,
            version,
            variant_requests,
        } = table;
        if !variant_requests.is_empty() {
            return Err(CodecError::Unsupported(
                "variant extractions on a written table".to_owned(),
            ));
        }
        let options = |o: &std::collections::BTreeMap<String, String>| {
            o.iter()
                .map(|(k, v)| map_entry(k, v))
                .collect::<Result<Vec<_>>>()
        };
        let request = match request {
            TableWriteRequest::Write(w) => {
                let (mode, filter) = match &w.mode {
                    WriteMode::Append => (pb::TableWriteMode::Append, None),
                    WriteMode::Truncate => (pb::TableWriteMode::Truncate, None),
                    WriteMode::OverwriteByFilter(f) => {
                        (pb::TableWriteMode::OverwriteByFilter, Some(self.expr(f)?))
                    }
                    WriteMode::OverwriteDynamic => (pb::TableWriteMode::OverwriteDynamic, None),
                    other => {
                        return Err(CodecError::Unsupported(format!("the write mode {other:?}")));
                    }
                };
                Request::Write(pb::TableWriteRequest {
                    mode: mode.into(),
                    filter,
                    table_name: w.table_name.clone(),
                    input_schema: flagged_schema_bytes(&w.input_schema, &self.nested),
                    options: options(&w.options)?,
                    write_id: w.write_id.clone(),
                    base: encode_base(&w.base)?,
                    read: encode_read(w.read.as_ref(), |f| self.expr(f))?,
                })
            }
            TableWriteRequest::RowLevel(r) => Request::RowLevel(pb::RowLevelWriteRequest {
                op: match r.op {
                    RowLevelOperation::Delete => pb::RowLevelOperation::Delete,
                    RowLevelOperation::Update => pb::RowLevelOperation::Update,
                    RowLevelOperation::Merge => pb::RowLevelOperation::Merge,
                    other => {
                        return Err(CodecError::Unsupported(format!(
                            "the row-level operation {other:?}"
                        )));
                    }
                }
                .into(),
                table_name: r.table_name.clone(),
                input_schema: flagged_schema_bytes(&r.input_schema, &self.nested),
                touched: r.touched.clone(),
                read_filter: r.read_filter.as_ref().map(|f| self.expr(f)).transpose()?,
                options: options(&r.options)?,
                write_id: r.write_id.clone(),
                base: encode_base(&r.base)?,
                read: encode_read(r.read.as_ref(), |f| self.expr(f))?,
            }),
        };
        Ok(pb::TableWriteNode {
            input: self.node_index(input)?,
            table: Some(pb::TableRef {
                source: Some(self.source(source)?),
                output: output
                    .iter()
                    .map(|c| bound_column(c, &self.nested))
                    .collect::<Result<_>>()?,
                version: version.map(|v| v.0),
            }),
            request: Some(request),
        })
    }

    pub(crate) fn scan(&mut self, node: &ScanNode) -> Result<pb::ScanNode> {
        if node.decided.is_some() {
            return Err(CodecError::Unsupported(
                "a Python data source in a distributed plan".to_owned(),
            ));
        }
        let Scan {
            source,
            output,
            version,
            variant_requests,
        } = &node.scan;
        let filter = node
            .filter
            .as_ref()
            .map(|f: &ScanFilter| {
                Ok(pb::ScanFilter {
                    layout: layout(&f.layout),
                    predicate: self.expr(&f.predicate)?,
                    exact: f.exact,
                })
            })
            .transpose()?;
        Ok(pb::ScanNode {
            id: node.id.0,
            source: Some(self.source(source)?),
            output: output
                .iter()
                .map(|c| bound_column(c, &self.nested))
                .collect::<Result<_>>()?,
            version: version.map(|v| v.0),
            projection: node.projection.iter().map(column_path).collect(),
            filter,
            runtime_filters: node
                .runtime_filters
                .iter()
                .map(|f| scan_filter(f, &self.nested))
                .collect(),
            row_stage: Some(row_stage(&node.row_stage)),
            row_id: node.row_id,
            variant_requests: variant_requests
                .iter()
                .map(|r| crate::encode_variant::variant_request(r, &self.nested))
                .collect::<Result<_>>()?,
        })
    }

    /// The index of `root`'s entry in the expression table, writing it and
    /// the entries below it first.
    fn expr(&mut self, root: &Arc<Expr>) -> Result<u32> {
        let mut stack = vec![(root, false)];
        while let Some((e, ready)) = stack.pop() {
            let key = Arc::as_ptr(e);
            if self.expr_ids.contains_key(&key) {
                continue;
            }
            if ready {
                let message = self.expr_message(e)?;
                self.expr_ids.insert(key, index(self.exprs.len())?);
                self.exprs.push(message);
            } else {
                stack.push((e, true));
                e.for_each_child(&mut |c| stack.push((c, false)));
            }
        }
        Ok(self.expr_ids[&Arc::as_ptr(root)])
    }

    /// The index of an expression whose entry is already written.
    fn child(&self, e: &Arc<Expr>) -> u32 {
        self.expr_ids[&Arc::as_ptr(e)]
    }

    fn expr_message(&self, e: &Expr) -> Result<pb::Expr> {
        use pb::expr::Kind;
        let kind = match &e.node {
            ExprNode::Literal(l) => Kind::Literal(literal(l, &self.nested)?),
            ExprNode::Cast { expr, to, mode } => Kind::Cast(pb::Cast {
                expr: self.child(expr),
                to: Some(spark_type(to, &self.nested)?),
                mode: match mode {
                    CastMode::Legacy => pb::CastMode::Legacy,
                    CastMode::Ansi => pb::CastMode::Ansi,
                    CastMode::Try => pb::CastMode::Try,
                    _ => return Err(unresolved("a cast without a mode")),
                } as i32,
            }),
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                Kind::Column(bound_column(c, &self.nested)?)
            }
            ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) => {
                Kind::OuterColumn(bound_column(c, &self.nested)?)
            }
            ExprNode::Lambda { params, body } => Kind::Lambda(pb::Lambda {
                params: params
                    .iter()
                    .map(|p| bound_column(p, &self.nested))
                    .collect::<Result<_>>()?,
                body: self.child(body),
            }),
            ExprNode::Resolved(ResolvedExpr::LambdaVar(c)) => {
                Kind::LambdaVar(bound_column(c, &self.nested)?)
            }
            ExprNode::Resolved(ResolvedExpr::Function(f)) => Kind::Function(self.function(f)?),
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                Kind::Alias(pb::AliasExpr {
                    expr: self.child(expr),
                    output: Some(bound_column(output, &self.nested)?),
                })
            }
            ExprNode::Resolved(ResolvedExpr::EvalMode {
                ansi,
                expr,
                data_type,
                nullable,
            }) => Kind::EvalMode(pb::EvalModeExpr {
                expr: self.child(expr),
                ansi: *ansi,
                data_type: Some(spark_type(data_type, &self.nested)?),
                nullable: *nullable,
            }),
            ExprNode::Resolved(ResolvedExpr::FinalizeState {
                function,
                columns,
                raw_type,
            }) => Kind::FinalizeState(pb::FinalizeStateExpr {
                function: Some(self.function(function)?),
                columns: columns.iter().map(|c| self.child(c)).collect(),
                raw_type: Some(spark_type(raw_type, &self.nested)?),
            }),
            ExprNode::Resolved(ResolvedExpr::Field {
                base,
                ordinal,
                name,
                data_type,
                nullable,
            }) => Kind::Field(pb::FieldExpr {
                base: self.child(base),
                ordinal: u32::try_from(*ordinal).map_err(|_| unresolved("a field ordinal"))?,
                name: name.clone(),
                data_type: Some(spark_type(data_type, &self.nested)?),
                nullable: *nullable,
            }),
            ExprNode::Column(_) => return Err(unresolved("an unresolved column")),
            ExprNode::Star(_) => return Err(unresolved("an unresolved star")),
            ExprNode::Function(_) => return Err(unresolved("an unresolved function call")),
            ExprNode::Alias { .. } => return Err(unresolved("an unresolved alias")),
            ExprNode::Subquery { .. } => return Err(unresolved("a subquery expression")),
            _ => return Err(unresolved("an expression kind this version does not know")),
        };
        Ok(pb::Expr {
            origin: origin(e.origin),
            kind: Some(kind),
        })
    }

    /// A Python relation node's UDF, frame sides and declared result.
    fn python_relation(
        &self,
        r: &krishiv_exec::physical::PythonRelationPlan,
    ) -> Result<pb::PythonRelation> {
        Ok(pb::PythonRelation {
            udf: Some(pb::PythonUdfFunction {
                name: r.udf.name.clone(),
                version: u64::from(r.udf.version),
                eval_type: r.udf.eval_type.code(),
                thread_safe: r.udf.thread_safe,
            }),
            deterministic: r.udf.deterministic,
            sides: r
                .sides
                .iter()
                .map(|s| {
                    Ok(pb::PythonFrameSide {
                        columns: indexes(&s.columns),
                        names: s.names.clone(),
                        types: s
                            .types
                            .iter()
                            .map(|t| spark_type(t, &self.nested))
                            .collect::<Result<_>>()?,
                    })
                })
                .collect::<Result<_>>()?,
            output: r
                .output
                .iter()
                .map(|c| {
                    Ok(pb::PythonOutputColumn {
                        name: c.name.clone(),
                        data_type: Some(spark_type(&c.data_type, &self.nested)?),
                        nullable: c.nullable,
                    })
                })
                .collect::<Result<_>>()?,
        })
    }

    fn function(&self, f: &ResolvedFunction) -> Result<pb::Function> {
        let id = match &f.id {
            FunctionId::Builtin(b) => pb::function::Id::Builtin(b.name().to_owned()),
            FunctionId::Registry { name, id } => pb::function::Id::Registry(pb::RegistryFunction {
                name: name.clone(),
                id: *id,
            }),
            FunctionId::Udf { name, version } => pb::function::Id::Udf(pb::UdfFunction {
                name: name.clone(),
                version: u64::from(*version),
            }),
            FunctionId::PythonUdf {
                name,
                version,
                eval_type,
                thread_safe,
            } => pb::function::Id::PythonUdf(pb::PythonUdfFunction {
                name: name.clone(),
                version: u64::from(*version),
                eval_type: eval_type.code(),
                thread_safe: *thread_safe,
            }),
            _ => return Err(unresolved("a function identity this version does not know")),
        };
        Ok(pb::Function {
            id: Some(id),
            kind: match f.kind {
                FunctionKind::Scalar => pb::FunctionKind::Scalar,
                FunctionKind::Aggregate => pb::FunctionKind::Aggregate,
                FunctionKind::Window => pb::FunctionKind::Window,
                FunctionKind::Generator => pb::FunctionKind::Generator,
                _ => return Err(unresolved("a function kind this version does not know")),
            } as i32,
            args: f.args.iter().map(|a| self.child(a)).collect(),
            distinct: f.distinct,
            filter: f.filter.as_ref().map(|a| self.child(a)),
            data_type: Some(spark_type(&f.data_type, &self.nested)?),
            nullable: f.nullable,
            deterministic: f.deterministic,
        })
    }
}

fn unresolved(what: &str) -> CodecError {
    CodecError::Unsupported(format!(
        "{what} (a physical plan holds resolved expressions)"
    ))
}

fn origin(o: Origin) -> Option<pb::Origin> {
    (o != Origin::UNKNOWN).then(|| pb::Origin {
        plan_id: o.plan_id.map(|p| p.0),
        sql: o.sql.map(|(source, span)| pb::SqlSpan {
            source: source.0,
            start: span.start,
            end: span.end,
        }),
    })
}

pub(crate) fn bound_column(c: &BoundColumn, nested: &Cell<bool>) -> Result<pb::BoundColumn> {
    Ok(pb::BoundColumn {
        id: c.id.0,
        name: c.name.clone(),
        data_type: Some(spark_type(&c.data_type, nested)?),
        nullable: c.nullable,
    })
}

pub(crate) fn column_path(p: &ColumnPath) -> pb::ColumnPath {
    pb::ColumnPath { parts: p.0.clone() }
}

fn fetch_slot(s: &FetchSlot) -> pb::FetchSlot {
    use pb::fetch_slot::Kind;
    pb::FetchSlot {
        kind: Some(match *s {
            FetchSlot::Input(i) => Kind::Input(i as u64),
            FetchSlot::Fetched(i) => Kind::Fetched(i as u64),
        }),
    }
}

fn sort_key(k: &SortKey) -> pb::SortKey {
    pb::SortKey {
        column: k.column as u64,
        descending: k.descending,
        nulls_first: k.nulls_first,
    }
}

fn join_type(t: JoinType) -> pb::JoinType {
    match t {
        JoinType::Inner => pb::JoinType::Inner,
        JoinType::LeftOuter => pb::JoinType::LeftOuter,
        JoinType::LeftSemi => pb::JoinType::LeftSemi,
        JoinType::LeftAnti => pb::JoinType::LeftAnti,
        JoinType::NullAwareAnti => pb::JoinType::NullAwareAnti,
        JoinType::Existence => pb::JoinType::Existence,
        JoinType::RightSemi => pb::JoinType::RightSemi,
        JoinType::RightAnti => pb::JoinType::RightAnti,
        JoinType::RightOuter => pb::JoinType::RightOuter,
        JoinType::FullOuter => pb::JoinType::FullOuter,
    }
}

fn distribution(d: JoinDistribution) -> pb::JoinDistribution {
    match d {
        JoinDistribution::Broadcast => pb::JoinDistribution::Broadcast,
        JoinDistribution::Partitioned => pb::JoinDistribution::Partitioned,
    }
}

fn partitioning(p: &Partitioning) -> pb::Partitioning {
    use pb::partitioning::Kind;
    pb::Partitioning {
        kind: Some(match p {
            Partitioning::Hash { keys, scheme } => Kind::Hash(pb::HashPartitioning {
                keys: indexes(keys),
                scheme: match scheme {
                    HashScheme::Unpinned => pb::HashScheme::Unpinned,
                    HashScheme::KeyGroupV1 => pb::HashScheme::KeyGroupV1,
                }
                .into(),
            }),
            Partitioning::Single => Kind::Single(pb::Empty {}),
            Partitioning::Broadcast => Kind::Broadcast(pb::Empty {}),
            Partitioning::RoundRobin => Kind::RoundRobin(pb::Empty {}),
            Partitioning::Range { keys } => Kind::Range(pb::RangePartitioning {
                keys: keys.iter().map(sort_key).collect(),
            }),
        }),
    }
}

fn row_stage(s: &RowStageSettings) -> pb::RowStageSettings {
    pb::RowStageSettings {
        min_rows: s.min_rows,
        max_pass_rate: s.max_pass_rate,
    }
}

fn window_function(f: &WindowFunctionPlan, nested: &Cell<bool>) -> Result<pb::WindowFunctionPlan> {
    use pb::window_function_plan::Function;
    let function = match &f.function {
        WindowFunction::RowNumber => Function::RowNumber(pb::Empty {}),
        WindowFunction::Rank => Function::Rank(pb::Empty {}),
        WindowFunction::DenseRank => Function::DenseRank(pb::Empty {}),
        WindowFunction::PercentRank => Function::PercentRank(pb::Empty {}),
        WindowFunction::CumeDist => Function::CumeDist(pb::Empty {}),
        WindowFunction::Ntile(buckets) => Function::Ntile(*buckets),
        WindowFunction::Aggregate(a) => Function::Aggregate(aggregate_expr(a, nested)?),
        WindowFunction::Offset {
            input,
            offset,
            default,
            ignore_nulls,
            data_type,
        } => Function::OffsetValue(pb::OffsetFunction {
            input: *input as u64,
            offset: *offset,
            default: default.map(|c| c as u64),
            ignore_nulls: *ignore_nulls,
            data_type: arrow_bytes(data_type, nested),
        }),
        WindowFunction::NthValue {
            input,
            n,
            ignore_nulls,
            data_type,
        } => Function::NthValue(pb::NthValueFunction {
            input: *input as u64,
            n: *n,
            ignore_nulls: *ignore_nulls,
            data_type: arrow_bytes(data_type, nested),
        }),
        WindowFunction::CounterDiff {
            counter,
            start_time,
            data_type,
        } => Function::CounterDiff(pb::CounterDiffFunction {
            counter: *counter as u64,
            start_time: start_time.map(|c| c as u64),
            data_type: arrow_bytes(data_type, nested),
        }),
    };
    let offset = |b: FrameBound| match b {
        FrameBound::Offset(k) => k,
        _ => 0,
    };
    Ok(pb::WindowFunctionPlan {
        function: Some(function),
        frame: Some(pb::WindowFrame {
            units: match f.frame.units {
                FrameUnits::Rows => pb::FrameUnits::Rows,
                FrameUnits::Range => pb::FrameUnits::Range,
            } as i32,
            lower: frame_bound(f.frame.lower)? as i32,
            upper: frame_bound(f.frame.upper)? as i32,
            lower_offset: offset(f.frame.lower),
            upper_offset: offset(f.frame.upper),
            lower_range: range_payload(f.frame.lower),
            upper_range: range_payload(f.frame.upper),
        }),
        filter: f.filter.map(|c| c as u64),
        name: f.name.clone(),
    })
}

/// A `RANGE` value bound's distance: 16 big-endian bytes for an integer, 8 for a float's bits, 4 for a month count, 8 for a day-time
/// interval's microseconds; empty
/// for any other bound.
fn range_payload(b: FrameBound) -> Vec<u8> {
    match b {
        FrameBound::RangeInt(v) => v.to_be_bytes().to_vec(),
        FrameBound::RangeFloat(bits) => bits.to_be_bytes().to_vec(),
        FrameBound::RangeMonths(m) => m.to_be_bytes().to_vec(),
        FrameBound::RangeDayTime(us) => us.to_be_bytes().to_vec(),
        _ => Vec::new(),
    }
}

fn frame_bound(b: FrameBound) -> Result<pb::FrameBound> {
    match b {
        FrameBound::UnboundedPreceding => Ok(pb::FrameBound::UnboundedPreceding),
        FrameBound::CurrentRow => Ok(pb::FrameBound::CurrentRow),
        FrameBound::UnboundedFollowing => Ok(pb::FrameBound::UnboundedFollowing),
        FrameBound::Offset(_) => Ok(pb::FrameBound::Offset),
        FrameBound::RangeInt(_) => Ok(pb::FrameBound::RangeInt),
        FrameBound::RangeFloat(_) => Ok(pb::FrameBound::RangeFloat),
        FrameBound::RangeMonths(_) => Ok(pb::FrameBound::RangeMonths),
        FrameBound::RangeDayTime(_) => Ok(pb::FrameBound::RangeDayTime),
        // `FrameBound` is `#[non_exhaustive]`: a bound added later needs a
        // codec change, not a silently wrong frame.
        _ => Err(CodecError::Unsupported(
            "a window frame bound the format does not know".to_owned(),
        )),
    }
}

/// `schema` as Arrow IPC bytes. The feature walk classifies a schema field by field, so the
/// encoder's nested-types flag follows its fields too.
fn flagged_schema_bytes(schema: &arrow_schema::Schema, nested: &Cell<bool>) -> Vec<u8> {
    if schema
        .fields()
        .iter()
        .any(|f| arrow_type_is_nested(f.data_type()))
    {
        nested.set(true);
    }
    schema_bytes(schema)
}

fn aggregate_expr(a: &AggregateExpr, nested: &Cell<bool>) -> Result<pb::AggregateExpr> {
    let mut expr = aggregate_function(a, nested)?;
    if let Some(f) = &a.element {
        expr.result_element =
            flagged_schema_bytes(&arrow_schema::Schema::new(vec![Arc::clone(f)]), nested);
    }
    Ok(expr)
}

fn aggregate_function(a: &AggregateExpr, nested: &Cell<bool>) -> Result<pb::AggregateExpr> {
    // The decoder refuses what the analyzer and planner never produce, so the
    // encoder refuses it too instead of writing a plan that cannot be read.
    let bad_percentages = |ps: &[f64]| {
        ps.iter()
            .any(|p| !p.is_finite() || !(0.0..=1.0).contains(p))
    };
    let invalid = match &a.function {
        AggregateFunction::Percentile { percentages, .. }
        | AggregateFunction::PercentileDisc { percentages, .. } => bad_percentages(percentages),
        AggregateFunction::PercentileApprox {
            percentages,
            accuracy,
            ..
        } => *accuracy <= 0 || bad_percentages(percentages),
        AggregateFunction::ApproxCountDistinct { p } => !(4..=30).contains(p),
        AggregateFunction::HistogramNumeric { nb } => *nb < 2,
        f => crate::encode_sketch::bad_parameter(f),
    };
    if invalid {
        return Err(CodecError::Unsupported(
            "a percentile aggregate with parameters out of range".to_owned(),
        ));
    }
    let (function, ignore_nulls) = match &a.function {
        AggregateFunction::Count => (pb::AggregateFunction::Count, false),
        AggregateFunction::Sum => (pb::AggregateFunction::Sum, false),
        AggregateFunction::Avg => (pb::AggregateFunction::Avg, false),
        AggregateFunction::Min => (pb::AggregateFunction::Min, false),
        AggregateFunction::Max => (pb::AggregateFunction::Max, false),
        AggregateFunction::First { ignore_nulls } => (pb::AggregateFunction::First, *ignore_nulls),
        AggregateFunction::Last { ignore_nulls } => (pb::AggregateFunction::Last, *ignore_nulls),
        AggregateFunction::CollectList => (pb::AggregateFunction::CollectList, false),
        AggregateFunction::CollectSet => (pb::AggregateFunction::CollectSet, false),
        AggregateFunction::VectorSum => (pb::AggregateFunction::VectorSum, false),
        AggregateFunction::VectorAvg => (pb::AggregateFunction::VectorAvg, false),
        AggregateFunction::BitmapConstructAgg => (pb::AggregateFunction::BitmapConstructAgg, false),
        AggregateFunction::BitmapOrAgg => (pb::AggregateFunction::BitmapOrAgg, false),
        AggregateFunction::BitmapAndAgg => (pb::AggregateFunction::BitmapAndAgg, false),
        AggregateFunction::BitAnd => (pb::AggregateFunction::BitAnd, false),
        AggregateFunction::BitOr => (pb::AggregateFunction::BitOr, false),
        AggregateFunction::BitXor => (pb::AggregateFunction::BitXor, false),
        AggregateFunction::RegrCount => (pb::AggregateFunction::RegrCount, false),
        AggregateFunction::RegrAvgx => (pb::AggregateFunction::RegrAvgx, false),
        AggregateFunction::RegrAvgy => (pb::AggregateFunction::RegrAvgy, false),
        AggregateFunction::RegrSxx => (pb::AggregateFunction::RegrSxx, false),
        AggregateFunction::RegrSyy => (pb::AggregateFunction::RegrSyy, false),
        AggregateFunction::RegrSxy => (pb::AggregateFunction::RegrSxy, false),
        AggregateFunction::RegrSlope => (pb::AggregateFunction::RegrSlope, false),
        AggregateFunction::RegrIntercept => (pb::AggregateFunction::RegrIntercept, false),
        AggregateFunction::RegrR2 => (pb::AggregateFunction::RegrR2, false),
        AggregateFunction::Mode => (pb::AggregateFunction::Mode, false),
        AggregateFunction::ModeMin => (pb::AggregateFunction::ModeMin, false),
        AggregateFunction::ModeMax => (pb::AggregateFunction::ModeMax, false),
        AggregateFunction::ListAgg { delimiter, orders } => {
            return Ok(pb::AggregateExpr {
                function: pb::AggregateFunction::Listagg as i32,
                ignore_nulls: false,
                args: indexes(&a.args),
                input: match a.input {
                    AggInput::Raw => pb::AggregateInput::Raw,
                    AggInput::State => pb::AggregateInput::State,
                } as i32,
                arg_type: arrow_bytes(&a.arg_type, nested),
                name: a.name.clone(),
                mask: a.mask.map(|m| m as u64),
                listagg_delimiter: delimiter.clone(),
                listagg_desc: orders.iter().map(|&(desc, _)| desc).collect(),
                listagg_nulls_first: orders.iter().map(|&(_, nulls)| nulls).collect(),
                ..Default::default()
            });
        }
        AggregateFunction::TrySum => (pb::AggregateFunction::TrySum, false),
        AggregateFunction::TryAvg => (pb::AggregateFunction::TryAvg, false),
        AggregateFunction::Percentile {
            percentages,
            array,
            reverse,
        } => {
            return Ok(percentile_expr(
                pb::AggregateFunction::Percentile,
                percentages,
                *array,
                *reverse,
                0,
                false,
                0,
                a,
                nested,
            ));
        }
        AggregateFunction::PercentileApprox {
            percentages,
            array,
            accuracy,
        } => {
            return Ok(percentile_expr(
                pb::AggregateFunction::PercentileApprox,
                percentages,
                *array,
                false,
                *accuracy,
                false,
                0,
                a,
                nested,
            ));
        }
        AggregateFunction::PercentileDisc {
            percentages,
            array,
            reverse,
            legacy,
        } => {
            return Ok(percentile_expr(
                pb::AggregateFunction::PercentileDisc,
                percentages,
                *array,
                *reverse,
                0,
                *legacy,
                0,
                a,
                nested,
            ));
        }
        AggregateFunction::HistogramNumeric { nb } => {
            let mut e = percentile_expr(
                pb::AggregateFunction::HistogramNumeric,
                &[],
                false,
                false,
                0,
                false,
                0,
                a,
                nested,
            );
            e.histogram_bins = *nb;
            return Ok(e);
        }
        AggregateFunction::ApproxCountDistinct { p } => {
            return Ok(percentile_expr(
                pb::AggregateFunction::ApproxCountDistinct,
                &[],
                false,
                false,
                0,
                false,
                *p,
                a,
                nested,
            ));
        }
        AggregateFunction::HllSketchAgg { .. }
        | AggregateFunction::HllUnionAgg { .. }
        | AggregateFunction::ThetaSketchAgg { .. }
        | AggregateFunction::ThetaUnionAgg { .. }
        | AggregateFunction::ThetaIntersectionAgg
        | AggregateFunction::KllSketchAgg { .. }
        | AggregateFunction::KllMergeAgg { .. }
        | AggregateFunction::TupleSketchAgg { .. }
        | AggregateFunction::TupleUnionAgg { .. }
        | AggregateFunction::TupleIntersectionAgg { .. }
        | AggregateFunction::CountMinSketch { .. }
        | AggregateFunction::ApproxTopK { .. }
        | AggregateFunction::ApproxTopKAccumulate { .. }
        | AggregateFunction::ApproxTopKCombine { .. } => {
            return Ok(crate::encode_sketch::sketch_expr(a, nested));
        }
        AggregateFunction::StddevSamp => (pb::AggregateFunction::StddevSamp, false),
        AggregateFunction::StddevPop => (pb::AggregateFunction::StddevPop, false),
        AggregateFunction::VarSamp => (pb::AggregateFunction::VarSamp, false),
        AggregateFunction::VarPop => (pb::AggregateFunction::VarPop, false),
        AggregateFunction::Skewness => (pb::AggregateFunction::Skewness, false),
        AggregateFunction::Kurtosis => (pb::AggregateFunction::Kurtosis, false),
        AggregateFunction::Corr => (pb::AggregateFunction::Corr, false),
        AggregateFunction::CovarSamp => (pb::AggregateFunction::CovarSamp, false),
        AggregateFunction::CovarPop => (pb::AggregateFunction::CovarPop, false),
        AggregateFunction::AnyValue { ignore_nulls } => {
            (pb::AggregateFunction::AnyValue, *ignore_nulls)
        }
        AggregateFunction::MaxByKeyFirst => (pb::AggregateFunction::MaxByKeyFirst, false),
        AggregateFunction::MinByKeyFirst => (pb::AggregateFunction::MinByKeyFirst, false),
        AggregateFunction::MaxBy => (pb::AggregateFunction::MaxBy, false),
        AggregateFunction::MinBy => (pb::AggregateFunction::MinBy, false),
        AggregateFunction::Udf(call) => {
            return Ok(pb::AggregateExpr {
                function: pb::AggregateFunction::Udf as i32,
                args: indexes(&a.args),
                input: match a.input {
                    AggInput::Raw => pb::AggregateInput::Raw,
                    AggInput::State => pb::AggregateInput::State,
                } as i32,
                arg_type: arrow_bytes(&a.arg_type, nested),
                name: a.name.clone(),
                mask: a.mask.map(|m| m as u64),
                udaf: Some(Box::new(udaf_call(call, nested)?)),
                ..Default::default()
            });
        }
    };
    Ok(pb::AggregateExpr {
        function: function as i32,
        ignore_nulls,
        args: indexes(&a.args),
        input: match a.input {
            AggInput::Raw => pb::AggregateInput::Raw,
            AggInput::State => pb::AggregateInput::State,
        } as i32,
        arg_type: arrow_bytes(&a.arg_type, nested),
        name: a.name.clone(),
        mask: a.mask.map(|m| m as u64),
        ..Default::default()
    })
}

/// The call of an aggregate UDF; `nested` is set when an argument, state
/// or result type is an array, map or struct.
fn udaf_call(call: &UdafCall, nested: &Cell<bool>) -> Result<pb::UdafCall> {
    let fields = |fs: &[arrow_schema::Field]| {
        if fs.iter().any(|f| arrow_type_is_nested(f.data_type())) {
            nested.set(true);
        }
        schema_bytes(&arrow_schema::Schema::new(fs.to_vec()))
    };
    Ok(pb::UdafCall {
        name: call.name.clone(),
        version: u64::from(call.version),
        args: fields(&call.args),
        arg_types: call
            .arg_types
            .iter()
            .map(|t| spark_type(t, nested))
            .collect::<Result<_>>()?,
        result: Some(spark_type(&call.result, nested)?),
        nullable: call.nullable,
        state: fields(&call.state),
    })
}

/// An [`AggregateExpr`] of the percentile family or `approx_count_distinct`,
/// with its folded parameters.
#[expect(
    clippy::too_many_arguments,
    reason = "one call site, every folded parameter"
)]
pub(crate) fn percentile_expr(
    function: pb::AggregateFunction,
    percentages: &[f64],
    array: bool,
    reverse: bool,
    accuracy: i64,
    legacy: bool,
    precision: u32,
    a: &AggregateExpr,
    nested: &Cell<bool>,
) -> pb::AggregateExpr {
    pb::AggregateExpr {
        function: function as i32,
        ignore_nulls: false,
        args: indexes(&a.args),
        input: match a.input {
            AggInput::Raw => pb::AggregateInput::Raw,
            AggInput::State => pb::AggregateInput::State,
        } as i32,
        arg_type: arrow_bytes(&a.arg_type, nested),
        name: a.name.clone(),
        percentages: percentages.to_vec(),
        percentile_array: array,
        percentile_reverse: reverse,
        percentile_accuracy: accuracy,
        percentile_legacy: legacy,
        hll_precision: precision,
        mask: a.mask.map(|m| m as u64),
        ..Default::default()
    }
}

fn read_source_as(
    source: &ReadSource,
    nested: &Cell<bool>,
    identity: bool,
) -> Result<pb::ReadSource> {
    use pb::read_source::Kind;
    let option = |key: &str, value: &OptionValue| match value {
        OptionValue::Secret(SecretValue::Inline(_)) | OptionValue::Url(_) if identity => {
            // No kind: never a value an encoded plan holds.
            Ok(pb::OptionValue { kind: None })
        }
        _ => option(key, value),
    };
    let schema_type = |s: &Option<krishiv_types::StructType>| {
        s.as_ref()
            .map(|s| spark_type(&DataType::Struct(s.clone()), nested))
            .transpose()
    };
    let options = |options: &std::collections::BTreeMap<String, OptionValue>| {
        options
            .iter()
            .map(|(k, v)| Ok((k.clone(), option(k, v)?)))
            .collect::<Result<_>>()
    };
    // A time travel clause has no codec feature yet (ADR 0040): refused, never read at the current version.
    if matches!(
        source,
        ReadSource::Table {
            time_travel: Some(_),
            ..
        } | ReadSource::Files {
            time_travel: Some(_),
            ..
        }
    ) {
        return Err(CodecError::Unsupported(
            "a read with a time travel clause".to_owned(),
        ));
    }
    let kind = match source {
        ReadSource::Table {
            time_travel: _,
            name,
            options: o,
        } => Kind::Table(pb::TableSource {
            name: name.clone(),
            options: options(o)?,
        }),
        ReadSource::Files {
            format,
            paths,
            options: o,
            schema,
            ..
        } => Kind::Files(pb::FilesSource {
            format: format.clone(),
            paths: paths
                .iter()
                .map(|p| option("path", p))
                .collect::<Result<_>>()?,
            options: options(o)?,
            // Written only when declared: a plan that infers keeps its bytes.
            schema: schema_type(schema)?,
        }),
        ReadSource::Local(l) => Kind::Local(pb::LocalSource {
            hash: l.relation().hash.as_bytes().to_vec(),
            schema: flagged_schema_bytes(l.schema(), nested),
            rows: l.rows(),
            batches: l.batches() as u64,
            bytes: l.bytes(),
        }),
        ReadSource::Connector {
            name,
            options: o,
            user_schema,
            ..
        } if identity => Kind::Files(pb::FilesSource {
            // `:` keeps it apart from a file format of the same name.
            format: format!("connector:{name}"),
            paths: Vec::new(),
            options: options(o)?,
            schema: schema_type(user_schema)?,
        }),
        ReadSource::Connector { name, .. } => {
            return Err(CodecError::ConnectorUnavailable {
                connector: name.clone(),
            });
        }
        _ => {
            return Err(CodecError::Unsupported(
                "a read source this version does not know".to_owned(),
            ));
        }
    };
    Ok(pb::ReadSource { kind: Some(kind) })
}

/// A file write as plan data.
fn write_plan(write: &WritePlan, nested: &Cell<bool>) -> Result<pb::WritePlan> {
    Ok(pb::WritePlan {
        format: write.format.clone(),
        options: write
            .options
            .iter()
            .map(|(k, v)| Ok((k.clone(), option(k, v)?)))
            .collect::<Result<_>>()?,
        store: write.store.clone(),
        dir: write.dir.clone(),
        job_uuid: write.job_uuid.clone(),
        max_records_per_file: write.max_records_per_file,
        target_file_bytes: write.target_file_bytes,
        partition_by: indexes(&write.partition_by),
        column_types: write
            .column_types
            .iter()
            .map(|(column, t)| {
                Ok(pb::WriteColumnType {
                    column: *column as u64,
                    data_type: Some(spark_type(t, nested)?),
                })
            })
            .collect::<Result<_>>()?,
        bucket: write.bucket.as_ref().map(|b| pb::WriteBucket {
            column: b.column as u64,
            sort_by: indexes(&b.sort_by),
        }),
    })
}

/// One entry of an options map literal. Its entries are a call's options,
/// classified as a source's are: an inline secret or a URL with credentials
/// is refused (ADR 0038), and a literal cannot hold a secret reference.
fn map_entry(key: &str, value: &str) -> Result<pb::MapLiteralEntry> {
    match OptionValue::from_user(key, value) {
        OptionValue::Plain(value) => Ok(pb::MapLiteralEntry {
            key: key.to_owned(),
            value,
        }),
        OptionValue::Secret(_) => Err(CodecError::Unsupported(format!(
            "the option `{key}` is an inline secret (use a secret reference)"
        ))),
        OptionValue::Url(_) => Err(CodecError::Unsupported(format!(
            "the option `{key}` is a URL with credentials (use a secret reference)"
        ))),
    }
}

/// A plan carries plain text and `secret(scope, key)` references only.
fn option(key: &str, value: &OptionValue) -> Result<pb::OptionValue> {
    use pb::option_value::Kind;
    let kind = match value {
        OptionValue::Plain(s) => Kind::Plain(s.clone()),
        OptionValue::Secret(SecretValue::Reference { scope, key }) => Kind::Secret(pb::SecretRef {
            scope: scope.clone(),
            key: key.clone(),
        }),
        OptionValue::Secret(SecretValue::Inline(_)) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is an inline secret (use a secret reference)"
            )));
        }
        OptionValue::Url(_) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is a URL with credentials (use a secret reference)"
            )));
        }
    };
    Ok(pb::OptionValue { kind: Some(kind) })
}

/// The IPC bytes of the Arrow type `t`; `nested` is set when it is or holds an
/// array, map or struct.
pub(crate) fn arrow_bytes(t: &arrow_schema::DataType, nested: &Cell<bool>) -> Vec<u8> {
    if arrow_type_is_nested(t) {
        nested.set(true);
    }
    type_bytes(t)
}

/// `t`; `nested` is set when it is an array, map or struct.
pub(crate) fn spark_type(t: &DataType, nested: &Cell<bool>) -> Result<pb::DataType> {
    use pb::data_type::Kind;
    if t.is_nested() {
        nested.set(true);
        // Spark's JSON form keeps nullability and metadata; its depth is
        // what a reader accepts.
        if t.nesting_depth() > DataType::MAX_NESTING_DEPTH {
            return Err(CodecError::Unsupported(format!(
                "a type nested more than {} levels deep",
                DataType::MAX_NESTING_DEPTH
            )));
        }
        return Ok(pb::DataType {
            kind: Kind::Nested as i32,
            json: t.json(),
            ..pb::DataType::default()
        });
    }
    let (kind, precision, scale, srid) = match t {
        DataType::Null => (Kind::Null, 0, 0, 0),
        DataType::Boolean => (Kind::Boolean, 0, 0, 0),
        DataType::Byte => (Kind::Byte, 0, 0, 0),
        DataType::Short => (Kind::Short, 0, 0, 0),
        DataType::Integer => (Kind::Integer, 0, 0, 0),
        DataType::Long => (Kind::Long, 0, 0, 0),
        DataType::Float => (Kind::Float, 0, 0, 0),
        DataType::Double => (Kind::Double, 0, 0, 0),
        // The display-only `UTF8_BINARY` marker travels as plain STRING (ADR 0043, update
        // 2026-11-07): it changes the printed type name only.
        DataType::String => (Kind::String, 0, 0, 0),
        DataType::CollatedString(c) if c.is_utf8_binary() => (Kind::String, 0, 0, 0),
        DataType::Binary => (Kind::Binary, 0, 0, 0),
        DataType::Decimal(d) => (
            Kind::Decimal,
            u32::from(d.precision()),
            u32::from(d.scale()),
            0,
        ),
        DataType::Date => (Kind::Date, 0, 0, 0),
        DataType::Timestamp => (Kind::Timestamp, 0, 0, 0),
        DataType::TimestampNtz => (Kind::TimestampNtz, 0, 0, 0),
        DataType::Time { precision } => (Kind::Time, u32::from(*precision), 0, 0),
        DataType::TimestampNanos { precision } => {
            (Kind::TimestampNanos, u32::from(*precision), 0, 0)
        }
        DataType::TimestampNtzNanos { precision } => {
            (Kind::TimestampNtzNanos, u32::from(*precision), 0, 0)
        }
        DataType::Geometry { srid } => (Kind::Geometry, 0, 0, srid.to_i32()),
        DataType::Geography { srid } => (Kind::Geography, 0, 0, srid.to_i32()),
        DataType::Variant => (Kind::Variant, 0, 0, 0),
        DataType::YearMonthInterval { start, end } => {
            return Ok(pb::DataType {
                kind: Kind::YearMonthInterval as i32,
                ym_start: year_month_field(*start) as i32,
                ym_end: year_month_field(*end) as i32,
                ..pb::DataType::default()
            });
        }
        DataType::DayTimeInterval { start, end } => {
            return Ok(pb::DataType {
                kind: Kind::DayTimeInterval as i32,
                dt_start: day_time_field(*start) as i32,
                dt_end: day_time_field(*end) as i32,
                ..pb::DataType::default()
            });
        }
        DataType::CalendarInterval => (Kind::CalendarInterval, 0, 0, 0),
        DataType::Udt(u) => {
            // Spark's JSON form: the class names and the storage type. A storage type that is an
            // array, map or struct is a nested type the reader needs `nested_types` for.
            if u.sql_type().any_type(&DataType::is_nested) {
                nested.set(true);
            }
            // The decoder reads the UDT object as one depth level: refuse here what it would refuse there.
            if t.nesting_depth() > DataType::MAX_NESTING_DEPTH {
                return Err(CodecError::Unsupported(
                    "a user-defined type nested deeper than the decoder reads".to_owned(),
                ));
            }
            return Ok(pb::DataType {
                kind: Kind::Udt as i32,
                json: t.json(),
                ..pb::DataType::default()
            });
        }
        DataType::CollatedString(c) => {
            // By canonical name: ids index an ICU build's table. INDETERMINATE is `null`.
            if c.is_utf8_binary() {
                return Err(CodecError::Unsupported(format!(
                    "a string type of collation {c}"
                )));
            }
            return Ok(pb::DataType {
                kind: Kind::CollatedString as i32,
                collation: c.name(),
                ..pb::DataType::default()
            });
        }
        _ => {
            return Err(CodecError::Unsupported(
                "a Spark type this version does not know".to_owned(),
            ));
        }
    };
    Ok(pb::DataType {
        kind: kind as i32,
        precision,
        scale,
        srid,
        ..pb::DataType::default()
    })
}

fn literal(l: &Literal, nested: &Cell<bool>) -> Result<pb::Literal> {
    use pb::literal::Kind;
    let kind = match l {
        Literal::Null(t) => Kind::Null(pb::NullLiteral {
            data_type: t.as_ref().map(|t| spark_type(t, nested)).transpose()?,
        }),
        Literal::Boolean(v) => Kind::Boolean(*v),
        Literal::Byte(v) => Kind::Byte(i32::from(*v)),
        Literal::Short(v) => Kind::Short(i32::from(*v)),
        Literal::Integer(v) => Kind::Integer(*v),
        Literal::Long(v) => Kind::Long(*v),
        Literal::Float(v) => Kind::Float(*v),
        Literal::Double(v) => Kind::Double(*v),
        Literal::Decimal {
            unscaled,
            data_type,
        } => Kind::Decimal(pb::DecimalLiteral {
            unscaled: unscaled.to_le_bytes().to_vec(),
            data_type: Some(spark_type(&DataType::Decimal(*data_type), nested)?),
        }),
        Literal::String(v) => Kind::String(v.clone()),
        Literal::Binary(v) => Kind::Binary(v.clone()),
        Literal::Date(v) => Kind::Date(*v),
        Literal::Timestamp(v) => Kind::Timestamp(*v),
        Literal::TimestampNtz(v) => Kind::TimestampNtz(*v),
        Literal::YearMonthInterval { months, start, end } => {
            Kind::YearMonth(pb::YearMonthLiteral {
                months: *months,
                start: year_month_field(*start) as i32,
                end: year_month_field(*end) as i32,
            })
        }
        Literal::DayTimeInterval { micros, start, end } => Kind::DayTime(pb::DayTimeLiteral {
            micros: *micros,
            start: day_time_field(*start) as i32,
            end: day_time_field(*end) as i32,
        }),
        Literal::CalendarInterval {
            months,
            days,
            micros,
        } => Kind::Calendar(pb::CalendarLiteral {
            months: *months,
            days: *days,
            micros: *micros,
        }),
        Literal::Map(entries) => Kind::Map(pb::MapLiteral {
            entries: entries
                .iter()
                .map(|(key, value)| map_entry(key, value))
                .collect::<Result<_>>()?,
        }),
        Literal::Array {
            data_type,
            elements,
        } => Kind::Array(pb::ArrayLiteral {
            data_type: Some(spark_type(&DataType::Array(Arc::clone(data_type)), nested)?),
            elements: elements
                .iter()
                .map(|e| nested_member(e, nested))
                .collect::<Result<_>>()?,
        }),
        Literal::KeyValueMap { data_type, entries } => Kind::KeyValueMap(pb::KeyValueMapLiteral {
            data_type: Some(spark_type(&DataType::Map(Arc::clone(data_type)), nested)?),
            entries: entries
                .iter()
                .map(|(k, v)| {
                    Ok(pb::KeyValueEntry {
                        key: Some(nested_member(k, nested)?),
                        value: Some(nested_member(v, nested)?),
                    })
                })
                .collect::<Result<_>>()?,
        }),
        Literal::Struct { data_type, fields } => Kind::Struct(pb::StructLiteral {
            data_type: Some(spark_type(
                &DataType::Struct((**data_type).clone()),
                nested,
            )?),
            fields: fields
                .iter()
                .map(|e| nested_member(e, nested))
                .collect::<Result<_>>()?,
        }),
        _ => {
            return Err(CodecError::Unsupported(
                "a literal kind this version does not know".to_owned(),
            ));
        }
    };
    Ok(pb::Literal { kind: Some(kind) })
}

/// A value inside a nested literal. The options map is its own feature
/// (`options_map_literals`), which the walk reports for an expression, not for
/// a member, so it does not travel inside one.
fn nested_member(l: &Literal, nested: &Cell<bool>) -> Result<pb::Literal> {
    if matches!(l, Literal::Map(_)) {
        return Err(CodecError::Unsupported(
            "an options map inside an array, map or struct literal".to_owned(),
        ));
    }
    literal(l, nested)
}
