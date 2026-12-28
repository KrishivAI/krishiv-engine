// SPDX-License-Identifier: Apache-2.0
//! `krishiv.plan.v1` to `PhysicalPlan`. The bytes are untrusted: sizes are
//! bounded first, every reference must point to an earlier entry, every
//! entry may be used once (nodes) and counts must agree. The tables are
//! flat, so nothing here recurses and protobuf nesting stays shallow.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::ErrorSite;
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_exec::JoinType;
use krishiv_exec::aggregate::{AggInput, AggregateExpr, AggregateFunction, AggregateOutput};
use krishiv_exec::physical::{
    AggregatePlan, ExchangeId, ExchangePlan, ExprEnv, HashJoinPlan, HashScheme, JoinDistribution,
    JoinFilterPlan, NestedLoopPlan, Partitioning, PhysNode, PhysicalPlan, ProjectItemPlan,
    PythonCallPlan, Residual, ScanId, SortMergeJoinPlan, StreamExchangePlan, SubqueryId,
    SubqueryPlan, SubqueryValueKind, WritePlan,
};
use krishiv_exec::physical::{
    ExchangeFilterPlan, MarksId, ProbeColumn, ProbeFilter, ProbeFilterColumn, ProbeRowStage,
    ProbeSelect, SharedId, SharedPlan, TableWriteRequest, UnmatchedBuildPlan,
};
use krishiv_exec::planner::{
    ExplainNode, RowLevelOperation, RowLevelWrite, WriteMode, WriteRequest,
};
use krishiv_exec::window::{
    FrameBound, FrameUnits, GroupLimitPlan, RankLike, WindowFrame, WindowFunction,
    WindowFunctionPlan, WindowPlan,
};
use krishiv_exec::{FetchSlot, KeyedMergePlan, MergeRule, SortKey};
use krishiv_io::{FilterId, KeyFilterOptions};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, DayTimeField, Expr, ExprNode, FunctionId, FunctionKind,
    Literal, Origin, PlanId, PythonEvalType, ReadSource, ResolvedExpr, ResolvedFunction, Scan,
    SourceId, Span, TableVersion, YearMonthField,
};
use krishiv_types::stream::EdgeId;
use krishiv_types::{Collation, DataType, DecimalType, Srid};

use crate::arrow::{schema_from, type_from};
use crate::decode_sketch::ThetaKind;
use crate::error::{CodecError, Result, corrupt};
use crate::features::{Feature, ReaderFeatures, legacy_level, plan_features};
use crate::proto as pb;
use crate::write_base::{decode_base, decode_conflict, decode_read};
use crate::{EPOCH, FORMAT_VERSION, Limits};
use krishiv_exec::aggregate::KllType;

/// Decodes `krishiv.plan.v1` bytes under the default [`Limits`], with every
/// feature this build implements.
///
/// # Errors
/// [`CodecError::Corrupt`] for bytes that are not a valid plan (a header
/// that does not match the plan's constructs included),
/// [`CodecError::UnsupportedEpoch`] and [`CodecError::UnsupportedFeatures`]
/// for a plan this reader cannot read, [`CodecError::TooNew`] for a plan
/// written before the feature header that needs a newer reader,
/// [`CodecError::Limit`] for a plan beyond the limits.
pub fn decode(bytes: &[u8]) -> Result<PhysicalPlan> {
    decode_with(bytes, &Limits::default(), &ReaderFeatures::all())
}

/// [`decode`] under `limits`, as a reader that implements `reader`.
///
/// # Errors
/// As [`decode`].
pub fn decode_with(bytes: &[u8], limits: &Limits, reader: &ReaderFeatures) -> Result<PhysicalPlan> {
    check_size(bytes, limits)?;
    crate::decode_counts::check_counts(bytes, limits)?;
    from_message(&parse(bytes)?, limits, reader)
}

fn check_size(bytes: &[u8], limits: &Limits) -> Result<()> {
    if bytes.len() > limits.max_bytes {
        return Err(CodecError::Limit(format!(
            "{} bytes (at most {})",
            bytes.len(),
            limits.max_bytes
        )));
    }
    Ok(())
}

fn parse<M: prost::Message + Default>(bytes: &[u8]) -> Result<M> {
    // The messages are flat tables: protobuf nesting stays under a dozen
    // levels, whatever the plan's depth, so prost's recursion is bounded.
    #[expect(
        clippy::disallowed_methods,
        reason = "the plan format has constant nesting depth (flat tables)"
    )]
    M::decode(bytes).map_err(|_| corrupt("malformed protobuf"))
}

/// The features an encoded plan needs, from its header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanFeatures {
    /// The plan's wire epoch.
    pub epoch: u32,
    /// The ids of the features it uses, sorted.
    pub features: Vec<String>,
}

impl PlanFeatures {
    /// The features `reader` lacks to read the plan.
    #[must_use]
    pub fn missing(&self, reader: &ReaderFeatures) -> Vec<String> {
        reader.missing(self.features.iter().map(String::as_str))
    }
}

/// The epoch and features of an encoded plan, read from its header without
/// decoding the plan (the header is checked against the plan on decode, so
/// it can be trusted). A plan written before the header existed is decoded
/// under the default [`Limits`] to find its features.
///
/// # Errors
/// [`CodecError::Corrupt`] for a malformed header,
/// [`CodecError::UnsupportedEpoch`] for an epoch this build does not know,
/// and for an older plan, as [`decode`].
pub fn features_of(bytes: &[u8]) -> Result<PlanFeatures> {
    check_size(bytes, &Limits::default())?;
    let h: pb::PlanHeader = parse(bytes)?;
    let features = match header(h.format_version, h.min_reader_version, h.epoch, &h.features)? {
        Header::Current => h.features,
        Header::Legacy => plan_features(&decode(bytes)?)
            .iter()
            .map(|f| f.id().to_owned())
            .collect(),
    };
    Ok(PlanFeatures {
        epoch: EPOCH,
        features,
    })
}

/// What a valid header says about the rest of the plan.
enum Header {
    /// A plan with a feature header: the ids are well formed and sorted.
    Current,
    /// A plan written before the feature header: its features follow from
    /// its content.
    Legacy,
}

/// The longest feature id a reader accepts.
const MAX_FEATURE_ID: usize = 64;

/// The most feature ids a header may list.
const MAX_FEATURES: usize = 256;

fn header(format_version: u32, min_reader: u32, epoch: u32, ids: &[String]) -> Result<Header> {
    if format_version == 0 {
        return Err(corrupt("no format version"));
    }
    if epoch == 0 {
        if !ids.is_empty() {
            return Err(corrupt("a feature list without an epoch"));
        }
        if min_reader > FORMAT_VERSION {
            return Err(CodecError::TooNew {
                required: min_reader,
                supported: FORMAT_VERSION,
            });
        }
        return Ok(Header::Legacy);
    }
    if epoch != EPOCH {
        return Err(CodecError::UnsupportedEpoch {
            epoch,
            supported: EPOCH,
        });
    }
    if ids.len() > MAX_FEATURES {
        return Err(corrupt("more feature ids than any plan uses"));
    }
    for id in ids {
        let well_formed = id.len() <= MAX_FEATURE_ID
            && id.starts_with(|c: char| c.is_ascii_lowercase())
            && id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !well_formed {
            return Err(corrupt("a malformed feature id"));
        }
    }
    if ids.windows(2).any(|w| w[0] >= w[1]) {
        return Err(corrupt("feature ids that are not sorted or repeat"));
    }
    Ok(Header::Current)
}

/// [`decode_with`] from a parsed message.
///
/// # Errors
/// As [`decode`].
pub fn from_message(
    m: &pb::PhysicalPlan,
    limits: &Limits,
    reader: &ReaderFeatures,
) -> Result<PhysicalPlan> {
    let kind = header(m.format_version, m.min_reader_version, m.epoch, &m.features)?;
    if let Header::Current = kind {
        // Before any node is read.
        let missing = reader.missing(m.features.iter().map(String::as_str));
        if !missing.is_empty() {
            return Err(CodecError::UnsupportedFeatures { missing });
        }
    }
    let plan = plan(m, limits)?;
    let used = plan_features(&plan);
    match kind {
        Header::Current => {
            let declared: BTreeSet<Feature> = m
                .features
                .iter()
                .filter_map(|id| Feature::from_id(id))
                .collect();
            if declared != used {
                return Err(corrupt(
                    "the feature header does not match the plan's constructs",
                ));
            }
            if m.min_reader_version != legacy_level(&used) {
                return Err(corrupt("a reader version that does not match the features"));
            }
        }
        Header::Legacy => {
            if used.iter().any(|f| f.legacy_level() > m.min_reader_version) {
                return Err(corrupt("a construct newer than the plan's reader version"));
            }
            let missing: Vec<String> = used
                .iter()
                .filter(|f| !reader.contains(**f))
                .map(|f| f.id().to_owned())
                .collect();
            if !missing.is_empty() {
                return Err(CodecError::UnsupportedFeatures { missing });
            }
        }
    }
    Ok(plan)
}

fn plan(m: &pb::PhysicalPlan, limits: &Limits) -> Result<PhysicalPlan> {
    let explain_nodes = m
        .shared
        .iter()
        .fold(m.explain.len(), |n, s| n.saturating_add(s.explain.len()));
    for (what, n, max) in [
        ("nodes", m.nodes.len(), limits.max_nodes),
        ("explain nodes", explain_nodes, limits.max_nodes),
        ("expressions", m.exprs.len(), limits.max_exprs),
    ] {
        if n > max {
            return Err(CodecError::Limit(format!("{n} {what} (at most {max})")));
        }
    }
    let mut d = Decoder {
        exprs: Vec::with_capacity(m.exprs.len()),
        expr_depths: Vec::with_capacity(m.exprs.len()),
        slots: Vec::with_capacity(m.nodes.len()),
        depths: Vec::with_capacity(m.nodes.len()),
        child_depth: 0,
        max_depth: limits.max_depth,
    };
    for e in &m.exprs {
        let expr = d.expr(e)?;
        // `d.expr` checked every reference, so each child has a depth.
        let depth = 1 + expr_children(e)
            .map(|c| d.expr_depths[c as usize])
            .max()
            .unwrap_or(0);
        if depth > d.max_depth {
            return Err(CodecError::Limit(format!(
                "expression deeper than {} nodes",
                d.max_depth
            )));
        }
        d.expr_depths.push(depth);
        d.exprs.push(Arc::new(expr));
    }
    for n in &m.nodes {
        let node = d.node(n)?;
        d.slots.push(Some(node));
        let depth = d.child_depth + 1;
        if depth > d.max_depth {
            return Err(CodecError::Limit(format!(
                "plan deeper than {} nodes",
                d.max_depth
            )));
        }
        d.depths.push(depth);
        d.child_depth = 0;
    }
    let mut shared = Vec::with_capacity(m.shared.len());
    for s in &m.shared {
        shared.push(SharedPlan {
            id: SharedId(s.id),
            plan: d.take(s.root, d.slots.len())?,
            explain: explain(&s.explain, s.explain_root, limits.max_depth)?,
            deterministic: s.deterministic,
            ordered: s.ordered,
        });
    }
    let root = d.take(m.root, d.slots.len())?;
    if d.slots.iter().any(Option::is_some) {
        return Err(corrupt("a node no other node or the root uses"));
    }
    let explain = explain(&m.explain, m.explain_root, limits.max_depth)?;
    let env = m
        .env
        .as_ref()
        .ok_or_else(|| corrupt("no expression environment"))?;
    // A writer sets the style only when it is not the default, and by its exact name.
    if let Some(style) = env.binary_output_style.as_deref()
        && !crate::is_wire_binary_style(style)
    {
        return Err(corrupt("an unknown binary output style"));
    }
    // Likewise the version: absent means Spark 4.2 (every plan written before the feature), so
    // an encoder never sends "4.2". The lines are `krishiv_kernels::SparkVersion::ALL` but 4.2
    // (`spark_version_lines_match_the_kernels` keeps them equal).
    if let Some(line) = env.spark_version.as_deref()
        && !matches!(line, "4.0" | "4.1" | "4.3")
    {
        return Err(corrupt("an unknown Spark version"));
    }
    let env = ExprEnv {
        ansi: env.ansi,
        // The wire carries the flag for the `legacy_statistical_aggregate`
        // feature: its absence in older bytes decodes as false, which is
        // what every plan such an encoder could write carried (only a plan
        // that sets it around a moment aggregate needs a reader with the
        // feature).
        legacy_statistical_aggregate: env.legacy_statistical_aggregate,
        zone: env.zone,
        zone_name: env.zone_name.as_deref().map(Arc::from),
        query_start_micros: env.query_start_micros,
        user: Arc::from(env.user.as_str()),
        map_key_dedup_last_win: env.map_key_dedup_last_win.unwrap_or(false),
        legacy_java_charsets: env.legacy_java_charsets.unwrap_or(false),
        legacy_coding_error_action: env.legacy_coding_error_action.unwrap_or(false),
        legacy_time_parser: env.legacy_time_parser.unwrap_or(false),
        exception_time_parser: env.exception_time_parser.unwrap_or(false),
        // Absent: a plan written before the field, whose calls dropped an offset's seconds (or a
        // plan without the calls, where the flag changes nothing and false round-trips).
        no_second_offsets: !env.second_offsets.unwrap_or_else(|| {
            !crate::features::formats_offsets(
                std::iter::once(&root).chain(shared.iter().map(|s| &s.plan)),
            )
        }),
        binary_output_style: env.binary_output_style.as_deref().map(std::sync::Arc::from),
        spark_version: env.spark_version.as_deref().map(std::sync::Arc::from),
    };
    if !env.zone_name_matches_zone() {
        return Err(corrupt("a session zone name that is not its offset"));
    }
    if std::iter::once(&root)
        .chain(shared.iter().map(|s| &s.plan))
        .any(crate::features::finalize_state_misplaced)
    {
        return Err(corrupt(
            "a finalized aggregate state outside a projection item",
        ));
    }
    PhysicalPlan::new(root, schema_from(&m.schema)?, explain, env)
        .with_warnings(m.warnings.clone())
        .with_shared(shared)
        .map_err(|_| corrupt("a shared plan read before it is listed, or listed twice"))
}

fn explain(table: &[pb::ExplainNode], root: u32, max_depth: usize) -> Result<ExplainNode> {
    let mut slots: Vec<Option<ExplainNode>> = Vec::with_capacity(table.len());
    let mut depths: Vec<usize> = Vec::with_capacity(table.len());
    for m in table {
        let mut children = Vec::with_capacity(m.children.len());
        let mut depth = 0;
        for c in &m.children {
            let at = slot(*c, slots.len())?;
            children.push(
                slots[at]
                    .take()
                    .ok_or_else(|| corrupt("an explain node used twice"))?,
            );
            depth = depth.max(depths[at]);
        }
        if depth + 1 > max_depth {
            return Err(CodecError::Limit(format!(
                "explain tree deeper than {max_depth} nodes"
            )));
        }
        depths.push(depth + 1);
        slots.push(Some(ExplainNode::new(&m.name, &m.detail, children)));
    }
    let at = slot(root, slots.len())?;
    let root = slots[at].take().ok_or_else(|| corrupt("no explain root"))?;
    if slots.iter().any(Option::is_some) {
        return Err(corrupt("an explain node nothing uses"));
    }
    Ok(root)
}

/// The table entries `m` refers to.
fn expr_children(m: &pb::Expr) -> impl Iterator<Item = u32> + '_ {
    use pb::expr::Kind;
    let (one, many): (Option<u32>, &[u32]) = match &m.kind {
        Some(Kind::Cast(c)) => (Some(c.expr), &[]),
        Some(Kind::Alias(a)) => (Some(a.expr), &[]),
        Some(Kind::EvalMode(m)) => (Some(m.expr), &[]),
        Some(Kind::Lambda(l)) => (Some(l.body), &[]),
        Some(Kind::Field(f)) => (Some(f.base), &[]),
        Some(Kind::FinalizeState(f)) => (None, &f.columns),
        Some(Kind::Function(f)) => (f.filter, &f.args),
        Some(Kind::Literal(_) | Kind::Column(_) | Kind::OuterColumn(_) | Kind::LambdaVar(_))
        | None => (None, &[]),
    };
    one.into_iter().chain(many.iter().copied())
}

/// `i` as an index into a table of `len` entries.
fn slot(i: u32, len: usize) -> Result<usize> {
    let at = usize::try_from(i).map_err(|_| corrupt("an index out of range"))?;
    (at < len)
        .then_some(at)
        .ok_or_else(|| corrupt("a reference to a later or missing entry"))
}

pub(crate) fn usize_of(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| corrupt("a count or index out of range"))
}

pub(crate) fn usizes(v: &[u64]) -> Result<Vec<usize>> {
    v.iter().map(|i| usize_of(*i)).collect()
}

pub(crate) fn layout(v: &[u64]) -> Vec<AttrId> {
    v.iter().map(|a| AttrId(*a)).collect()
}

pub(crate) fn required<'a, T>(field: &'a Option<T>, what: &str) -> Result<&'a T> {
    field
        .as_ref()
        .ok_or_else(|| corrupt(format!("{what} is missing")))
}

/// Maps a protobuf enum value with an exhaustive match: a value added to the
/// schema does not compile here until it is mapped.
macro_rules! enum_map {
    ($ty:ty, $value:expr, $what:literal, { $($from:ident => $to:expr),+ $(,)? }) => {
        match <$ty>::try_from($value) {
            $(Ok(<$ty>::$from) => Ok($to),)+
            Ok(<$ty>::Unspecified) | Err(_) => Err(corrupt(concat!("an unknown ", $what))),
        }
    };
}

pub(crate) struct Decoder {
    /// Decoded expressions.
    exprs: Vec<Arc<Expr>>,
    /// The depth of each decoded expression (a shared subexpression counts
    /// once per path, since evaluation recurses along paths).
    expr_depths: Vec<usize>,
    /// Decoded nodes not yet used by a parent.
    slots: Vec<Option<PhysNode>>,
    /// The depth of each decoded node.
    depths: Vec<usize>,
    /// The deepest input of the node being decoded.
    child_depth: usize,
    max_depth: usize,
}

impl Decoder {
    /// The node at `i`, which must be one of the first `before` entries
    /// and not used yet.
    fn take(&mut self, i: u32, before: usize) -> Result<PhysNode> {
        let at = slot(i, before)?;
        self.child_depth = self.child_depth.max(self.depths[at]);
        self.slots[at]
            .take()
            .ok_or_else(|| corrupt("a node used by two parents"))
    }

    pub(crate) fn boxed(&mut self, i: u32) -> Result<Box<PhysNode>> {
        self.take(i, self.slots.len()).map(Box::new)
    }

    pub(crate) fn expr_ref(&self, i: u32) -> Result<Arc<Expr>> {
        Ok(Arc::clone(&self.exprs[slot(i, self.exprs.len())?]))
    }

    fn exprs_of(&self, v: &[u32]) -> Result<Vec<Arc<Expr>>> {
        v.iter().map(|i| self.expr_ref(*i)).collect()
    }

    fn node(&mut self, m: &pb::Node) -> Result<PhysNode> {
        use pb::node::Kind;
        Ok(match required(&m.kind, "a node kind")? {
            Kind::Scan(s) => PhysNode::Scan(self.scan(s)?),
            Kind::OneRow(_) => PhysNode::OneRow,
            Kind::ExchangeSource(e) => PhysNode::ExchangeSource {
                id: ExchangeId(e.id),
                partitioning: partitioning(required(&e.partitioning, "the partitioning")?)?,
                schema: schema_from(&e.schema)?,
            },
            Kind::StreamExchangeSource(e) => PhysNode::StreamExchangeSource {
                edge: EdgeId(e.edge),
                keys: usizes(&e.keys)?,
                schema: schema_from(&e.schema)?,
            },
            Kind::SharedRead(s) => PhysNode::SharedRead {
                id: SharedId(s.id),
                layout: layout(&s.layout),
            },
            Kind::UnionLoop(u) => {
                let limits = u
                    .limits
                    .as_ref()
                    .ok_or_else(|| corrupt("a recursive loop without limits"))?;
                PhysNode::UnionLoop {
                    id: u.id,
                    anchor: self.boxed(u.anchor)?,
                    recursive: self.boxed(u.recursive)?,
                    layout: layout(&u.layout),
                    nullable: u.nullable.clone(),
                    limits: krishiv_exec::physical::LoopLimits {
                        level: limits.level,
                        rows: limits.rows,
                        pushed_limit: limits.pushed_limit,
                    },
                }
            }
            Kind::LoopRef(r) => PhysNode::LoopRef {
                id: r.id,
                layout: layout(&r.layout),
            },
            Kind::Range(r) if r.step == 0 => return Err(corrupt("a range with step 0")),
            Kind::Range(r) if r.num_slices == Some(0) => {
                return Err(corrupt("a range with 0 slices"));
            }
            Kind::Range(r) => PhysNode::Range(krishiv_exec::physical::RangeNode {
                start: r.start,
                end: r.end,
                step: r.step,
                num_slices: r.num_slices,
                output: krishiv_plan::AttrId(r.output),
            }),
            Kind::Filter(f) => PhysNode::Filter {
                input: self.boxed(f.input)?,
                layout: layout(&f.layout),
                predicate: self.expr_ref(f.predicate)?,
                subqueries: self.subqueries(&f.subqueries)?,
            },
            Kind::Project(p) => PhysNode::Project {
                input: self.boxed(p.input)?,
                layout: layout(&p.layout),
                items: p
                    .items
                    .iter()
                    .map(|i| self.item(i))
                    .collect::<Result<_>>()?,
                nullable: p.nullable.as_ref().map(|n| n.values.clone()),
                subqueries: self.subqueries(&p.subqueries)?,
            },
            Kind::Limit(l) => PhysNode::Limit {
                input: self.boxed(l.input)?,
                offset: l.offset,
                limit: l.limit,
            },
            Kind::Tail(t) => crate::decode_tail::tail(self.boxed(t.input)?, t),
            Kind::Sample(s) => {
                // The planner writes finite bounds with `0 <= lower <= upper`,
                // or `lower = 0` over a negative `upper`: a fraction within
                // Spark's rounding epsilon below zero, an empty range of draws.
                if !(s.lower.is_finite()
                    && s.upper.is_finite()
                    && 0.0 <= s.lower
                    && (s.lower <= s.upper || s.lower == 0.0))
                {
                    return Err(CodecError::Corrupt(format!(
                        "a sample's bounds [{}, {}) are not a range of draws",
                        s.lower, s.upper
                    )));
                }
                PhysNode::Sample {
                    input: self.boxed(s.input)?,
                    lower: s.lower,
                    upper: s.upper,
                    seed: s.seed,
                }
            }
            Kind::CollectMetrics(m) => PhysNode::CollectMetrics {
                input: self.boxed(m.input)?,
                name: m.name.clone(),
                measure: self.boxed(m.measure)?,
                instance: m.instance,
                limit: m.limit,
            },
            Kind::ReplicateRows(r) => PhysNode::ReplicateRows {
                input: self.boxed(r.input)?,
                layout: layout(&r.layout),
                count: self.expr_ref(r.count)?,
                subqueries: self.subqueries(&r.subqueries)?,
            },
            Kind::PythonEval(p) => PhysNode::PythonEval {
                input: self.boxed(p.input)?,
                layout: layout(&p.layout),
                calls: p
                    .calls
                    .iter()
                    .map(|c| {
                        Ok(PythonCallPlan {
                            call: self.expr_ref(c.call)?,
                            output: AttrId(c.output),
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            Kind::PythonMap(p) => PhysNode::PythonMap {
                input: self.boxed(p.input)?,
                udf: python_relation(required(&p.udf, "a Python relation UDF")?)?,
            },
            Kind::PythonUdtf(p) => PhysNode::PythonUdtf {
                input: self.boxed(p.input)?,
                udf: python_relation(required(&p.udf, "a Python relation UDF")?)?,
                call: krishiv_exec::physical::PythonUdtfPlan {
                    arg_names: p.arg_names.iter().map(|n| n.name.clone()).collect(),
                    table: p
                        .table
                        .as_ref()
                        .map(|t| {
                            let table = krishiv_exec::physical::PythonUdtfTable {
                                position: usize_of(t.position)?,
                                columns: usizes(&t.columns)?,
                                names: t.names.clone(),
                                partition_child_indexes: usizes(&t.partition_child_indexes)?,
                            };
                            // One struct of named input columns, at an argument's place.
                            if table.names.len() != table.columns.len()
                                || table.position >= p.arg_names.len()
                                || table
                                    .partition_child_indexes
                                    .iter()
                                    .any(|&i| i >= table.columns.len())
                            {
                                return Err(corrupt(
                                    "a Python UDTF TABLE argument of uneven shape",
                                ));
                            }
                            Ok(table)
                        })
                        .transpose()?,
                    carried: usizes(&p.carried)?,
                    analyzed: p.analyzed.clone(),
                },
            },
            Kind::PythonGroupMap(p) => PhysNode::PythonGroupMap {
                input: self.boxed(p.input)?,
                keys: usizes(&p.keys)?,
                udf: python_relation(required(&p.udf, "a Python relation UDF")?)?,
            },
            Kind::PythonCoGroupMap(p) => PhysNode::PythonCoGroupMap {
                input: self.boxed(p.input)?,
                keys: usizes(&p.keys)?,
                side: usize_of(p.side)?,
                udf: python_relation(required(&p.udf, "a Python relation UDF")?)?,
            },
            Kind::PythonAggregate(p) => PhysNode::PythonAggregate {
                input: self.boxed(p.input)?,
                layout: layout(&p.layout),
                keys: usizes(&p.keys)?,
                key_values: usizes(&p.key_values)?,
                window: p.window.as_ref().map(|w| w.bounded.clone()),
                calls: p
                    .calls
                    .iter()
                    .map(|c| {
                        Ok(PythonCallPlan {
                            call: self.expr_ref(c.call)?,
                            output: AttrId(c.output),
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            Kind::Generate(g) => PhysNode::Generate {
                input: self.boxed(g.input)?,
                layout: layout(&g.layout),
                kind: enum_map!(pb::GeneratorKind, g.kind, "generator kind", {
                    Explode => krishiv_plan::GeneratorKind::Explode,
                    PosExplode => krishiv_plan::GeneratorKind::PosExplode,
                    Inline => krishiv_plan::GeneratorKind::Inline,
                    VariantExplode => krishiv_plan::GeneratorKind::VariantExplode,
                    PythonUdtf => krishiv_plan::GeneratorKind::PythonUdtf,
                })?,
                outer: g.outer,
                arg: self.expr_ref(g.arg)?,
                subqueries: self.subqueries(&g.subqueries)?,
            },
            Kind::Expand(e) => {
                expand_shape(e)?;
                PhysNode::Expand {
                    input: self.boxed(e.input)?,
                    layout: layout(&e.layout),
                    projections: e
                        .projections
                        .iter()
                        .map(|p| p.items.iter().map(|i| self.item(i)).collect())
                        .collect::<Result<_>>()?,
                    nullable: e.nullable.clone(),
                    subqueries: self.subqueries(&e.subqueries)?,
                }
            }
            Kind::Sort(s) => PhysNode::Sort {
                input: self.boxed(s.input)?,
                keys: sort_keys(&s.keys)?,
            },
            Kind::LateFetch(f) => PhysNode::LateFetch {
                input: self.boxed(f.input)?,
                scan: self.scan(required(&f.scan, "a late fetch scan")?)?,
                file_col: usize_of(f.file_col)?,
                row_col: usize_of(f.row_col)?,
                output: f.output.iter().map(fetch_slot).collect::<Result<_>>()?,
            },
            Kind::TopN(t) => PhysNode::TopN {
                input: self.boxed(t.input)?,
                keys: sort_keys(&t.keys)?,
                limit: t.limit,
                bound: t.bound.map(FilterId),
            },
            Kind::Window(w) => PhysNode::Window {
                input: self.boxed(w.input)?,
                window: window_plan(w)?,
            },
            Kind::WindowGroupLimit(g) => PhysNode::WindowGroupLimit {
                input: self.boxed(g.input)?,
                limit: group_limit(g)?,
            },
            Kind::KeyedMerge(m) => PhysNode::KeyedMerge {
                input: self.boxed(m.input)?,
                merge: keyed_merge(m)?,
            },
            Kind::Aggregate(a) => PhysNode::Aggregate {
                input: self.boxed(a.input)?,
                aggregate: aggregate(a)?,
            },
            Kind::HashJoin(j) => PhysNode::HashJoin(self.hash_join(j)?),
            Kind::StreamDeltaScan(s) => self.stream_delta_scan(s)?,
            Kind::StreamDeltaJoin(j) => self.stream_delta_join(j)?,
            Kind::StreamIncAggregate(a) => PhysNode::StreamIncAggregate(self.stream_aggregate(a)?),
            Kind::StreamRecomputeGroups(a) => {
                PhysNode::StreamRecomputeGroups(self.stream_aggregate(a)?)
            }
            Kind::StreamDistinct(d) => self.stream_distinct(d)?,
            Kind::SortMergeJoin(j) => PhysNode::SortMergeJoin(self.merge_join(j)?),
            Kind::NestedLoopJoin(j) => PhysNode::NestedLoopJoin(NestedLoopPlan {
                probe: self.boxed(j.probe)?,
                build: self.boxed(j.build)?,
                join_type: join_type(j.join_type)?,
                residual: self.residual(j.residual.as_ref())?,
                marks: j.marks.map(MarksId),
                probe_schema: j.probe_schema.as_deref().map(schema_from).transpose()?,
            }),
            Kind::UnmatchedBuild(u) => PhysNode::UnmatchedBuild(UnmatchedBuildPlan {
                marks: MarksId(u.marks),
                join_type: join_type(u.join_type)?,
                exchange: ExchangeId(u.exchange),
                probe_schema: schema_from(&u.probe_schema)?,
                build_schema: schema_from(&u.build_schema)?,
            }),
            Kind::Union(u) => PhysNode::Union {
                inputs: u
                    .inputs
                    .iter()
                    .map(|i| self.take(*i, self.slots.len()))
                    .collect::<Result<_>>()?,
            },
            Kind::WriteFiles(w) => PhysNode::WriteFiles {
                input: self.boxed(w.input)?,
                write: w.write.as_ref().map(write_plan).transpose()?,
            },
            Kind::Exchange(e) => PhysNode::Exchange(self.exchange(e)?),
            Kind::StreamExchange(e) => PhysNode::StreamExchange(StreamExchangePlan {
                edge: EdgeId(e.edge),
                input: self.boxed(e.input)?,
                keys: usizes(&e.keys)?,
                schema: schema_from(&e.schema)?,
            }),
            Kind::TableWrite(t) => self.table_write(t)?,
        })
    }

    fn table_write(&mut self, t: &pb::TableWriteNode) -> Result<PhysNode> {
        use pb::table_write_node::Request;
        let table = required(&t.table, "a written table")?;
        let options = |entries: &[pb::MapLiteralEntry]| {
            entries
                .iter()
                .map(|e| (e.key.clone(), e.value.clone()))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let request = match required(&t.request, "a write request")? {
            Request::Write(w) => {
                let filter = w.filter.map(|i| self.expr_ref(i)).transpose()?;
                let mode = enum_map!(pb::TableWriteMode, w.mode, "write mode", {
                    Append => WriteMode::Append,
                    Truncate => WriteMode::Truncate,
                    OverwriteByFilter => WriteMode::OverwriteByFilter(
                        filter.clone().ok_or_else(|| corrupt("an overwrite by filter without its filter"))?,
                    ),
                    OverwriteDynamic => WriteMode::OverwriteDynamic,
                })?;
                if filter.is_some() && !matches!(mode, WriteMode::OverwriteByFilter(_)) {
                    return Err(corrupt("a write filter on a mode that takes none"));
                }
                let mut request =
                    WriteRequest::new(mode, w.table_name.clone(), schema_from(&w.input_schema)?);
                request.options = options(&w.options);
                request.write_id.clone_from(&w.write_id);
                request.base = decode_base(w.base.as_ref())?;
                request.read = decode_read(w.read.as_ref(), |i| self.expr_ref(i))?;
                TableWriteRequest::Write(request)
            }
            Request::RowLevel(r) => {
                let op = enum_map!(pb::RowLevelOperation, r.op, "row-level operation", {
                    Delete => RowLevelOperation::Delete,
                    Update => RowLevelOperation::Update,
                    Merge => RowLevelOperation::Merge,
                })?;
                let mut request = RowLevelWrite::new(
                    op,
                    r.table_name.clone(),
                    schema_from(&r.input_schema)?,
                    r.touched.clone(),
                    r.read_filter.map(|i| self.expr_ref(i)).transpose()?,
                );
                request.options = options(&r.options);
                request.write_id.clone_from(&r.write_id);
                request.base = decode_base(r.base.as_ref())?;
                request.read = decode_read(r.read.as_ref(), |i| self.expr_ref(i))?;
                (request.conflict_filter, request.conflict_columns) =
                    decode_conflict(r, |i| self.expr_ref(i))?;
                TableWriteRequest::RowLevel(request)
            }
        };
        Ok(PhysNode::TableWrite {
            input: self.boxed(t.input)?,
            table: Scan {
                source: read_source(required(&table.source, "a written table's source")?)?,
                output: table
                    .output
                    .iter()
                    .map(bound_column)
                    .collect::<Result<_>>()?,
                version: table.version.map(TableVersion),
                variant_requests: Vec::new(),
            },
            request,
        })
    }

    fn subqueries(&mut self, v: &[pb::SubqueryPlan]) -> Result<Vec<SubqueryPlan>> {
        v.iter()
            .map(|s| {
                Ok(SubqueryPlan {
                    id: SubqueryId(s.id),
                    kind: enum_map!(pb::SubqueryValueKind, s.kind, "subquery kind", {
                        Scalar => SubqueryValueKind::Scalar,
                        Exists => SubqueryValueKind::Exists,
                    })?,
                    data_type: type_from(&s.data_type)?,
                    plan: self.take(s.plan, self.slots.len())?,
                    site: s.site.map(|e| ErrorSite {
                        source: e.source,
                        start: e.start,
                        end: e.end,
                    }),
                })
            })
            .collect()
    }

    fn item(&self, m: &pb::ProjectItem) -> Result<ProjectItemPlan> {
        use pb::project_item::Kind;
        Ok(match required(&m.kind, "a project item kind")? {
            Kind::Column(c) => ProjectItemPlan::Column {
                index: usize_of(c.index)?,
                name: c.name.clone(),
            },
            Kind::Expr(e) => ProjectItemPlan::Expr {
                name: e.name.clone(),
                expr: self.expr_ref(e.expr)?,
            },
            Kind::NullOf(n) => ProjectItemPlan::NullOf {
                index: usize_of(n.index)?,
                name: n.name.clone(),
            },
        })
    }

    pub(crate) fn residual(&self, m: Option<&pb::Residual>) -> Result<Option<Residual>> {
        m.map(|r| {
            Ok(Residual {
                layout: layout(&r.layout),
                conjuncts: self.exprs_of(&r.conjuncts)?,
            })
        })
        .transpose()
    }

    fn hash_join(&mut self, j: &pb::HashJoinNode) -> Result<HashJoinPlan> {
        let (probe_keys, build_keys) = (usizes(&j.probe_keys)?, usizes(&j.build_keys)?);
        if probe_keys.len() != build_keys.len() || probe_keys.len() != j.null_safe.len() {
            return Err(corrupt("a hash join whose key lists differ in length"));
        }
        let join_type = join_type(j.join_type)?;
        if j.single_match && join_type != JoinType::LeftOuter {
            return Err(corrupt("single match on a join that is not left outer"));
        }
        let plan = HashJoinPlan {
            probe: self.boxed(j.probe)?,
            build: self.boxed(j.build)?,
            join_type,
            probe_keys,
            build_keys,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
            single_match: j.single_match,
            distinct_build: j.distinct_build,
            runtime_filters: j
                .runtime_filters
                .iter()
                .map(join_filter)
                .collect::<Result<_>>()?,
            distribution: distribution(j.distribution)?,
            select: j
                .select
                .as_ref()
                .map(|sel| self.probe_select(sel))
                .transpose()?,
        };
        if plan.distinct_build && !plan.distinct_build_allowed() {
            return Err(corrupt(
                "a distinct build on a join that outputs or reads build rows",
            ));
        }
        Ok(plan)
    }

    fn probe_select(&self, s: &pb::ProbeSelect) -> Result<ProbeSelect> {
        let filter = s
            .filter
            .as_ref()
            .map(|f| {
                Ok::<_, CodecError>(ProbeFilter {
                    layout: layout(&f.layout),
                    predicate: self.expr_ref(f.predicate)?,
                })
            })
            .transpose()?;
        let row_stage = s
            .row_stage
            .as_ref()
            .map(|r| {
                Ok::<_, CodecError>(ProbeRowStage {
                    scan: ScanId(r.scan),
                    columns: r
                        .columns
                        .iter()
                        .map(|c| {
                            Ok(ProbeFilterColumn {
                                id: FilterId(c.id),
                                column: usize_of(c.column)?,
                            })
                        })
                        .collect::<Result<_>>()?,
                })
            })
            .transpose()?;
        if filter.is_none() && row_stage.is_none() {
            return Err(corrupt("a probe selection that selects nothing"));
        }
        let columns = (!s.columns.is_empty())
            .then(|| {
                s.columns
                    .iter()
                    .map(|c| {
                        Ok(ProbeColumn {
                            index: usize_of(c.index)?,
                            name: c.name.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        Ok(ProbeSelect {
            filter,
            row_stage,
            columns,
        })
    }

    fn merge_join(&mut self, j: &pb::SortMergeJoinNode) -> Result<SortMergeJoinPlan> {
        let (probe_keys, build_keys) = (usizes(&j.probe_keys)?, usizes(&j.build_keys)?);
        if probe_keys.is_empty()
            || probe_keys.len() != build_keys.len()
            || probe_keys.len() != j.null_safe.len()
        {
            return Err(corrupt(
                "a sort-merge join whose key lists differ in length",
            ));
        }
        let join_type = join_type(j.join_type)?;
        if j.single_match && join_type != JoinType::LeftOuter {
            return Err(corrupt("single match on a join that is not left outer"));
        }
        if join_type == JoinType::NullAwareAnti {
            return Err(corrupt("a null-aware anti sort-merge join"));
        }
        Ok(SortMergeJoinPlan {
            probe: self.boxed(j.probe)?,
            build: self.boxed(j.build)?,
            join_type,
            probe_keys,
            build_keys,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
            single_match: j.single_match,
            as_of: match &j.as_of {
                None => None,
                Some(a) => Some(krishiv_exec::AsOfMergeSpec {
                    distance: self.residual(a.distance.as_ref())?,
                    left_cast: self.residual(a.left_cast.as_ref())?,
                    right_cast: self.residual(a.right_cast.as_ref())?,
                    ..crate::decode_asof::as_of_merge(a)?
                }),
            },
        })
    }

    fn exchange(&mut self, e: &pb::ExchangeNode) -> Result<ExchangePlan> {
        Ok(ExchangePlan {
            id: ExchangeId(e.id),
            input: self.boxed(e.input)?,
            partitioning: partitioning(required(&e.partitioning, "the partitioning")?)?,
            filters: e
                .filters
                .iter()
                .map(|f| {
                    let options = join_filter(&pb::JoinFilter {
                        id: f.id,
                        key: 0,
                        options: f.options,
                        bound_column: None,
                    })?
                    .options;
                    Ok(ExchangeFilterPlan {
                        id: FilterId(f.id),
                        column: usize::try_from(f.column)
                            .map_err(|_| corrupt("an exchange filter column out of range"))?,
                        key_type: type_from(&f.key_type)?,
                        options,
                        null_safe: f.null_safe,
                    })
                })
                .collect::<Result<_>>()?,
            schema: e.schema.as_deref().map(schema_from).transpose()?,
        })
    }

    fn expr(&self, m: &pb::Expr) -> Result<Expr> {
        use pb::expr::Kind;
        let node = match required(&m.kind, "an expression kind")? {
            Kind::Literal(l) => ExprNode::Literal(literal(l)?),
            Kind::Column(c) => ExprNode::Resolved(ResolvedExpr::Column(bound_column(c)?)),
            Kind::OuterColumn(c) => ExprNode::Resolved(ResolvedExpr::OuterColumn(bound_column(c)?)),
            Kind::LambdaVar(c) => ExprNode::Resolved(ResolvedExpr::LambdaVar(bound_column(c)?)),
            Kind::Lambda(l) => ExprNode::Lambda {
                params: l.params.iter().map(bound_column).collect::<Result<_>>()?,
                body: self.expr_ref(l.body)?,
            },
            Kind::Cast(c) => ExprNode::Cast {
                expr: self.expr_ref(c.expr)?,
                to: spark_type(required(&c.to, "a cast type")?)?,
                mode: enum_map!(pb::CastMode, c.mode, "cast mode", {
                    Legacy => CastMode::Legacy,
                    Ansi => CastMode::Ansi,
                    Try => CastMode::Try,
                })?,
            },
            Kind::Alias(a) => ExprNode::Resolved(ResolvedExpr::Alias {
                expr: self.expr_ref(a.expr)?,
                output: bound_column(required(&a.output, "an alias output")?)?,
            }),
            Kind::EvalMode(m) => ExprNode::Resolved(ResolvedExpr::EvalMode {
                ansi: m.ansi,
                expr: self.expr_ref(m.expr)?,
                data_type: spark_type(required(&m.data_type, "an eval mode type")?)?,
                nullable: m.nullable,
            }),
            Kind::Function(f) => ExprNode::Resolved(ResolvedExpr::Function(self.function(f)?)),
            Kind::FinalizeState(f) => {
                let function = self.function(required(&f.function, "a finalized call")?)?;
                // The states carry the arguments: a call with any is corrupt.
                if !function.args.is_empty() || function.filter.is_some() {
                    return Err(corrupt("a finalized call with arguments"));
                }
                ExprNode::Resolved(ResolvedExpr::FinalizeState {
                    function: Box::new(function),
                    columns: self.exprs_of(&f.columns)?,
                    raw_type: spark_type(required(&f.raw_type, "a finalized raw type")?)?,
                })
            }
            Kind::Field(f) => ExprNode::Resolved(ResolvedExpr::Field {
                base: self.expr_ref(f.base)?,
                ordinal: usize::try_from(f.ordinal)
                    .map_err(|_| corrupt("a field ordinal that does not fit"))?,
                name: f.name.clone(),
                data_type: spark_type(required(&f.data_type, "a field type")?)?,
                nullable: f.nullable,
            }),
        };
        let mut origin = Origin::UNKNOWN;
        if let Some(o) = &m.origin {
            if let Some(p) = o.plan_id {
                origin = origin.with_plan_id(PlanId(p));
            }
            if let Some(s) = &o.sql {
                origin = origin.with_sql(SourceId(s.source), Span::new(s.start, s.end));
            }
        }
        Ok(Expr::new(node).with_origin(origin))
    }

    fn function(&self, f: &pb::Function) -> Result<ResolvedFunction> {
        let id = match required(&f.id, "a function identity")? {
            pb::function::Id::Builtin(name) => FunctionId::Builtin(
                Builtin::from_name(name).ok_or_else(|| corrupt("an unknown canonical operator"))?,
            ),
            pb::function::Id::Registry(r) => FunctionId::Registry {
                name: r.name.clone(),
                id: r.id,
            },
            pb::function::Id::Udf(u) => FunctionId::Udf {
                name: u.name.clone(),
                version: u32::try_from(u.version)
                    .map_err(|_| corrupt("a UDF version out of range"))?,
            },
            pb::function::Id::PythonUdf(u) => FunctionId::PythonUdf {
                name: u.name.clone(),
                version: u32::try_from(u.version)
                    .map_err(|_| corrupt("a Python UDF version out of range"))?,
                eval_type: PythonEvalType::from_code(u.eval_type)
                    .ok_or_else(|| corrupt("an unknown Python UDF eval type"))?,
                thread_safe: u.thread_safe,
                arg_names: u.arg_names.iter().map(|n| n.name.clone()).collect(),
            },
        };
        let names = id.arg_names().len();
        if names != 0 && names != f.args.len() {
            return Err(corrupt(
                "a Python UDF call whose argument names do not match its arguments",
            ));
        }
        Ok(ResolvedFunction {
            id,
            kind: enum_map!(pb::FunctionKind, f.kind, "function kind", {
                Scalar => FunctionKind::Scalar,
                Aggregate => FunctionKind::Aggregate,
                Window => FunctionKind::Window,
                Generator => FunctionKind::Generator,
            })?,
            args: self.exprs_of(&f.args)?,
            distinct: f.distinct,
            filter: f.filter.map(|i| self.expr_ref(i)).transpose()?,
            // The format carries no `WITHIN GROUP` ordering: the analyzer
            // lowers a valid one into the aggregate before planning.
            within_group: Vec::new(),
            data_type: spark_type(required(&f.data_type, "a function type")?)?,
            nullable: f.nullable,
            deterministic: f.deterministic,
        })
    }
}

fn fetch_slot(s: &pb::FetchSlot) -> Result<FetchSlot> {
    use pb::fetch_slot::Kind;
    Ok(match required(&s.kind, "a late fetch slot")? {
        Kind::Input(i) => FetchSlot::Input(usize_of(*i)?),
        Kind::Fetched(i) => FetchSlot::Fetched(usize_of(*i)?),
    })
}

fn sort_keys(v: &[pb::SortKey]) -> Result<Vec<SortKey>> {
    v.iter()
        .map(|k| {
            Ok(SortKey {
                column: usize_of(k.column)?,
                descending: k.descending,
                nulls_first: k.nulls_first,
            })
        })
        .collect()
}

pub(crate) fn aggregate(a: &pb::AggregateNode) -> Result<AggregatePlan> {
    if a.distinct.len() != a.aggregates.len() {
        return Err(corrupt(
            "an aggregate whose distinct flags do not match its functions",
        ));
    }
    let group_by = usizes(&a.group_by)?;
    // A hint, but only ever the one grouping key: anything else is corrupt.
    let sorted_key = a.sorted_key.map(usize_of).transpose()?;
    if sorted_key.is_some_and(|k| group_by[..] != [k]) {
        return Err(corrupt(
            "a sorted-runs key that is not the aggregate's one key",
        ));
    }
    Ok(AggregatePlan {
        unsorted_map_keys_from: crate::decode_aggregate::map_order_boundary(a)?,
        group_by,
        aggregates: a
            .aggregates
            .iter()
            .map(aggregate_expr)
            .collect::<Result<_>>()?,
        distinct: a.distinct.clone(),
        output: enum_map!(pb::AggregateOutput, a.output, "aggregate output", {
            Final => AggregateOutput::Final,
            Partial => AggregateOutput::Partial,
        })?,
        unique_keys: a.unique_keys,
        sorted_key,
    })
}

/// An expand has a projection, and every projection has one item per output
/// column.
fn expand_shape(e: &pb::ExpandNode) -> Result<()> {
    if e.projections.is_empty() {
        return Err(corrupt("an expand without a projection"));
    }
    if e.projections
        .iter()
        .any(|p| p.items.len() != e.nullable.len())
    {
        return Err(corrupt(
            "an expand projection whose items do not match the nullability",
        ));
    }
    Ok(())
}

fn window_plan(w: &pb::WindowNode) -> Result<WindowPlan> {
    Ok(WindowPlan {
        partition_by: usizes(&w.partition_by)?,
        order_by: sort_keys(&w.order_by)?,
        functions: w
            .functions
            .iter()
            .map(window_function)
            .collect::<Result<_>>()?,
    })
}

fn group_limit(g: &pb::WindowGroupLimitNode) -> Result<GroupLimitPlan> {
    if g.limit == 0 {
        return Err(corrupt("a window group limit of 0 rows"));
    }
    Ok(GroupLimitPlan {
        partition_by: usizes(&g.partition_by)?,
        order_by: sort_keys(&g.order_by)?,
        function: enum_map!(pb::RankLikeFunction, g.function, "rank-like function", {
            RowNumber => RankLike::RowNumber,
            Rank => RankLike::Rank,
            DenseRank => RankLike::DenseRank,
        })?,
        limit: g.limit,
    })
}

fn keyed_merge(m: &pb::KeyedMergeNode) -> Result<KeyedMergePlan> {
    if m.key.is_empty() {
        return Err(corrupt("a keyed merge without a key"));
    }
    let pb::keyed_merge_node::Rule::Hudi(rule) = required(&m.rule, "a keyed merge's rule")?;
    Ok(KeyedMergePlan {
        key: usizes(&m.key)?,
        sequence: usize_of(m.sequence)?,
        rule: MergeRule::Hudi {
            kind: usize_of(rule.kind)?,
            ordering: rule.ordering.map(usize_of).transpose()?,
        },
    })
}

fn window_function(f: &pb::WindowFunctionPlan) -> Result<WindowFunctionPlan> {
    use pb::window_function_plan::Function;
    let function = match required(&f.function, "a window function")? {
        Function::RowNumber(_) => WindowFunction::RowNumber,
        Function::Rank(_) => WindowFunction::Rank,
        Function::DenseRank(_) => WindowFunction::DenseRank,
        Function::PercentRank(_) => WindowFunction::PercentRank,
        Function::CumeDist(_) => WindowFunction::CumeDist,
        Function::Ntile(buckets) => {
            if *buckets <= 0 {
                return Err(corrupt("an ntile with a bucket count below one"));
            }
            WindowFunction::Ntile(*buckets)
        }
        Function::Aggregate(a) => WindowFunction::Aggregate(aggregate_expr(a)?),
        Function::OffsetValue(o) => WindowFunction::Offset {
            input: usize_of(o.input)?,
            offset: o.offset,
            default: o.default.map(usize_of).transpose()?,
            ignore_nulls: o.ignore_nulls,
            data_type: type_from(&o.data_type)?,
        },
        Function::NthValue(o) => {
            if o.n <= 0 {
                return Err(corrupt("an nth_value of a row below one"));
            }
            WindowFunction::NthValue {
                input: usize_of(o.input)?,
                n: o.n,
                ignore_nulls: o.ignore_nulls,
                data_type: type_from(&o.data_type)?,
            }
        }
        Function::CounterDiff(o) => WindowFunction::CounterDiff {
            counter: usize_of(o.counter)?,
            start_time: o.start_time.map(usize_of).transpose()?,
            data_type: type_from(&o.data_type)?,
        },
    };
    let frame = required(&f.frame, "a window frame")?;
    let bound = |b: i32, offset: i64, range: &[u8]| {
        let bad = || corrupt("a RANGE window frame bound of the wrong width");
        enum_map!(pb::FrameBound, b, "window frame bound", {
            UnboundedPreceding => FrameBound::UnboundedPreceding,
            CurrentRow => FrameBound::CurrentRow,
            UnboundedFollowing => FrameBound::UnboundedFollowing,
            Offset => FrameBound::Offset(offset),
            RangeInt => FrameBound::RangeInt(i128::from_be_bytes(
                range.try_into().map_err(|_| bad())?,
            )),
            RangeFloat => FrameBound::RangeFloat(u64::from_be_bytes(
                range.try_into().map_err(|_| bad())?,
            )),
            RangeMonths => FrameBound::RangeMonths(i32::from_be_bytes(
                range.try_into().map_err(|_| bad())?,
            )),
            RangeDayTime => FrameBound::RangeDayTime(i64::from_be_bytes(
                range.try_into().map_err(|_| bad())?,
            )),
        })
    };
    Ok(WindowFunctionPlan {
        function,
        frame: WindowFrame {
            units: enum_map!(pb::FrameUnits, frame.units, "window frame unit", {
                Rows => FrameUnits::Rows,
                Range => FrameUnits::Range,
            })?,
            lower: bound(frame.lower, frame.lower_offset, &frame.lower_range)?,
            upper: bound(frame.upper, frame.upper_offset, &frame.upper_range)?,
        },
        filter: f.filter.map(usize_of).transpose()?,
        name: f.name.clone(),
    })
}

fn aggregate_expr(a: &pb::AggregateExpr) -> Result<AggregateExpr> {
    use pb::AggregateFunction as F;
    let ignore = a.ignore_nulls;
    // `listagg` carries its delimiter and ordering directions as
    // payload, built inline (the map below cannot fail a single arm).
    let function = enum_map!(F, a.function, "aggregate function", {
        Count => AggregateFunction::Count,
        Sum => AggregateFunction::Sum,
        Avg => AggregateFunction::Avg,
        Min => AggregateFunction::Min,
        Max => AggregateFunction::Max,
        First => AggregateFunction::First { ignore_nulls: ignore },
        Last => AggregateFunction::Last { ignore_nulls: ignore },
        CollectList => AggregateFunction::CollectList,
        CollectSet => AggregateFunction::CollectSet,
        VectorSum => AggregateFunction::VectorSum,
        VectorAvg => AggregateFunction::VectorAvg,
        BitAnd => AggregateFunction::BitAnd,
        BitOr => AggregateFunction::BitOr,
        BitXor => AggregateFunction::BitXor,
        RegrCount => AggregateFunction::RegrCount,
        RegrAvgx => AggregateFunction::RegrAvgx,
        RegrAvgy => AggregateFunction::RegrAvgy,
        RegrSxx => AggregateFunction::RegrSxx,
        RegrSyy => AggregateFunction::RegrSyy,
        RegrSxy => AggregateFunction::RegrSxy,
        RegrSlope => AggregateFunction::RegrSlope,
        RegrIntercept => AggregateFunction::RegrIntercept,
        RegrR2 => AggregateFunction::RegrR2,
        Mode => AggregateFunction::Mode,
        ModeBuilt => crate::decode_aggregate::mode_built_function(a)?,
        ModeMin => AggregateFunction::ModeMin,
        ModeMax => AggregateFunction::ModeMax,
        TrySum => AggregateFunction::TrySum,
        TryAvg => AggregateFunction::TryAvg,
        StddevSamp => AggregateFunction::StddevSamp,
        StddevPop => AggregateFunction::StddevPop,
        VarSamp => AggregateFunction::VarSamp,
        VarPop => AggregateFunction::VarPop,
        Skewness => AggregateFunction::Skewness,
        Kurtosis => AggregateFunction::Kurtosis,
        Corr => AggregateFunction::Corr,
        CovarSamp => AggregateFunction::CovarSamp,
        CovarPop => AggregateFunction::CovarPop,
        Product => AggregateFunction::Product,
        AnyValue => AggregateFunction::AnyValue { ignore_nulls: ignore },
        MaxBy => AggregateFunction::MaxBy,
        MinBy => AggregateFunction::MinBy,
        MaxByKeyFirst => AggregateFunction::MaxByKeyFirst,
        MinByKeyFirst => AggregateFunction::MinByKeyFirst,
        BitmapConstructAgg => AggregateFunction::BitmapConstructAgg,
        BitmapOrAgg => AggregateFunction::BitmapOrAgg,
        BitmapAndAgg => AggregateFunction::BitmapAndAgg,
        HllSketchAgg => crate::decode_sketch::hll_sketch_function(a, true)?,
        HllUnionAgg => crate::decode_sketch::hll_sketch_function(a, false)?,
        CountMinSketch => crate::decode_sketch::count_min_function(a)?,
        ApproxTopK => crate::decode_sketch::top_k_function(a, crate::decode_sketch::TopKKind::Agg)?,
        ApproxTopKAccumulate => {
            crate::decode_sketch::top_k_function(a, crate::decode_sketch::TopKKind::Accumulate)?
        },
        ApproxTopKCombine => {
            crate::decode_sketch::top_k_function(a, crate::decode_sketch::TopKKind::Combine)?
        },
        ThetaSketchAgg => crate::decode_sketch::theta_sketch_function(a, ThetaKind::Sketch)?,
        ThetaUnionAgg => crate::decode_sketch::theta_sketch_function(a, ThetaKind::Union)?,
        ThetaIntersectionAgg => crate::decode_sketch::theta_sketch_function(a, ThetaKind::Intersection)?,
        TupleSketchAggDouble => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Sketch, false)?,
        TupleSketchAggInteger => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Sketch, true)?,
        TupleUnionAggDouble => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Union, false)?,
        TupleUnionAggInteger => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Union, true)?,
        TupleIntersectionAggDouble => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Intersection, false)?,
        TupleIntersectionAggInteger => crate::decode_sketch::tuple_sketch_function(a, ThetaKind::Intersection, true)?,
        KllSketchAggBigint => crate::decode_sketch::kll_sketch_function(a, KllType::Bigint, true)?,
        KllSketchAggFloat => crate::decode_sketch::kll_sketch_function(a, KllType::Float, true)?,
        KllSketchAggDouble => crate::decode_sketch::kll_sketch_function(a, KllType::Double, true)?,
        KllMergeAggBigint => crate::decode_sketch::kll_sketch_function(a, KllType::Bigint, false)?,
        KllMergeAggFloat => crate::decode_sketch::kll_sketch_function(a, KllType::Float, false)?,
        KllMergeAggDouble => crate::decode_sketch::kll_sketch_function(a, KllType::Double, false)?,
        Listagg => if a.listagg_desc.len() != a.listagg_nulls_first.len() {
            return Err(corrupt("a listagg state of another shape than its orders"));
        } else {
            AggregateFunction::ListAgg {
                delimiter: a.listagg_delimiter.clone(),
                orders: a
                    .listagg_desc
                    .iter()
                    .zip(&a.listagg_nulls_first)
                    .map(|(&desc, &nulls)| (desc, nulls))
                    .collect(),
            }
        },
        Percentile => crate::decode_aggregate::percentile_function(a)?,
        PercentileApprox => crate::decode_aggregate::percentile_approx_function(a)?,
        PercentileDisc => crate::decode_aggregate::percentile_disc_function(a)?,
        ApproxCountDistinct => crate::decode_aggregate::hll_function(a)?,
        HistogramNumeric => crate::decode_aggregate::histogram_function(a)?,
        Udf => AggregateFunction::Udf(Box::new(crate::decode_aggregate::udaf_call(a.udaf.as_deref())?)),
    })?;
    if a.udaf.is_some() && !matches!(function, AggregateFunction::Udf(_)) {
        return Err(corrupt("an aggregate UDF call on another function"));
    }
    if !matches!(function, AggregateFunction::ListAgg { .. })
        && (!a.listagg_delimiter.is_empty()
            || !a.listagg_desc.is_empty()
            || !a.listagg_nulls_first.is_empty())
    {
        return Err(corrupt("a listagg payload on another function"));
    }
    if !a.mode_value.is_empty() && !matches!(function, AggregateFunction::ModeBuilt { .. }) {
        return Err(corrupt("a built mode value on another function"));
    }
    let takes_ignore = matches!(
        function,
        AggregateFunction::First { .. }
            | AggregateFunction::Last { .. }
            | AggregateFunction::AnyValue { .. }
    );
    if ignore && !takes_ignore {
        return Err(corrupt("`ignore_nulls` on a function without it"));
    }
    let args = usizes(&a.args)?;
    if let AggregateFunction::Udf(call) = &function
        && a.input == pb::AggregateInput::Raw as i32
        && call.args.len() != args.len()
    {
        return Err(corrupt(
            "an aggregate UDF with another argument count than its call",
        ));
    }
    if let AggregateFunction::ListAgg { orders, .. } = &function
        && args.len() != orders.len() + 1
    {
        return Err(corrupt(
            "a listagg with another argument count than its orders",
        ));
    }
    let arg_type = type_from(&a.arg_type)?;
    if let AggregateFunction::ModeBuilt { value } = &function
        && !value.fits(&arg_type)
    {
        return Err(corrupt("a built mode value that its type cannot have"));
    }
    Ok(AggregateExpr {
        function,
        args,
        input: enum_map!(pb::AggregateInput, a.input, "aggregate input", {
            Raw => AggInput::Raw,
            State => AggInput::State,
        })?,
        arg_type,
        name: a.name.clone(),
        mask: a.mask.map(usize_of).transpose()?,
        element: if a.result_element.is_empty() {
            None
        } else {
            match schema_from(&a.result_element)?.fields().iter().as_slice() {
                [field] => Some(Arc::clone(field)),
                _ => return Err(corrupt("an aggregate element that is not one field")),
            }
        },
    })
}

fn join_type(t: i32) -> Result<JoinType> {
    enum_map!(pb::JoinType, t, "join type", {
        Inner => JoinType::Inner,
        LeftOuter => JoinType::LeftOuter,
        LeftSemi => JoinType::LeftSemi,
        LeftAnti => JoinType::LeftAnti,
        NullAwareAnti => JoinType::NullAwareAnti,
        Existence => JoinType::Existence,
        RightSemi => JoinType::RightSemi,
        RightAnti => JoinType::RightAnti,
        RightOuter => JoinType::RightOuter,
        FullOuter => JoinType::FullOuter,
    })
}

fn distribution(d: i32) -> Result<JoinDistribution> {
    // v1 bytes carry no distribution (`UNSPECIFIED`): they predate the
    // partitioned join, when every hash join broadcast its build.
    Ok(match pb::JoinDistribution::try_from(d) {
        Ok(pb::JoinDistribution::Unspecified | pb::JoinDistribution::Broadcast) => {
            JoinDistribution::Broadcast
        }
        Ok(pb::JoinDistribution::Partitioned) => JoinDistribution::Partitioned,
        Err(_) => return Err(corrupt("an unknown join distribution")),
    })
}

fn partitioning(p: &pb::Partitioning) -> Result<Partitioning> {
    use pb::partitioning::Kind;
    Ok(match required(&p.kind, "a partitioning kind")? {
        Kind::Hash(h) => Partitioning::Hash {
            keys: usizes(&h.keys)?,
            // Not `enum_map!`: 0 is not "unspecified" here but the scheme of
            // plans written before the field existed.
            scheme: match pb::HashScheme::try_from(h.scheme) {
                Ok(pb::HashScheme::Unpinned) => HashScheme::Unpinned,
                Ok(pb::HashScheme::KeyGroupV1) => HashScheme::KeyGroupV1,
                Ok(pb::HashScheme::KeyGroupV2) => HashScheme::KeyGroupV2,
                Err(_) => return Err(corrupt("an unknown hash scheme")),
            },
        },
        Kind::Single(_) => Partitioning::Single,
        Kind::Broadcast(_) => Partitioning::Broadcast,
        Kind::RoundRobin(_) => Partitioning::RoundRobin,
        Kind::Range(r) => Partitioning::Range {
            keys: sort_keys(&r.keys)?,
        },
    })
}

fn join_filter(f: &pb::JoinFilter) -> Result<JoinFilterPlan> {
    let o = required(&f.options, "filter options")?;
    // A bound column is one side of a residual's comparison: a two-sided
    // range over it would drop probe rows the residual keeps.
    if f.bound_column.is_some() && o.side == pb::RangeSide::Both as i32 {
        return Err(corrupt("a bound column on a two-sided range"));
    }
    Ok(JoinFilterPlan {
        id: FilterId(f.id),
        key: usize_of(f.key)?,
        options: KeyFilterOptions {
            max_values: usize_of(o.max_values)?,
            exact_max_values: usize_of(o.exact_max_values)?,
            bloom: o.bloom,
            scan_waits: o.scan_waits,
            bloom_max_items: o.bloom_max_items,
            bloom_max_bytes: usize_of(o.bloom_max_bytes)?,
            bloom_fpp: o.bloom_fpp,
            bloom_max_fpp: o.bloom_max_fpp,
            bloom_bytes: o.bloom_bytes,
            bloom_spill_bytes: o.bloom_spill_bytes,
            side: match pb::RangeSide::try_from(o.side) {
                Ok(pb::RangeSide::Both) => krishiv_io::RangeSide::Both,
                Ok(pb::RangeSide::Upper) => krishiv_io::RangeSide::Upper,
                Ok(pb::RangeSide::Lower) => krishiv_io::RangeSide::Lower,
                Err(_) => return Err(corrupt("an unknown range side")),
            },
        },
        column: f.bound_column.map(usize_of).transpose()?,
    })
}

pub(crate) fn bound_column(c: &pb::BoundColumn) -> Result<BoundColumn> {
    Ok(BoundColumn {
        id: AttrId(c.id),
        name: c.name.clone(),
        data_type: spark_type(required(&c.data_type, "a column type")?)?,
        nullable: c.nullable,
    })
}

pub(crate) fn read_source(m: &pb::ReadSource) -> Result<ReadSource> {
    use pb::read_source::Kind;
    let options = |m: &BTreeMap<String, pb::OptionValue>| {
        m.iter()
            .map(|(k, v)| Ok((k.clone(), option(v)?)))
            .collect::<Result<BTreeMap<_, _>>>()
    };
    Ok(match required(&m.kind, "a source kind")? {
        Kind::Table(t) => ReadSource::Table {
            time_travel: None,
            name: t.name.clone(),
            options: options(&t.options)?,
        },
        Kind::Files(f) => {
            let files = ReadSource::files(
                f.format.clone(),
                f.paths.iter().map(option).collect::<Result<_>>()?,
                options(&f.options)?,
            );
            match f.schema.as_ref().map(spark_type).transpose()? {
                None => files,
                Some(DataType::Struct(schema)) => files.with_schema(schema),
                Some(_) => return Err(corrupt("a declared file schema that is not a struct")),
            }
        }
        Kind::Local(l) => {
            let hash: [u8; 32] = l
                .hash
                .as_slice()
                .try_into()
                .map_err(|_| corrupt("a local relation hash that is not 32 bytes"))?;
            let batches = usize::try_from(l.batches)
                .map_err(|_| corrupt("a local relation batch count that does not fit"))?;
            ReadSource::Local(krishiv_plan::LocalRelation::from_decoded(
                schema_from(&l.schema)?,
                hash,
                batches,
                l.rows,
                l.bytes,
            ))
        }
    })
}

fn option(m: &pb::OptionValue) -> Result<OptionValue> {
    Ok(match required(&m.kind, "an option value")? {
        pb::option_value::Kind::Plain(s) => OptionValue::Plain(s.clone()),
        pb::option_value::Kind::Secret(r) => OptionValue::Secret(SecretValue::Reference {
            scope: r.scope.clone(),
            key: r.key.clone(),
        }),
    })
}

fn write_plan(m: &pb::WritePlan) -> Result<WritePlan> {
    if m.format.is_empty() {
        return Err(corrupt("a write plan without a format"));
    }
    if m.job_uuid.is_empty() {
        return Err(corrupt("a write plan without a job id"));
    }
    if m.store.is_empty() {
        return Err(corrupt("a write plan without a store"));
    }
    Ok(WritePlan {
        format: m.format.clone(),
        options: m
            .options
            .iter()
            .map(|(k, v)| Ok((k.clone(), option(v)?)))
            .collect::<Result<BTreeMap<_, _>>>()?,
        store: m.store.clone(),
        dir: m.dir.clone(),
        job_uuid: m.job_uuid.clone(),
        max_records_per_file: m.max_records_per_file,
        target_file_bytes: m.target_file_bytes,
        partition_by: usizes(&m.partition_by)?,
        column_types: m
            .column_types
            .iter()
            .map(|c| {
                let t = c
                    .data_type
                    .as_ref()
                    .ok_or_else(|| corrupt("a write column without a type"))?;
                Ok((usize_of(c.column)?, spark_type(t)?))
            })
            .collect::<Result<_>>()?,
        bucket: crate::decode_bucket::bucket_of(m.bucket.as_ref())?,
    })
}

/// The precision of a nanosecond timestamp kind: 7 to 9 (a lower one is the
/// microsecond kind, so it never travels as these).
fn nanos_precision(p: u32) -> Result<u8> {
    match u8::try_from(p) {
        Ok(p @ 7..=9) => Ok(p),
        _ => Err(corrupt("an invalid nanosecond timestamp type")),
    }
}

pub(crate) fn spark_type(t: &pb::DataType) -> Result<DataType> {
    use pb::data_type::Kind;
    let data_type = enum_map!(Kind, t.kind, "type", {
        Null => DataType::Null,
        Boolean => DataType::Boolean,
        Byte => DataType::Byte,
        Short => DataType::Short,
        Integer => DataType::Integer,
        Long => DataType::Long,
        Float => DataType::Float,
        Double => DataType::Double,
        String => DataType::String,
        Binary => DataType::Binary,
        Decimal => DataType::Decimal(decimal(t)?),
        Date => DataType::Date,
        Timestamp => DataType::Timestamp,
        TimestampNtz => DataType::TimestampNtz,
        Nested => nested(t)?,
        Time => DataType::time(t.precision).map_err(|_| corrupt("an invalid time type"))?,
        TimestampNanos => DataType::TimestampNanos {
            precision: nanos_precision(t.precision)?,
        },
        TimestampNtzNanos => DataType::TimestampNtzNanos {
            precision: nanos_precision(t.precision)?,
        },
        Geometry => DataType::geometry(Srid::from_i32(t.srid))
            .map_err(|_| corrupt("an invalid geometry type"))?,
        Geography => DataType::geography(Srid::from_i32(t.srid))
            .map_err(|_| corrupt("an invalid geography type"))?,
        YearMonthInterval => interval_year_month(t)?,
        DayTimeInterval => interval_day_time(t)?,
        CalendarInterval => DataType::CalendarInterval,
        CollatedString => collated_string(t)?,
        Variant => DataType::Variant,
        Udt => crate::decode_udt::udt(t)?,
    })?;
    let (precision, scale, srid) = match data_type {
        DataType::Decimal(_) => (true, true, false),
        DataType::Time { .. }
        | DataType::TimestampNanos { .. }
        | DataType::TimestampNtzNanos { .. } => (true, false, false),
        DataType::Geometry { .. } | DataType::Geography { .. } => (false, false, true),
        _ => (false, false, false),
    };
    let (year_month, day_time) = match data_type {
        DataType::YearMonthInterval { .. } => (true, false),
        DataType::DayTimeInterval { .. } => (false, true),
        _ => (false, false),
    };
    if (!precision && t.precision != 0)
        || (!scale && t.scale != 0)
        || (!srid && t.srid != 0)
        || (!year_month && (t.ym_start != 0 || t.ym_end != 0))
        || (!day_time && (t.dt_start != 0 || t.dt_end != 0))
    {
        return Err(corrupt("a type parameter on a type that has none"));
    }
    if !data_type.is_nested() && !matches!(data_type, DataType::Udt(_)) && !t.json.is_empty() {
        return Err(corrupt("a JSON form on a type that is not nested"));
    }
    if !matches!(data_type, DataType::CollatedString(_)) && !t.collation.is_empty() {
        return Err(corrupt(
            "a collation on a type that is not a collated string",
        ));
    }
    Ok(data_type)
}

/// A collated string type from its collation's canonical name: only the
/// form the encoder writes, so the plan encodes to the same bytes. The
/// INDETERMINATE collation is `null`.
fn collated_string(t: &pb::DataType) -> Result<DataType> {
    if t.collation == Collation::INDETERMINATE.name() {
        return Ok(DataType::CollatedString(Collation::INDETERMINATE));
    }
    match Collation::parse(&t.collation) {
        Ok(c) if !c.is_utf8_binary() && !c.is_indeterminate() && c.name() == t.collation => {
            Ok(DataType::CollatedString(c))
        }
        _ => Err(corrupt("an invalid collation")),
    }
}

fn interval_year_month(t: &pb::DataType) -> Result<DataType> {
    DataType::year_month_interval(year_month_field(t.ym_start)?, year_month_field(t.ym_end)?)
        .map_err(|_| corrupt("an invalid interval type"))
}

fn interval_day_time(t: &pb::DataType) -> Result<DataType> {
    DataType::day_time_interval(day_time_field(t.dt_start)?, day_time_field(t.dt_end)?)
        .map_err(|_| corrupt("an invalid interval type"))
}

/// A nested type from its Spark JSON (depth-bounded by `from_json`).
fn nested(t: &pb::DataType) -> Result<DataType> {
    // Only the canonical form the encoder writes: bytes decode to a plan
    // that encodes to the same bytes. The canonical reading also takes the
    // INDETERMINATE collation (`string collate null`), which `from_json` refuses.
    match DataType::from_canonical_json(&t.json) {
        Ok(d) if d.is_nested() && d.json() == t.json => Ok(d),
        _ => Err(corrupt("an invalid nested type")),
    }
}

fn decimal(t: &pb::DataType) -> Result<DecimalType> {
    DecimalType::try_new(t.precision, t.scale).map_err(|_| corrupt("an invalid decimal type"))
}

fn narrow<T: TryFrom<i32>>(v: i32) -> Result<T> {
    T::try_from(v).map_err(|_| corrupt("a literal out of range for its type"))
}

fn literal(l: &pb::Literal) -> Result<Literal> {
    literal_at(l, 0)
}

/// `l`, `depth` literals inside a nested literal: the type bounds the depth of
/// a valid one, and the bound keeps a hostile chain from recursing further.
fn literal_at(l: &pb::Literal, depth: usize) -> Result<Literal> {
    use pb::literal::Kind;
    if depth > DataType::MAX_NESTING_DEPTH {
        return Err(corrupt("a nested literal deeper than a type may be"));
    }
    let member = |m: &pb::Literal| {
        // The options map is its own feature and never a member (the encoder
        // refuses it).
        if matches!(m.kind, Some(Kind::Map(_))) {
            return Err(corrupt("an options map inside a nested literal"));
        }
        literal_at(m, depth + 1)
    };
    Ok(match required(&l.kind, "a literal kind")? {
        Kind::Null(n) => Literal::Null(n.data_type.as_ref().map(spark_type).transpose()?),
        Kind::Boolean(v) => Literal::Boolean(*v),
        Kind::Byte(v) => Literal::Byte(narrow(*v)?),
        Kind::Short(v) => Literal::Short(narrow(*v)?),
        Kind::Integer(v) => Literal::Integer(*v),
        Kind::Long(v) => Literal::Long(*v),
        Kind::Float(v) => Literal::Float(*v),
        Kind::Double(v) => Literal::Double(*v),
        Kind::Decimal(d) => {
            let bytes: [u8; 16] = d
                .unscaled
                .as_slice()
                .try_into()
                .map_err(|_| corrupt("a decimal literal that is not 16 bytes"))?;
            let unscaled = i128::from_le_bytes(bytes);
            let data_type = decimal(required(&d.data_type, "a decimal type")?)?;
            // Spark's Decimal holds |unscaled| < 10^precision; 10^38 fits i128.
            if unscaled.unsigned_abs() >= 10_u128.pow(u32::from(data_type.precision())) {
                return Err(corrupt("a decimal literal beyond its precision"));
            }
            Literal::Decimal {
                unscaled,
                data_type,
            }
        }
        Kind::String(v) => Literal::String(v.clone()),
        Kind::Binary(v) => Literal::Binary(v.clone()),
        Kind::Date(v) => Literal::Date(*v),
        Kind::Timestamp(v) => Literal::Timestamp(*v),
        Kind::TimestampNtz(v) => Literal::TimestampNtz(*v),
        Kind::YearMonth(v) => {
            let (start, end) = (year_month_field(v.start)?, year_month_field(v.end)?);
            DataType::year_month_interval(start, end)
                .map_err(|_| corrupt("an invalid interval literal"))?;
            Literal::YearMonthInterval {
                months: v.months,
                start,
                end,
            }
        }
        Kind::DayTime(v) => {
            let (start, end) = (day_time_field(v.start)?, day_time_field(v.end)?);
            DataType::day_time_interval(start, end)
                .map_err(|_| corrupt("an invalid interval literal"))?;
            Literal::DayTimeInterval {
                micros: v.micros,
                start,
                end,
            }
        }
        Kind::Calendar(v) => Literal::CalendarInterval {
            months: v.months,
            days: v.days,
            micros: v.micros,
        },
        // Bounded by the plan's byte limit: every entry takes wire bytes.
        Kind::Map(v) => Literal::Map(
            v.entries
                .iter()
                .map(|e| (e.key.clone(), e.value.clone()))
                .collect(),
        ),
        Kind::Array(v) => {
            let DataType::Array(t) = spark_type(required(&v.data_type, "an array literal type")?)?
            else {
                return Err(corrupt("an array literal whose type is not an array"));
            };
            Literal::array(
                (*t).clone(),
                v.elements.iter().map(member).collect::<Result<_>>()?,
            )
            .map_err(|_| corrupt("an array literal that does not fit its type"))?
        }
        Kind::KeyValueMap(v) => {
            let DataType::Map(t) = spark_type(required(&v.data_type, "a map literal type")?)?
            else {
                return Err(corrupt("a map literal whose type is not a map"));
            };
            let entries = v
                .entries
                .iter()
                .map(|e| {
                    Ok((
                        member(required(&e.key, "a map literal key")?)?,
                        member(required(&e.value, "a map literal value")?)?,
                    ))
                })
                .collect::<Result<_>>()?;
            Literal::key_value_map((*t).clone(), entries)
                .map_err(|_| corrupt("a map literal that does not fit its type"))?
        }
        Kind::Struct(v) => {
            let DataType::Struct(t) = spark_type(required(&v.data_type, "a struct literal type")?)?
            else {
                return Err(corrupt("a struct literal whose type is not a struct"));
            };
            Literal::struct_value(t, v.fields.iter().map(member).collect::<Result<_>>()?)
                .map_err(|_| corrupt("a struct literal that does not fit its type"))?
        }
    })
}

fn year_month_field(v: i32) -> Result<YearMonthField> {
    enum_map!(pb::YearMonthField, v, "interval field", {
        Year => YearMonthField::Year,
        Month => YearMonthField::Month,
    })
}

fn day_time_field(v: i32) -> Result<DayTimeField> {
    enum_map!(pb::DayTimeField, v, "interval field", {
        Day => DayTimeField::Day,
        Hour => DayTimeField::Hour,
        Minute => DayTimeField::Minute,
        Second => DayTimeField::Second,
    })
}

/// A Python relation node's UDF, frame sides and declared result.
fn python_relation(p: &pb::PythonRelation) -> Result<krishiv_exec::physical::PythonRelationPlan> {
    let u = required(&p.udf, "a Python relation UDF identity")?;
    if !u.arg_names.is_empty() {
        return Err(corrupt("a Python relation UDF with argument names"));
    }
    let udf = krishiv_plan::PythonUdfRef {
        name: u.name.clone(),
        version: u32::try_from(u.version)
            .map_err(|_| corrupt("a Python UDF version out of range"))?,
        eval_type: PythonEvalType::from_code(u.eval_type)
            .ok_or_else(|| corrupt("an unknown Python UDF eval type"))?,
        thread_safe: u.thread_safe,
        deterministic: p.deterministic,
    };
    let sides = p
        .sides
        .iter()
        .map(|s| {
            if s.names.len() != s.columns.len() || s.types.len() != s.columns.len() {
                return Err(corrupt("a Python frame side of uneven lengths"));
            }
            Ok(krishiv_exec::physical::PythonFrameSide {
                columns: usizes(&s.columns)?,
                names: s.names.clone(),
                types: s.types.iter().map(spark_type).collect::<Result<_>>()?,
            })
        })
        .collect::<Result<_>>()?;
    let output = p
        .output
        .iter()
        .map(|c| {
            Ok(krishiv_exec::physical::PythonOutputColumn {
                name: c.name.clone(),
                data_type: spark_type(required(&c.data_type, "a Python result type")?)?,
                nullable: c.nullable,
            })
        })
        .collect::<Result<_>>()?;
    Ok(krishiv_exec::physical::PythonRelationPlan { udf, sides, output })
}
