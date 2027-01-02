// SPDX-License-Identifier: Apache-2.0
//! Plan-building helpers: carrier casts, projections, naming, sampling and error constructors.

use super::*;
use crate::physical::StreamSourcePlan;

/// The largest attribute id in `root` (expressions and subqueries
/// included), to number the planner's own columns above it.
pub(super) fn max_id(root: &LogicalPlan) -> u64 {
    let mut max = 0;
    let mut stack = vec![root];
    let mut seen = std::collections::HashSet::new();
    while let Some(p) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(p)) {
            continue;
        }
        if let Some(out) = p.resolved_output() {
            max = out.iter().map(|c| c.id.0).fold(max, u64::max);
        }
        if let PlanNode::Shift { offset, input } = &p.node
            && let Some(out) = input.resolved_output()
        {
            max = out
                .iter()
                .map(|c| c.id.0.saturating_add(*offset))
                .fold(max, u64::max);
        }
        p.for_each_child(&mut |c| stack.push(c));
        p.for_each_expr(&mut |e| {
            let mut exprs = vec![e.as_ref()];
            while let Some(e) = exprs.pop() {
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(plan);
                }
                e.for_each_child(&mut |c| exprs.push(c));
            }
        });
    }
    max
}

/// The attributes `root` reads: every column an expression of any node (subquery plans included) refers
/// to, the output of the root, and the whole input of a node that reads its input positionally (a union,
/// a set operation, a `DISTINCT`). A scan's carrier column (kept only to count rows) is not among them.
/// A node that renumbers or renames attributes (`Shift`, a CTE reference) can hide a reference, which is
/// the safe side for its one use, `QUERY_ONLY_CORRUPT_RECORD_COLUMN`: it never refuses a valid query.
pub(super) fn referenced_attrs(root: &Arc<LogicalPlan>) -> HashSet<AttrId> {
    let mut out: HashSet<AttrId> = HashSet::new();
    if let Some(o) = root.resolved_output() {
        out.extend(o.iter().map(|c| c.id));
    }
    let mut stack = vec![root];
    let mut seen = HashSet::new();
    while let Some(p) = stack.pop() {
        if !seen.insert(Arc::as_ptr(p)) {
            continue;
        }
        if matches!(
            p.node,
            PlanNode::Union { .. } | PlanNode::SetOp { .. } | PlanNode::Distinct { .. }
        ) {
            p.for_each_child(&mut |c| {
                if let Some(o) = c.resolved_output() {
                    out.extend(o.iter().map(|c| c.id));
                }
            });
        }
        p.for_each_child(&mut |c| stack.push(c));
        p.for_each_expr(&mut |e| {
            let mut exprs = vec![e.as_ref()];
            while let Some(e) = exprs.pop() {
                match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) => {
                        out.insert(c.id);
                    }
                    ExprNode::Subquery { plan, .. } => stack.push(plan),
                    _ => {}
                }
                e.for_each_child(&mut |c| exprs.push(c));
            }
        });
    }
    out
}

/// The Arrow type each column of a union has in every input, and whether
/// every branch converts to it: the type the inputs all store it in (kept
/// as is), or, where they differ, the canonical Arrow type of its Spark
/// type — except a `string` column with a binary-safe branch (non-UTF-8
/// bytes in a binary carrier), which rides on `BinaryView`: the canonical
/// `Utf8View` would route the branch through the validating `STRING` cast
/// and raise `INVALID_UTF8_STRING`. An input column of another Spark type
/// than the union's is an error.
pub(super) fn union_carriers(
    out: &[BoundColumn],
    branches: &[(Vec<BoundColumn>, Planned)],
) -> Result<Vec<(arrow_schema::DataType, bool)>> {
    let mut carriers = Vec::with_capacity(out.len());
    for (i, o) in out.iter().enumerate() {
        let mut stored = Vec::with_capacity(branches.len());
        for (cols, planned) in branches {
            let c = cols
                .get(i)
                .ok_or_else(|| internal("union inputs of different widths"))?;
            stored.push((c, planned.stored(planned.column(c.id)?)?));
        }
        let first = stored.first().map(|(_, t)| *t);
        let (carrier, mixed) = if stored.iter().all(|(_, t)| Some(*t) == first) {
            (first.cloned(), false)
        } else if stored.iter().all(|(c, _)| c.data_type == o.data_type) {
            let binary = is_binary_safe_string(&o.data_type, stored.iter().map(|(_, t)| *t));
            (
                Some(if binary {
                    arrow_schema::DataType::BinaryView
                } else {
                    o.data_type.to_arrow()
                }),
                binary,
            )
        } else {
            return Err(internal("union inputs of different physical types"));
        };
        carriers.push((
            carrier.ok_or_else(|| internal("a union without inputs"))?,
            mixed,
        ));
    }
    Ok(carriers)
}

/// Whether the `string` column stored as `stored` needs a binary union
/// carrier: some branch holds it in a binary Arrow type, whose bytes are not
/// necessarily valid UTF-8, so the validating `STRING` cast is not a way to
/// meet the branches.
pub(crate) fn is_binary_safe_string<'a>(
    spark: &krishiv_types::DataType,
    mut stored: impl Iterator<Item = &'a arrow_schema::DataType>,
) -> bool {
    *spark == krishiv_types::DataType::String
        && stored.any(|t| {
            matches!(
                t,
                arrow_schema::DataType::BinaryView
                    | arrow_schema::DataType::Binary
                    | arrow_schema::DataType::LargeBinary
            )
        })
}

/// The Spark type a union branch casts to so its column lands on `carrier`:
/// the column's own Spark type — unless the carrier is a binary-safe
/// `string` union's `BinaryView`, whose Spark type is `binary`, so the cast
/// is a byte-preserving reinterpretation, never a validating string cast.
pub(crate) fn carrier_cast_target(
    spark: &krishiv_types::DataType,
    carrier: &arrow_schema::DataType,
) -> krishiv_types::DataType {
    if *spark == krishiv_types::DataType::String && *carrier == arrow_schema::DataType::BinaryView {
        krishiv_types::DataType::Binary
    } else {
        spark.clone()
    }
}

/// The id of a plain (or aliased plain) column expression.
pub(crate) fn column_of(e: &Expr) -> Option<AttrId> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => column_of(expr),
        _ => None,
    }
}

/// Whether the plan declares `e`'s output attribute nullable: an alias's or a
/// column's own flag (a computed expression declares none of its own).
pub(crate) fn declared_nullable(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => c.nullable,
        ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => output.nullable,
        _ => false,
    }
}

/// Exactly `output`'s columns of `planned`, in order, under their names.
pub(crate) fn select(planned: Planned, output: &[BoundColumn], name: &str) -> Result<Planned> {
    let ids: Vec<AttrId> = output.iter().map(|c| c.id).collect();
    let named = planned.schema.fields().len() == output.len()
        && planned
            .schema
            .fields()
            .iter()
            .zip(output)
            .all(|(f, c)| f.name() == &c.name);
    if planned.layout == ids && named {
        return Ok(planned);
    }
    let mut items = Vec::with_capacity(output.len());
    let mut columns_only = Vec::with_capacity(output.len());
    for c in output {
        let index = planned.column(c.id)?;
        items.push(ProjectItemPlan::Column {
            index,
            name: Some(c.name.clone()),
        });
        columns_only.push(ProjectItem::aliased(index, &c.name));
    }
    // Columns only: the schema needs no expression environment.
    let schema = Project::try_new(&planned.schema, columns_only)?.schema();
    let detail = columns(output);
    let input_layout = planned.layout.clone();
    Ok(planned.wrap(
        |input| PhysNode::Project {
            input,
            layout: input_layout,
            items,
            nullable: None,
            subqueries: Vec::new(),
        },
        schema,
        ids,
        (name, detail),
    ))
}

/// `range(start, end, step, numSlices)`: one `id BIGINT NOT NULL` column.
pub(crate) fn range_node(
    start: i64,
    end: i64,
    step: i64,
    num_slices: Option<u32>,
    output: &krishiv_plan::BoundColumn,
) -> Planned {
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    Planned {
        ordering: Vec::new(),
        schema,
        node: PhysNode::Range(crate::physical::RangeNode {
            start,
            end,
            step,
            num_slices,
            output: output.id,
        }),
        layout: vec![output.id],
        explain: ExplainNode::leaf(
            "Range",
            &match num_slices {
                Some(n) => format!("[{start}, {end}, step {step}, slices {n}]"),
                None => format!("[{start}, {end}, step {step}]"),
            },
        ),
        sites: Vec::new(),
        placement: Placement::Unknown,
    }
}

/// One row without columns (`SELECT` without `FROM`).
pub(crate) fn one_row() -> Planned {
    Planned {
        ordering: Vec::new(),
        schema: Arc::new(Schema::empty()),
        node: PhysNode::OneRow,
        layout: Vec::new(),
        explain: ExplainNode::leaf("OneRowRelation", ""),
        sites: Vec::new(),
        placement: Placement::Single,
    }
}

/// A streaming query's source; only `krishiv-stream` runs the plan it is in.
pub(crate) fn stream_source(scan: &krishiv_plan::StreamScan) -> Planned {
    let fields: Vec<_> = scan
        .output
        .iter()
        .map(|c| arrow_schema::Field::new(&c.name, c.data_type.to_arrow(), c.nullable))
        .collect();
    Planned {
        ordering: Vec::new(),
        schema: Arc::new(Schema::new(fields)),
        node: PhysNode::StreamSource(StreamSourcePlan {
            source: scan.source.clone(),
            output: scan.output.clone(),
        }),
        layout: scan.output.iter().map(|c| c.id).collect(),
        explain: ExplainNode::leaf("StreamSource", format!("[{}]", columns(&scan.output))),
        sites: Vec::new(),
        placement: Placement::Unknown,
    }
}

/// The schema of `l`'s columns then `r`'s.
pub(crate) fn concat_schemas(l: &SchemaRef, r: &SchemaRef) -> SchemaRef {
    let fields: Vec<_> = l.fields().iter().chain(r.fields()).cloned().collect();
    Arc::new(Schema::new(fields))
}

/// A `LIMIT` or `OFFSET`'s literal row count.
pub(super) fn limit_value(e: &Expr) -> Result<u64> {
    match &e.node {
        ExprNode::Literal(Literal::Integer(v)) => u64::try_from(*v)
            .map_err(|_| internal("a negative LIMIT or OFFSET reached the planner")),
        _ => Err(eval::unsupported_expr(e)),
    }
}

pub(crate) fn source_name(scan: &krishiv_plan::Scan) -> String {
    match &scan.source {
        krishiv_plan::ReadSource::Table { name, .. } => name.join("."),
        krishiv_plan::ReadSource::Files { format, .. } => format!("{format} files"),
        krishiv_plan::ReadSource::Local(_) => "LocalRelation".to_owned(),
        _ => "source".to_owned(),
    }
}

pub(crate) fn columns(cols: &[BoundColumn]) -> String {
    cols.iter()
        .map(|c| format!("{}#{}", c.name, c.id.0))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn list(exprs: &[Arc<Expr>]) -> String {
    format!(
        "[{}]",
        exprs
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    )
}

pub(crate) fn orders(order: &[SortOrder]) -> String {
    let text = order.iter().map(|o| {
        let dir = match o.direction {
            SortDirection::Ascending => "ASC",
            SortDirection::Descending => "DESC",
        };
        let nulls = match o.nulls {
            NullOrdering::NullsFirst => "NULLS FIRST",
            NullOrdering::NullsLast => "NULLS LAST",
        };
        format!("{} {dir} {nulls}", o.expr)
    });
    format!("[{}]", text.collect::<Vec<_>>().join(", "))
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

pub(crate) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// The columns of a loop over an anchor of the schema `anchor`: the recursive term may make one nullable.
pub(crate) fn loop_schema(anchor: &SchemaRef, output: &[BoundColumn]) -> SchemaRef {
    let fields: Vec<arrow_schema::Field> = (anchor.fields().iter().zip(output))
        .map(|(f, c)| {
            arrow_schema::Field::new(c.name.clone(), f.data_type().clone(), c.nullable)
                .with_metadata(f.metadata().clone())
        })
        .collect();
    Arc::new(arrow_schema::Schema::new(fields))
}

/// The bounds of a loop: `MAX RECURSION LEVEL` over
/// `spark.sql.cteRecursionLevelLimit`, and `spark.sql.cteRecursionRowLimit`
/// (a negative value: none).
pub(crate) fn loop_limits(
    config: &krishiv_common::config::Config,
    max_level: Option<u32>,
) -> LoopLimits {
    use krishiv_common::config::{CTE_RECURSION_LEVEL_LIMIT, CTE_RECURSION_ROW_LIMIT, ConfigValue};
    let conf = |entry| config.get(entry).and_then(ConfigValue::as_int);
    let bound = |v: Option<i64>, default: i64| match v.unwrap_or(default) {
        n if n < 0 => i64::MAX,
        n => n,
    };
    LoopLimits {
        level: max_level.unwrap_or_else(|| {
            u32::try_from(bound(conf(&CTE_RECURSION_LEVEL_LIMIT), 100)).unwrap_or(u32::MAX)
        }),
        rows: u64::try_from(bound(conf(&CTE_RECURSION_ROW_LIMIT), 1_000_000)).unwrap_or(u64::MAX),
        pushed_limit: None,
    }
}

/// The input columns `exprs` read, or `None` when one of them may read its input any other
/// way than by a resolved column (a subquery, whose correlated columns hide in its own plan; an
/// unresolved name or star; a window; an aggregate's state input), so nothing can be dropped.
pub(in crate::planner) fn columns_read<'e>(
    exprs: impl IntoIterator<Item = &'e Expr>,
) -> Option<HashSet<AttrId>> {
    let mut out = HashSet::new();
    let mut stack: Vec<&Expr> = exprs.into_iter().collect();
    while let Some(e) = stack.pop() {
        match &e.node {
            // A lambda variable is a column of the batch a body is compiled against.
            ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::LambdaVar(c)) => {
                out.insert(c.id);
            }
            ExprNode::Resolved(ResolvedExpr::StateInput { .. })
            | ExprNode::Subquery { .. }
            | ExprNode::Column(_)
            | ExprNode::Star(_)
            | ExprNode::MultiAlias { .. }
            | ExprNode::Pipe { .. }
            | ExprNode::Window(_) => return None,
            _ => {}
        }
        e.for_each_child(&mut |c| stack.push(c));
    }
    Some(out)
}

/// `demand` with the columns `predicate` reads added; `None` when there is no demand or the
/// predicate may read its input otherwise ([`columns_read`]).
pub(crate) fn with_columns_of(
    demand: Option<HashSet<AttrId>>,
    predicate: &Expr,
) -> Option<HashSet<AttrId>> {
    let mut demand = demand?;
    demand.extend(columns_read([predicate])?);
    Some(demand)
}

/// The columns a node's own expressions read from its input, as the demand it puts on that
/// input (see the planner's `demand`), or `None` when they cannot be told.
pub(crate) fn node_demand(node: &LogicalPlan) -> Option<HashSet<AttrId>> {
    let mut exprs = Vec::new();
    node.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
    columns_read(exprs.iter().map(AsRef::as_ref))
}

/// `scan` reading only the columns in `demand`, or `None` when that is every column or none.
pub(super) fn narrow_scan(
    scan: &krishiv_plan::Scan,
    demand: &HashSet<AttrId>,
) -> Option<krishiv_plan::Scan> {
    let output: Vec<BoundColumn> = scan
        .output
        .iter()
        .filter(|c| demand.contains(&c.id))
        .cloned()
        .collect();
    // A request for a column the instance does not read is dropped with it (VS1a).
    let variant_requests = scan
        .variant_requests
        .iter()
        .filter(|r| output.iter().any(|c| r.column.root() == c.name))
        .cloned()
        .collect();
    (!output.is_empty() && output.len() < scan.output.len()).then(|| krishiv_plan::Scan {
        output,
        variant_requests,
        ..scan.clone()
    })
}

/// Keeps only a scan's partition-column sites, each for Spark's dynamic
/// partition pruning filter alone: the scan reads every row of a partition
/// it reads, so no runtime filter keeps a row from a conjunct (or a pushed
/// strict `variant_get`, which Spark's reader evaluates on every row it
/// reads) that may raise on it.
pub(in crate::planner) fn no_runtime_filters_under(scan: &mut Planned) {
    scan.sites.retain(|s| s.partition);
    for s in &mut scan.sites {
        s.dpp_only = true;
    }
}

impl Planner<'_> {
    /// A scan whose filter has a conjunct that may raise gets no runtime
    /// filter: Spark evaluates its runtime filter as the last conjunct of
    /// the filter over the scan, so it never keeps that conjunct from
    /// seeing a row (it raises on a row whose key matches nothing, even
    /// alone in its file). Dropping the scan's sites keeps joins above from
    /// targeting it, except its partition columns' sites, kept for Spark's
    /// dynamic partition pruning filter alone ([`Site::dpp_only`](crate::planner::runtime_filter::Site::dpp_only)): Spark
    /// prunes partitions before the filter reads a row, and a partition's
    /// rows share the value, so the filter keeps every row of a partition it
    /// reads.
    pub(in crate::planner) fn no_runtime_filters_before(
        &self,
        scan: &mut Planned,
        predicate: &Expr,
    ) {
        if krishiv_plan::may_raise(predicate, self.env.ansi) {
            no_runtime_filters_under(scan);
        }
    }

    /// Each row `count` times (`INTERSECT ALL` / `EXCEPT ALL`).
    pub(in crate::planner) fn replicate(
        &mut self,
        input: Planned,
        count: &Expr,
    ) -> Result<Planned> {
        let prepared = self.prepare(&[count])?;
        let e = prepared
            .exprs
            .first()
            .cloned()
            .ok_or_else(|| internal("a replication without a count"))?;
        let op = replicate_op(&input.schema, &input.layout, &e, &self.values(&prepared))?;
        let layout = input.layout.clone();
        let mut planned = Self::attach(
            input,
            prepared,
            op.schema(),
            layout,
            ("ReplicateRows", count.to_string()),
            |input, layout, subqueries| PhysNode::ReplicateRows {
                input,
                layout,
                count: e,
                subqueries,
            },
        );
        // The replication count is computed over groups the filter cuts.
        planned.sites.clear();
        Ok(planned)
    }
}

/// `TABLESAMPLE` over `input` (Spark's `SampleExec`) with its resolved
/// seed. Rows still pass in order, but which ones depends on every row below
/// reaching the sample: no runtime filter or top-N bound reaches through it.
pub(super) fn sample(input: Planned, lower: f64, upper: f64, seed: i64) -> Planned {
    let schema = Arc::clone(&input.schema);
    let layout = input.layout.clone();
    let mut planned = input.wrap(
        |input| PhysNode::Sample {
            input,
            lower,
            upper,
            seed,
        },
        schema,
        layout,
        ("Sample", format!("{lower:?}, {upper:?}, false, {seed}")),
    );
    planned.sites.clear();
    planned
}

/// The seed of the `n`th unseeded sample, in `0..1000` as Spark's
/// `(math.random * 1000).toLong`: from the query's sample salt
/// ([`PlanningContext::sample_salt`](crate::planner::PlanningContext::sample_salt)),
/// so every plan of one DataFrame draws the same seeds, as Spark's executed
/// plan of one Dataset does; without a salt, from the process's random
/// hasher keys.
pub(super) fn unseeded_sample_seed(salt: Option<u64>, n: u64) -> i64 {
    use std::hash::BuildHasher as _;
    let draw = match salt {
        // SplitMix64's finalizer of the salt and the sample's number.
        Some(salt) => {
            let mut z = salt ^ n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }
        None => std::collections::hash_map::RandomState::new().hash_one(n),
    };
    (draw % 1000).cast_signed()
}
