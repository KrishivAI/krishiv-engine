// SPDX-License-Identifier: Apache-2.0
//! Plan nodes for aggregation, and the `DISTINCT` / `UNION` plans built
//! from the same operator.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_memory::SpillScope;

use super::distinct::{DistinctChoice, DistinctCount, DistinctCountNode, covers, pairs_boundary};
use super::{
    AggInput, AggregateExpr, AggregateOutput, AggregateSpec, HashAggregate, PartialAggregate,
    unsupported,
};
use crate::error::{Result, internal};
use crate::operator::{Sink, Source};
use crate::pipeline::{ExecNode, PipelineBuilder};

/// A [`HashAggregate`] over `input`: the sink of a child pipeline and the
/// source of the current one.
#[derive(Debug)]
pub struct AggregateNode {
    input: Arc<dyn ExecNode>,
    agg: Arc<HashAggregate>,
}

impl AggregateNode {
    /// `agg` over `input`.
    pub fn new(input: Arc<dyn ExecNode>, agg: Arc<HashAggregate>) -> Arc<Self> {
        Arc::new(Self { input, agg })
    }
}

impl ExecNode for AggregateNode {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        let sink = Arc::clone(&self.agg) as Arc<dyn Sink>;
        let id = b.child_pipeline(sink, Arc::clone(&self.input))?;
        b.set_breaker_source(Arc::clone(&self.agg) as Arc<dyn Source>, id)
            .map(drop)
    }
}

/// A [`PartialAggregate`] streaming over `input`.
#[derive(Debug)]
pub struct PartialNode {
    input: Arc<dyn ExecNode>,
    op: Arc<PartialAggregate>,
}

impl PartialNode {
    /// `op` over `input`.
    pub fn new(input: Arc<dyn ExecNode>, op: Arc<PartialAggregate>) -> Arc<Self> {
        Arc::new(Self { input, op })
    }
}

impl ExecNode for PartialNode {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        Arc::clone(&self.input).build_pipelines(b)?;
        b.push_operator(Arc::clone(&self.op) as _);
        Ok(())
    }
}

impl std::fmt::Debug for dyn ExecNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExecNode")
    }
}

/// An aggregation in which the aggregates flagged in `distinct` are
/// `DISTINCT` (Spark's single-distinct plan): first group by the keys and
/// the distinct arguments, computing the other aggregates' partial states,
/// then group by the keys, aggregating each distinct value once and merging
/// the other states. `spec` has raw inputs and final output.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` when distinct aggregates have different
/// arguments (Spark's `Expand` plan); typing errors.
pub fn distinct_plan(
    input: Arc<dyn ExecNode>,
    spec: AggregateSpec,
    distinct: &[bool],
) -> Result<Arc<dyn ExecNode>> {
    distinct_plan_with(input, spec, distinct, distinct_count_at_merge(None))
}

/// `krishiv.exec.agg.distinctCountAtMerge` in `config`, or the entry's
/// default without one (or without the key set).
pub(crate) fn distinct_count_at_merge(config: Option<&krishiv_common::config::Config>) -> bool {
    use krishiv_common::config::{ConfigValue, EXEC_AGG_DISTINCT_COUNT_AT_MERGE as E};
    config
        .map_or(E.default.as_ref(), |c| c.get(&E))
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false)
}

/// [`distinct_plan`] with `krishiv.exec.agg.distinctCountAtMerge` set to
/// `count_at_merge`: a single `count(DISTINCT)` in a `GROUP BY` then runs as
/// one breaker that counts each distinct pair where its tables merge
/// (`aggregate/distinct.rs`) when the executor runs more than one slot
/// and `krishiv.deterministicOrder` is off; otherwise it keeps the two
/// aggregations, as every other spec does.
///
/// # Errors
/// As [`distinct_plan`].
pub fn distinct_plan_with(
    input: Arc<dyn ExecNode>,
    spec: AggregateSpec,
    distinct: &[bool],
    count_at_merge: bool,
) -> Result<Arc<dyn ExecNode>> {
    distinct_plan_keeping(input, spec, distinct, count_at_merge, true)
}

/// [`distinct_plan_with`] whose phases grouping by the distinct arguments
/// keep their map entry order only with `keep_map_order` (Spark's plan);
/// without it they sort map entries, as written phases with no map-order
/// boundary do (`physical::fused_distinct` fusing such phases).
///
/// # Errors
/// As [`distinct_plan`].
pub(crate) fn distinct_plan_keeping(
    input: Arc<dyn ExecNode>,
    spec: AggregateSpec,
    distinct: &[bool],
    count_at_merge: bool,
    keep_map_order: bool,
) -> Result<Arc<dyn ExecNode>> {
    if distinct.len() != spec.aggregates.len()
        || spec.output != AggregateOutput::Final
        || spec.aggregates.iter().any(|a| a.input != AggInput::Raw)
    {
        return Err(internal(
            "a DISTINCT plan takes raw input and final output".to_owned(),
        ));
    }
    let mut dargs: Option<&[usize]> = None;
    for (a, &d) in spec.aggregates.iter().zip(distinct) {
        // The analyzer rewrites every `DISTINCT` aggregate with a filter
        // (and every aggregate set with several distinct argument sets)
        // into masked non-distinct aggregates, so a masked `DISTINCT`
        // aggregate here is a plan built past the analyzer, whose mask
        // column the first phase below would drop.
        if d && a.mask.is_some() {
            return Err(unsupported(
                "a DISTINCT aggregate with a FILTER clause".to_owned(),
            ));
        }
        // The same arguments in any order are one distinct set (Spark keys
        // the set of an aggregate's children), `corr(DISTINCT x, y)` beside
        // `corr(DISTINCT y, x)`.
        if d && !same_set(dargs.get_or_insert(&a.args), &a.args) {
            return Err(unsupported(
                "DISTINCT aggregates over different arguments".to_owned(),
            ));
        }
    }
    let Some(dargs) = dargs.map(<[usize]>::to_vec) else {
        return Ok(AggregateNode::new(input, HashAggregate::new(spec)?));
    };
    // Only beside plain aggregates: there the pairs drop their payload. A
    // `count(DISTINCT)` alone puts every pair through three tables (pairs,
    // a merge task's partition counts, the key table) against two in series
    // (ClickBench q14 shape 1.10x at the merge, q10 shape 0.68x; design
    // `P3-cb-distinct-in-group`, addendum 2026-11-16).
    let at_merge = if count_at_merge && spec.aggregates.len() > 1 && covers(&spec, distinct) {
        let op = if keep_map_order {
            DistinctCount::new(&spec, distinct)?
        } else {
            DistinctCount::with_pairs(&spec, distinct, |p| {
                HashAggregate::new(AggregateSpec {
                    unsorted_map_keys_from: usize::MAX,
                    ..p
                })
            })?
        };
        Some(DistinctCountNode::new(Arc::clone(&input), op))
    } else {
        None
    };
    let k = spec.group_by.len();
    let first = AggregateSpec {
        group_by: spec.group_by.iter().chain(&dargs).copied().collect(),
        aggregates: spec
            .aggregates
            .iter()
            .zip(distinct)
            .filter(|(_, d)| !**d)
            .map(|(a, _)| a.clone())
            .collect(),
        output: AggregateOutput::Partial,
        require_unit_weights: true,
        unsorted_map_keys_from: if keep_map_order {
            pairs_boundary(&spec)
        } else {
            usize::MAX
        },
        ..spec.clone()
    };
    let first_schema = first.output_schema()?;
    let mut state_at = k + dargs.len();
    let mut aggregates = Vec::with_capacity(spec.aggregates.len());
    for (a, &d) in spec.aggregates.iter().zip(distinct) {
        if d {
            aggregates.push(AggregateExpr {
                args: a
                    .args
                    .iter()
                    .filter_map(|x| dargs.iter().position(|d| d == x).map(|i| k + i))
                    .collect(),
                ..a.clone()
            });
        } else {
            let m = a.merging(state_at);
            state_at += m.args.len();
            aggregates.push(m);
        }
    }
    let second = AggregateSpec {
        input: first_schema,
        group_by: (0..k).collect(),
        aggregates,
        ..spec
    };
    let inner = AggregateNode::new(input, HashAggregate::new(first)?);
    let series = AggregateNode::new(inner, HashAggregate::new(second)?);
    Ok(match at_merge {
        Some(at_merge) => DistinctChoice::new(at_merge, series),
        None => series,
    })
}

/// The argument columns every `DISTINCT` call of `aggregates` reads, as the first one lists them; `None` without
/// such a call. `distinct[i]` says whether call `i` is one.
///
/// An operator that keeps one set of distinct arguments per group asks this before it takes the calls. The analyzer
/// rewrites several sets, and a `DISTINCT` under a `FILTER`, into plain calls over an expansion.
///
/// # Errors
/// An unsupported-feature error for `DISTINCT` calls over different columns or under a filter; `INTERNAL_ERROR`
/// when `distinct` does not have one flag per call.
pub fn distinct_arguments<'a>(
    aggregates: &'a [AggregateExpr],
    distinct: &[bool],
) -> Result<Option<&'a [usize]>> {
    if aggregates.len() != distinct.len() {
        return Err(internal(format!(
            "{} DISTINCT flags for {} aggregates",
            distinct.len(),
            aggregates.len()
        )));
    }
    let mut arguments: Option<&[usize]> = None;
    for (call, _) in aggregates.iter().zip(distinct).filter(|(_, d)| **d) {
        if call.mask.is_some() {
            return Err(unsupported(
                "a DISTINCT aggregate under a FILTER that is not expanded".to_owned(),
            ));
        }
        if arguments.is_some_and(|first| !same_set(first, &call.args)) {
            return Err(unsupported(
                "DISTINCT aggregates over different arguments".to_owned(),
            ));
        }
        arguments = arguments.or(Some(&call.args));
    }
    Ok(arguments)
}

/// Whether `a` and `b` hold the same column indices, in any order.
fn same_set(a: &[usize], b: &[usize]) -> bool {
    let (mut a, mut b) = (a.to_vec(), b.to_vec());
    a.sort_unstable();
    a.dedup();
    b.sort_unstable();
    b.dedup();
    a == b
}

/// `UNION` (distinct) of the rows of `input` (the `UNION ALL` of the
/// branches): a grouping on every column with no aggregates.
///
/// # Errors
/// `INTERNAL_ERROR` for an unsupported key type.
pub fn union_distinct(
    input: Arc<dyn ExecNode>,
    schema: SchemaRef,
    spill: Option<SpillScope>,
) -> Result<Arc<dyn ExecNode>> {
    let spec = AggregateSpec {
        group_by: (0..schema.fields().len()).collect(),
        input: schema,
        aggregates: Vec::new(),
        output: AggregateOutput::Final,
        ansi: true,
        spill,
        require_unit_weights: true,
        moments: Default::default(),
        unsorted_map_keys_from: usize::MAX,
        udafs: None,
    };
    Ok(AggregateNode::new(input, HashAggregate::new(spec)?))
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType as ArrowType;

    use super::*;
    use crate::aggregate::AggregateFunction;

    fn count(args: &[usize]) -> AggregateExpr {
        let mut call = AggregateExpr::new(AggregateFunction::Count, 0, ArrowType::Int64, "n");
        call.args = args.to_vec();
        call
    }

    #[test]
    fn distinct_calls_share_one_set_of_arguments() {
        let calls = [count(&[5]), count(&[2, 1]), count(&[1, 2])];
        let arguments = |distinct: &[bool]| distinct_arguments(&calls, distinct);
        assert!(matches!(arguments(&[false; 3]), Ok(None)));
        assert!(matches!(arguments(&[false, true, true]), Ok(Some([2, 1]))));
        assert!(arguments(&[true, true, false]).is_err(), "two sets");
        assert!(arguments(&[true]).is_err(), "a flag per call");

        let mut masked = count(&[1]);
        masked.mask = Some(3);
        assert!(distinct_arguments(&[masked.clone()], &[true]).is_err());
        assert!(matches!(distinct_arguments(&[masked], &[false]), Ok(None)));
    }
}
