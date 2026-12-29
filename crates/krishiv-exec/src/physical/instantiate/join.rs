// SPDX-License-Identifier: Apache-2.0
//! The hash join's builder, and the selection fused into its probe (design
//! P2-E3 U2): the fused filter compiled over the probe input, and the row
//! stage a scan below hands the probe ([`RuntimeFilters::hand_to_consumer`]);
//! the sort-merge join's builder with its as-of distance check.

use super::*;
use std::collections::HashSet;

use krishiv_plan::{ExprNode, ResolvedExpr};

use crate::operators::select::Narrow;
use crate::physical::{ProbeColumn, ProbeFilter};

/// The hash join of `j` over inputs of `probe` and `build`, publishing its
/// runtime filters to `values` (which declares them) as `producer`.
pub(crate) fn hash_join(
    probe: &SchemaRef,
    build: &SchemaRef,
    j: &HashJoinPlan,
    env: &EvalEnv,
    spill: Option<SpillScope>,
    values: &Arc<dyn ValueService>,
    producer: Producer,
) -> Result<HashJoin> {
    if j.distinct_build && !j.distinct_build_allowed() {
        return Err(internal(format!(
            "a distinct build on a {:?} join{}",
            j.join_type,
            if j.residual.is_some() {
                " with a residual condition"
            } else {
                ""
            }
        )));
    }
    // The probe's input schema: the batches it receives, or the columns it
    // reads of them (a fused projection, design P2-E3 U2).
    let received = probe;
    let columns = j.select.as_ref().and_then(|s| s.columns.as_deref());
    let probe = &match columns {
        Some(c) => probe_columns(received, c)?,
        None => Arc::clone(received),
    };
    let join = HashJoin::try_new(JoinSpec {
        join_type: j.join_type,
        probe_schema: Arc::clone(probe),
        build_schema: Arc::clone(build),
        probe_keys: j.probe_keys.clone(),
        build_keys: j.build_keys.clone(),
        null_safe: j.null_safe.clone(),
        filter: residual(probe, build, j.residual.as_ref(), env)?,
        single_match: j.single_match,
        spill,
    })?;
    let join = match j.select.as_ref().and_then(|s| s.filter.as_ref()) {
        Some(f) => {
            let join = join.with_probe_filter(probe_filter(received, f, env)?)?;
            match narrow_probe_filter(received, f, env) {
                Some(narrow) => join.with_narrow_probe_filter(narrow)?,
                None => join,
            }
        }
        None => join,
    };
    let join = match columns {
        Some(c) => join.with_probe_columns(c.iter().map(|c| c.index).collect())?,
        None => join,
    };
    if j.runtime_filters.is_empty() {
        return Ok(join);
    }
    let filters = j
        .runtime_filters
        .iter()
        .map(|f| {
            let options = build_options(f.options, values.producers(ValueId::Filter(f.id)));
            Ok(JoinRuntimeFilter {
                key: f.key,
                filter: values.filter(f.id)?,
                options,
                column: f.column,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    join.with_filter_values(filters, Arc::clone(values), producer)
}

/// The options a join's build makes its runtime filter with, given the
/// filter's producer partitions. A planned Bloom size lets several build
/// partitions' filters OR; one producer sizes its Bloom for the keys it
/// saw, as an estimate can be far off. A fixed Bloom
/// (`bloom_spill_bytes`) reaches here only in a plan that was not cut (one
/// worker, one build): `krishiv-scheduler` clears it on every join of a
/// fragment. With several producers it is cleared here as well, as fixed
/// filters do not merge; a value service the product creates counts one
/// producer per value, so that branch is a backstop.
fn build_options(
    mut options: krishiv_io::KeyFilterOptions,
    producers: u32,
) -> krishiv_io::KeyFilterOptions {
    if producers == 1 {
        options.bloom_bytes = None;
    } else {
        options.bloom_spill_bytes = None;
    }
    options
}

/// The probe input: columns `columns` of the batches of `received`, named
/// as the fused projection named them.
fn probe_columns(received: &SchemaRef, columns: &[ProbeColumn]) -> Result<SchemaRef> {
    let fields = columns
        .iter()
        .map(|c| {
            received
                .fields()
                .get(c.index)
                .map(|f| f.as_ref().clone().with_name(c.name.clone()))
                .ok_or_else(|| internal(format!("a fused probe column {} out of range", c.index)))
        })
        .collect::<Result<Vec<Field>>>()?;
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        received.metadata().clone(),
    )))
}

/// The fused filter `f` compiled over the probe input `probe`.
fn probe_filter(probe: &SchemaRef, f: &ProbeFilter, env: &EvalEnv) -> Result<Arc<dyn Predicate>> {
    if f.layout.len() != probe.fields().len() {
        return Err(internal(format!(
            "a fused probe filter over {} columns of a {}-column probe input",
            f.layout.len(),
            probe.fields().len()
        )));
    }
    let v = Values {
        env,
        subqueries: &[],
    };
    let e = compile_one(&f.predicate, &f.layout, probe, &v)?;
    Ok(Arc::new(Compiled(e)))
}

/// The fused filter `f` compiled over only the columns of `probe` it reads,
/// for the copy of a selective row stage's rows (design P2-E3 U2): `None`
/// when it reads every column or none, or does not compile over them (the
/// copy then holds every column; results are the same either way).
fn narrow_probe_filter(probe: &SchemaRef, f: &ProbeFilter, env: &EvalEnv) -> Option<Narrow> {
    let mut read = HashSet::new();
    read_columns(&f.predicate, &mut read);
    let columns: Vec<usize> = (0..f.layout.len())
        .filter(|&i| read.contains(&f.layout[i]))
        .collect();
    if columns.is_empty() || columns.len() >= f.layout.len() {
        return None;
    }
    let layout: Vec<AttrId> = columns.iter().map(|&i| f.layout[i]).collect();
    let schema = Arc::new(probe.project(&columns).ok()?);
    let v = Values {
        env,
        subqueries: &[],
    };
    // The full form compiled: a failure here means `read_columns` missed a
    // reader; the copy then holds every column (same results).
    let e = match compile_one(&f.predicate, &layout, &schema, &v) {
        Ok(e) => e,
        Err(e) => {
            tracing::debug!(error = %e, "a fused probe filter does not compile over its columns");
            return None;
        }
    };
    Some(Narrow {
        columns,
        schema,
        predicate: Arc::new(Compiled(e)),
    })
}

/// The attributes `e` reads as columns, its sub-expressions' too (a
/// higher-order call's captured columns included; its lambda variables are
/// not input columns).
fn read_columns(e: &Arc<Expr>, out: &mut HashSet<AttrId>) {
    if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node {
        out.insert(c.id);
    }
    e.for_each_child(&mut |c| read_columns(c, out));
}

#[cfg(all(test, not(loom)))]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use krishiv_common::config::Config;
    use krishiv_plan::{BoundColumn, Builtin, FunctionId, FunctionKind, Literal, ResolvedFunction};
    use krishiv_types::DataType;

    use super::*;

    fn col(id: u64) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(id),
                name: format!("c{id}"),
                data_type: DataType::Long,
                nullable: true,
            },
        ))))
    }

    fn op(b: Builtin, args: Vec<Arc<Expr>>) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(b),
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Boolean,
                nullable: true,
                deterministic: true,
                ansi: None,
            },
        ))))
    }

    /// A predicate over two of four columns compiles over those two, in
    /// layout order, and gives the full form's mask; one over every column
    /// (or none) has no narrow form.
    #[test]
    fn a_narrow_filter_reads_only_its_columns() {
        let fields: Vec<Field> = (0..4)
            .map(|i| Field::new(format!("c{i}"), arrow_schema::DataType::Int64, true))
            .collect();
        let probe: SchemaRef = Arc::new(Schema::new(fields));
        // The layout lists attributes 10..14; the predicate reads 13 and 11.
        let layout: Vec<AttrId> = (10..14).map(AttrId).collect();
        let env = EvalEnv::new(&Config::new(), Arc::from("test"));
        let two = ProbeFilter {
            layout: layout.clone(),
            predicate: op(Builtin::Gt, vec![col(13), col(11)]),
        };
        let narrow = narrow_probe_filter(&probe, &two, &env).unwrap();
        assert_eq!(narrow.columns, vec![1, 3]);
        assert_eq!(narrow.schema.fields().len(), 2);
        let cols: Vec<ArrayRef> = (0..4i64)
            .map(|c| Arc::new(Int64Array::from(vec![c, 5 - c, 2 * c, 1])) as ArrayRef)
            .collect();
        let data = RecordBatch::try_new(Arc::clone(&probe), cols).unwrap();
        let full = probe_filter(&probe, &two, &env)
            .unwrap()
            .evaluate(&data)
            .unwrap();
        let part = data.project(&narrow.columns).unwrap();
        assert_eq!(narrow.predicate.evaluate(&part).unwrap(), full);
        let all = ProbeFilter {
            layout: layout.clone(),
            predicate: op(
                Builtin::And,
                vec![
                    op(Builtin::Gt, vec![col(10), col(11)]),
                    op(Builtin::Gt, vec![col(12), col(13)]),
                ],
            ),
        };
        assert!(narrow_probe_filter(&probe, &all, &env).is_none());
        let none = ProbeFilter {
            layout,
            predicate: Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(true)))),
        };
        assert!(narrow_probe_filter(&probe, &none, &env).is_none());
    }
}

impl Instantiation<'_> {
    /// `join` running the row stage of the scan `j`'s selection names, when
    /// that scan was built in this instantiation and can hand it over (every
    /// filter it evaluates has a probe column); otherwise the scan keeps it
    /// and `join` is returned as it is.
    pub(super) fn hand_row_stage(&self, join: HashJoin, j: &HashJoinPlan) -> Result<HashJoin> {
        let Some(stage) = j.select.as_ref().and_then(|s| s.row_stage.as_ref()) else {
            return Ok(join);
        };
        let Some(filters) = self.stages.get(&stage.scan) else {
            return Ok(join);
        };
        let columns: HashMap<FilterId, usize> =
            stage.columns.iter().map(|c| (c.id, c.column)).collect();
        if !filters.hand_to_consumer(columns) {
            return Ok(join);
        }
        join.with_row_stage(filters.clone())
    }
}

/// An as-of join's distance as the check the merge evaluates: `isnotnull(distance)`, built here
/// so that no rule folds the subtraction away, over a narrow batch of only the columns it reads.
fn as_of_distance(
    probe: &SchemaRef,
    build: &SchemaRef,
    r: Option<&Residual>,
    env: &EvalEnv,
) -> Result<Option<crate::join::AsOfDistance>> {
    let Some(r) = r else {
        return Ok(None);
    };
    let [d] = r.conjuncts.as_slice() else {
        return Err(internal("an as-of distance is one expression".to_owned()));
    };
    let mut ids = HashSet::new();
    attrs_read(d, &mut ids);
    let both = crate::planner::concat_schemas(probe, build);
    let width = probe.fields().len();
    let keep: Vec<usize> = (0..r.layout.len().min(both.fields().len()))
        .filter(|&i| ids.contains(&r.layout[i]))
        .collect();
    let schema: SchemaRef = Arc::new(Schema::new(
        keep.iter()
            .map(|&i| both.field(i).clone())
            .collect::<Vec<Field>>(),
    ));
    let layout: Vec<AttrId> = keep.iter().map(|&i| r.layout[i]).collect();
    let v = Values {
        env,
        subqueries: &[],
    };
    let mut compiled = compile_all(&[d.as_ref()], &layout, &schema, &v)?;
    let (Some(c), true) = (compiled.pop(), compiled.is_empty()) else {
        return Err(internal("an as-of distance is one expression".to_owned()));
    };
    Ok(Some(crate::join::AsOfDistance {
        check: Arc::new(Compiled(eval::is_not_null(c))) as Arc<dyn Predicate>,
        left_columns: keep.iter().copied().filter(|&i| i < width).collect(),
        right_columns: keep
            .iter()
            .filter(|&&i| i >= width)
            .map(|&i| i - width)
            .collect(),
        schema,
    }))
}

/// The attributes `e` reads.
fn attrs_read(e: &Expr, out: &mut HashSet<AttrId>) {
    if let ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) = &e.node {
        out.insert(c.id);
    }
    e.for_each_child(&mut |c| attrs_read(c, out));
}

pub(crate) fn sort_merge_join(
    probe: &SchemaRef,
    build: &SchemaRef,
    j: &SortMergeJoinPlan,
    env: &EvalEnv,
    spill: Option<SpillScope>,
) -> Result<SortMergeJoin> {
    let compiled = |r: Option<&Residual>| as_of_distance(probe, build, r, env);
    let a = j.as_of.as_ref();
    let checks = crate::join::AsOfChecks {
        distance: compiled(a.and_then(|a| a.distance.as_ref()))?,
        left_cast: compiled(a.and_then(|a| a.left_cast.as_ref()))?,
        right_cast: compiled(a.and_then(|a| a.right_cast.as_ref()))?,
        residual_raises: j.residual.as_ref().is_some_and(|r| {
            r.conjuncts
                .iter()
                .any(|c| krishiv_plan::may_raise(c, env.ansi))
        }),
    };
    SortMergeJoin::try_new_with_checks(
        JoinSpec {
            join_type: j.join_type,
            probe_schema: Arc::clone(probe),
            build_schema: Arc::clone(build),
            probe_keys: j.probe_keys.clone(),
            build_keys: j.build_keys.clone(),
            null_safe: j.null_safe.clone(),
            filter: residual(probe, build, j.residual.as_ref(), env)?,
            single_match: j.single_match,
            spill,
        },
        j.as_of.clone(),
        checks,
    )
}

#[cfg(test)]
mod option_tests {
    use super::build_options;

    /// One producer keeps the fixed Bloom and drops the planned size;
    /// several keep the size and never a fixed Bloom (one tier per build).
    #[test]
    fn only_one_producer_keeps_a_fixed_bloom() {
        let planned = krishiv_io::KeyFilterOptions {
            bloom_bytes: Some(1 << 20),
            bloom_spill_bytes: Some(32 << 20),
            ..krishiv_io::KeyFilterOptions::default()
        };
        let one = build_options(planned, 1);
        assert_eq!(
            (one.bloom_bytes, one.bloom_spill_bytes),
            (None, Some(32 << 20))
        );
        for producers in [2, 16] {
            let many = build_options(planned, producers);
            assert_eq!(
                (many.bloom_bytes, many.bloom_spill_bytes),
                (Some(1 << 20), None)
            );
        }
    }
}
