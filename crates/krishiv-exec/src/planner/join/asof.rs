// SPDX-License-Identifier: Apache-2.0
//! As-of joins (`PlanNode::AsOfJoin`, Spark 4.3) onto the sort-merge join's as-of merge
//! (`join/merge/asof.rs`).
//!
//! The condition's equalities between the two sides are the keys (none: one constant key, so
//! every row is in one group, Spark's `AllTuples`); the rest is the residual, which filters the
//! right rows before the nearest one is taken. Each input computes its as-of value as its last
//! column, and both are hash-partitioned on the keys (gathered to one partition when there are
//! none) and sorted on keys then value. Runtime-filter sites stay on the left side only: a filter
//! that dropped right rows would change which row is nearest; and none stays where the residual or
//! an evaluated distance may raise.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_plan::{
    AsOfDirection, AsOfMatch, AttrId, CastMode, Expr, ExprNode, JoinCondition, JoinKind, Literal,
    LogicalPlan, ResolvedExpr,
};
use krishiv_types::DataType;

use super::super::build::{Planned, Planner, unsupported};
use super::super::explain::{ExplainNode, NodeFacts};
use super::super::properties::Distribution;
use super::{equality, residual_of, sides, split_and, text};
use crate::context::ExecConfig;
use crate::error::{Result, internal};
use crate::join::{AsOfMergeDirection, AsOfMergeSpec, AsOfSortColumns, JoinType};
use crate::physical::{PhysNode, SortMergeJoinPlan, sort_merge_join};

impl Planner<'_> {
    pub(crate) fn as_of_join(
        &mut self,
        left: &Arc<LogicalPlan>,
        right: &Arc<LogicalPlan>,
        kind: JoinKind,
        condition: &JoinCondition,
        as_of: &AsOfMatch,
        demand: Option<HashSet<AttrId>>,
    ) -> Result<Planned> {
        let on = match condition {
            JoinCondition::On(e) => Some(e),
            JoinCondition::None => None,
            _ => {
                // The analyzer expands `USING` into `ON`.
                return Err(internal(
                    "an as-of join's USING reached the physical planner unexpanded".to_owned(),
                ));
            }
        };
        let direction = match as_of.direction {
            AsOfDirection::Backward => AsOfMergeDirection::Backward,
            AsOfDirection::Forward => AsOfMergeDirection::Forward,
            _ => return Err(unsupported("an as-of join in the nearest direction")),
        };
        if as_of.tolerance.is_some() {
            return Err(unsupported("an as-of join with a tolerance"));
        }
        let join_type = match kind {
            JoinKind::Inner => JoinType::Inner,
            JoinKind::LeftOuter => JoinType::LeftOuter,
            _ => return Err(unsupported("an as-of join other than inner or left outer")),
        };
        // Each side is asked for what the parent reads plus what the condition and the values read.
        let mut demand = demand;
        let (left_sort, right_sort) = as_of.sort_operands();
        for e in on
            .into_iter()
            .chain([&as_of.left, &as_of.right, left_sort, right_sort])
        {
            demand = super::super::build::with_columns_of(demand, e);
        }
        self.demand.clone_from(&demand);
        let probe = self.plan(left)?;
        self.demand = demand;
        let build = self.plan(right)?;
        let left_ids: HashSet<AttrId> = probe.layout.iter().copied().collect();
        let right_ids: HashSet<AttrId> = build.layout.iter().copied().collect();
        let mut conjuncts = Vec::new();
        if let Some(on) = on {
            split_and(on, &mut conjuncts);
        }
        let mut keys: Vec<(Arc<Expr>, Arc<Expr>, bool)> = Vec::new();
        let mut residual: Vec<&Expr> = Vec::new();
        for c in &conjuncts {
            let key = equality(c).and_then(|(l, r, null_safe)| {
                sides(l, r, &left_ids, &right_ids).map(|(p, b)| (p, b, null_safe))
            });
            match key {
                Some(k) => keys.push(k),
                None => residual.push(c),
            }
        }
        let constant = keys.is_empty();
        if constant {
            let zero = Arc::new(Expr::literal(Literal::Integer(0)));
            keys.push((Arc::clone(&zero), zero, false));
        }
        let probe_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.0)).collect();
        let build_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.1)).collect();
        let (probe, probe_keys) = self.with_columns(probe, &probe_exprs)?;
        let (build, build_keys) = self.with_columns(build, &build_exprs)?;
        let (probe, probe_keys, build, build_keys) =
            self.unify_join_keys(probe, probe_keys, build, build_keys)?;
        // Spark sorts each side by its operand before the comparison's coercion
        // (`matchSortExpressions`); the merge compares the coerced values. When both coercions keep
        // the order, the coerced values are in sort order and the merge walks a group once;
        // otherwise each left row reads its group from the first row, as Spark's scan does.
        // A collated operand orders by its collation (Spark sorts and compares it so): each side
        // sorts by its collation key, which is what the analyzer's comparison already compares, so
        // the order check and the sort read the keys (the output keeps the value itself).
        let sort_keys = match &as_of.sort {
            None => None,
            Some((l, r)) => Some((
                krishiv_optimizer::collation_key(l)?,
                krishiv_optimizer::collation_key(r)?,
            )),
        };
        let monotone = match &sort_keys {
            None => true,
            Some((l, r)) => {
                let fixed_zone = matches!(
                    self.env.zone_rules()?,
                    krishiv_kernels::datetime::ZoneRef::Fixed(_)
                );
                let keeps =
                    |from: &Expr, to: &Expr| match (from.resolved_type(), to.resolved_type()) {
                        (Some(f), Some(t)) => keeps_order(&f, &t, fixed_zone),
                        _ => false,
                    };
                // The values as the merge compares them: an ICU-collated value the analyzer
                // left collated is keyed here too.
                let (left, right) = (
                    krishiv_optimizer::collation_key(&as_of.left)?,
                    krishiv_optimizer::collation_key(&as_of.right)?,
                );
                // A view's refresh sorts the right side by its value, then by what orders the
                // rows of one value (`ivm::total_order`): still the values' order.
                let tied = krishiv_optimizer::ivm::as_of_ties(as_of).is_some();
                keeps(l, &left) && (tied || keeps(r, &right))
            }
        };
        // Out of sort order Spark casts a value per pair, only on the pairs its scan reaches (design
        // finding 7): below the sorts a value is its cast in try mode, and the merge raises the
        // ANSI cast's error on a row it reaches whose value failed.
        let (left_value, left_cast) = try_mode(&as_of.left, monotone);
        let (right_value, right_cast) = try_mode(&as_of.right, monotone);
        let left_value = krishiv_optimizer::collation_key(&left_value)?;
        let right_value = krishiv_optimizer::collation_key(&right_value)?;
        let (probe, probe_value) = self.with_columns(probe, std::slice::from_ref(&left_value))?;
        let (build, build_value) = self.with_columns(build, std::slice::from_ref(&right_value))?;
        // The values meet in one carrier as the keys do: the merge compares their sort rows.
        let (probe, probe_value, build, build_value) =
            self.unify_join_keys(probe, probe_value, build, build_value)?;
        let (Some(&left_column), Some(&right_column)) = (probe_value.first(), build_value.first())
        else {
            return Err(unsupported("an as-of join without its values"));
        };
        let (probe, build, sort) = match &sort_keys {
            None => (probe, build, None),
            Some((l, r)) => {
                let (probe, left) = self.with_columns(probe, std::slice::from_ref(l))?;
                let (build, right) = self.with_columns(build, std::slice::from_ref(r))?;
                let (Some(&left), Some(&right)) = (left.first(), right.first()) else {
                    return Err(unsupported("an as-of join without its sort operands"));
                };
                (
                    probe,
                    build,
                    Some(AsOfSortColumns {
                        left,
                        right,
                        monotone,
                    }),
                )
            }
        };
        if sort.is_some_and(|s| !s.monotone) {
            // Spark's forward scan picks by the distance, which unit 2 of the design builds for
            // every type; the Connect form has no sort operands.
            if direction == AsOfMergeDirection::Forward || as_of.distance_on_every_pair {
                return Err(unsupported(
                    "a forward as-of join whose comparison casts a value out of its order (as STRING against a number)",
                ));
            }
        }
        // Without keys every row meets in one group, so both sides gather to one partition
        // (I8): a hash exchange on the constant key would do the same with a hidden hot spot.
        let (probe, build) = if constant {
            (
                self.require(probe, Distribution::Single)?,
                self.require(build, Distribution::Single)?,
            )
        } else {
            self.co_partition(probe, &probe_keys, build, &build_keys)?
        };
        let filter = residual_of(&probe, &build, &residual);
        // The Connect form picks the row of the smallest distance (Spark's `min_by`); the SQL
        // scan forward compares the distances of the match and the next passing row. Without
        // ANSI an integral distance wraps and a decimal one that is not exact is NULL on
        // overflow, so their order need not be the as-of values' order, which the merge walks:
        // refuse rather than pick another row. Backward, the SQL scan evaluates no distance.
        // Timestamp, date and interval distances raise in Spark with ANSI off too (the distance
        // below plans that) and an exact decimal cannot overflow, so those run.
        if !self.env.ansi
            && (as_of.distance_on_every_pair || direction == AsOfMergeDirection::Forward)
            && as_of.distance.as_deref().is_some_and(distance_can_wrap)
        {
            return Err(unsupported(if as_of.distance_on_every_pair {
                "a Connect as-of join whose distance can overflow without ANSI mode"
            } else {
                "a forward as-of join whose distance can overflow without ANSI mode"
            }));
        }
        // A floating-point distance ranks unlike the values at the infinities (`-Infinity -
        // -Infinity` is NaN, which Spark orders above every number), so `min_by`, and the SQL
        // scan forward, can pick another row than the nearest value: refuse those forms on
        // floating-point values, ANSI or not (a double subtraction never raises).
        if (as_of.distance_on_every_pair || direction == AsOfMergeDirection::Forward)
            && as_of.distance.as_deref().is_some_and(distance_is_floating)
        {
            return Err(unsupported(if as_of.distance_on_every_pair {
                "a Connect as-of join on floating-point values"
            } else {
                "a forward as-of join on floating-point values"
            }));
        }
        // Spark's forward scan picks by `buildOrderExpression`'s distance, which for tuple, array
        // and struct values is a struct of leaf distances (a `zip_with` of them for arrays) whose
        // order is not the values' order: a NULL leaf ties every distance on it, so `(NULL, 0) <=
        // ((1, 9), (2, 1))` takes `(2, 1)`, and a leaf overflow raises (Spark 4.3.0,
        // `asof-composite.json`). The merge would take the nearest value: refuse until the design's
        // unit 2 ranks those distances. Backward evaluates no distance, so it runs.
        if direction == AsOfMergeDirection::Forward
            && probe.schema.field(left_column).data_type().is_nested()
        {
            return Err(unsupported(
                "a forward as-of join on tuple, array or struct values",
            ));
        }
        // A `TIMESTAMP` distance subtracts local date-times in the session zone (Spark's
        // `subtractTimestamps`), so across a DST fallback a later right row can be nearer: Spark
        // 4.3.0's forward scan moves on to it while the next passing row is strictly nearer (the
        // merge's descent, `AsOfMergeSpec::local_zone`), and `min_by` takes the nearest of all in
        // both directions (the merge checks each Connect match and raises only on one a row
        // beyond a fallback could undercut).
        let backwards_local = matches!(
            probe.schema.field(left_column).data_type(),
            arrow_schema::DataType::Timestamp(_, Some(_))
        ) && !self.env.zone_rules()?.local_time_is_monotonic();
        let local_zone = if backwards_local
            && (direction == AsOfMergeDirection::Forward || as_of.distance_on_every_pair)
        {
            let zone = self.env.zone_name.as_deref().ok_or_else(|| {
                internal("an as-of join's session time zone has no name".to_owned())
            })?;
            Some(zone.to_owned())
        } else {
            None
        };
        // Only a distance that can raise is evaluated: its value is never used.
        let distance = as_of
            .distance
            .as_deref()
            .filter(|d| krishiv_plan::may_raise(d, self.env.ansi))
            .and_then(|d| residual_of(&probe, &build, &[d]));
        // The casts' checks read only their own side's sort column.
        let cast_check = |c: Option<Arc<Expr>>| c.and_then(|c| residual_of(&probe, &build, &[&c]));
        // An ANSI cast check raises on a bad sort value as the residual does.
        let cast_raises = [&left_cast, &right_cast]
            .into_iter()
            .flatten()
            .any(|c| krishiv_plan::may_raise(c, self.env.ansi));
        let (left_cast, right_cast) = (cast_check(left_cast), cast_check(right_cast));
        let null_safe = keys.iter().map(|k| k.2).collect();
        let mut layout = probe.layout.clone();
        layout.extend(&build.layout);
        // A runtime filter a join above pushes into the left scan would drop rows before the
        // merge evaluates the residual, the distance or a cast check on them: where any may
        // raise, the filter must not hide the row that raises (as `no_runtime_filters_before`).
        let raises = cast_raises
            || residual
                .iter()
                .copied()
                .chain(as_of.distance.as_deref().filter(|_| {
                    // Spark's SQL scan evaluates no distance backward.
                    as_of.distance_on_every_pair || direction == AsOfMergeDirection::Forward
                }))
                .any(|e| krishiv_plan::may_raise(e, self.env.ansi));
        let sites = if raises {
            Vec::new()
        } else {
            probe.sites.clone()
        };
        let placement = probe.placement.clone().restrict(&layout);
        let op = as_of
            .direction
            .sql_operator(as_of.allow_exact)
            .unwrap_or("nearest");
        let mut detail = format!("{join_type:?}, {} {op} {}", as_of.left, as_of.right);
        if !constant {
            detail.push_str(&format!(
                ", [{}] = [{}]",
                text(&probe_exprs),
                text(&build_exprs)
            ));
        }
        if !residual.is_empty() {
            let r: Vec<String> = residual.iter().map(ToString::to_string).collect();
            detail.push_str(&format!(", residual: {}", r.join(" AND ")));
        }
        let (probe_schema, build_schema) = (Arc::clone(&probe.schema), Arc::clone(&build.schema));
        // Both inputs are sorted by the keys and the as-of operand; the merge
        // holds one key group, as a sort-merge join does.
        let mut probe_columns = probe_keys.clone();
        let mut build_columns = build_keys.clone();
        if let Some(sort) = sort {
            probe_columns.push(sort.left);
            build_columns.push(sort.right);
        }
        let probe_sort = self.sort_memory(left, &probe, &probe_columns);
        let build_sort = self.sort_memory(right, &build, &build_columns);
        let exec_config = ExecConfig::from_config(&self.cx.config);
        let merge_memory = self.merge_join_memory(right, &exec_config);
        let plan = SortMergeJoinPlan {
            probe: Box::new(probe.node),
            build: Box::new(build.node),
            join_type,
            probe_keys,
            build_keys,
            null_safe,
            residual: filter,
            single_match: false,
            as_of: Some(AsOfMergeSpec {
                left_column,
                right_column,
                direction,
                allow_exact: as_of.allow_exact,
                distance,
                distance_on_every_pair: as_of.distance_on_every_pair,
                sort,
                left_cast,
                right_cast,
                local_zone,
            }),
        };
        // Validates the join and gives its schema.
        let schema =
            sort_merge_join(&probe_schema, &build_schema, &plan, &self.env, None)?.schema();
        let holding = |memory| NodeFacts {
            memory: Some(memory),
            ..NodeFacts::default()
        };
        let sorted = |input, keys: &[Arc<Expr>], value: &Arc<Expr>, memory| {
            ExplainNode::new(
                "Sort",
                format!(
                    "[{}{}{value}]",
                    text(keys),
                    if constant { "" } else { ", " }
                ),
                vec![input],
            )
            .with_facts(holding(memory))
        };
        let (probe_keys_shown, build_keys_shown) = if constant {
            (Vec::new(), Vec::new())
        } else {
            (probe_exprs, build_exprs)
        };
        let inputs = vec![
            sorted(probe.explain, &probe_keys_shown, left_sort, probe_sort),
            sorted(build.explain, &build_keys_shown, right_sort, build_sort),
        ];
        Ok(Planned {
            ordering: Vec::new(),
            schema,
            node: PhysNode::SortMergeJoin(plan),
            layout,
            explain: ExplainNode::new("SortMergeAsOfJoin", detail, inputs)
                .with_facts(holding(merge_memory)),
            sites,
            placement,
        })
    }
}

/// Whether an as-of distance can wrap or turn NULL without ANSI mode: an integral one, or a
/// decimal one [`krishiv_plan::exact_decimal`] does not prove exact.
fn distance_can_wrap(d: &Expr) -> bool {
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &d.node else {
        return false;
    };
    match f.data_type {
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long => true,
        DataType::Decimal(_) => !krishiv_plan::exact_decimal(d),
        _ => false,
    }
}

/// Whether an as-of distance is floating-point.
fn distance_is_floating(d: &Expr) -> bool {
    matches!(
        &d.node,
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if matches!(f.data_type, DataType::Float | DataType::Double)
    )
}

/// Whether a cast from `from` to `to` keeps the order of values (Spark's widening coercions):
/// the same type, an integral to a wider integral, a decimal or a double, a decimal to a decimal
/// or a double, a float to a double, a date to a timestamp, and a `TIMESTAMP_NTZ` to a
/// `TIMESTAMP` in a fixed-offset session zone (a region's DST gap moves local times forward). A cast
/// may map two values to one (a large `BIGINT` to `DOUBLE`) and still keep the order: ties sort as
/// Spark sorts them, by the value before the cast.
fn keeps_order(from: &DataType, to: &DataType, fixed_zone: bool) -> bool {
    use DataType as T;
    let int_width = |t: &T| match t {
        T::Byte => Some(1),
        T::Short => Some(2),
        T::Integer => Some(4),
        T::Long => Some(8),
        _ => None,
    };
    if from == to {
        return true;
    }
    match (from, to) {
        // An untyped `NULL` (Spark's `NullType`) is null in every row: no order to break.
        (T::Null, _) => true,
        (f, t) if int_width(f).is_some() => {
            int_width(t).is_some_and(|w| int_width(f).is_some_and(|v| v <= w))
                // Without ANSI an INT meets a FLOAT at FLOAT: the cast rounds, never reverses.
                || matches!(t, T::Decimal(_) | T::Float | T::Double)
        }
        (T::Decimal(a), T::Decimal(b)) => {
            b.scale() >= a.scale()
                && b.precision() - b.scale() >= a.precision().saturating_sub(a.scale())
        }
        (T::Decimal(_) | T::Float, T::Double)
        | (T::Decimal(_), T::Float)
        | (T::Date, T::Timestamp | T::TimestampNtz) => true,
        (T::TimestampNtz, T::Timestamp) => fixed_zone,
        // One interval family to a range that holds the source's fields (the analyzer's widening,
        // `INTERVAL HOUR` to `INTERVAL DAY TO SECOND`): the same count of microseconds or months.
        (T::DayTimeInterval { start: a, end: b }, T::DayTimeInterval { start: c, end: d }) => {
            c <= a && d >= b
        }
        (T::YearMonthInterval { start: a, end: b }, T::YearMonthInterval { start: c, end: d }) => {
            c <= a && d >= b
        }
        // Anything else, a collation-only cast included (`Utf8View` either way, but a collated
        // STRING orders by its collation), may reorder the values.
        _ => false,
    }
}

/// `value` in try mode when the merge scans out of sort order and `value` is an ANSI cast, with
/// the ANSI cast the merge evaluates on a row whose try-mode value failed.
fn try_mode(value: &Arc<Expr>, monotone: bool) -> (Arc<Expr>, Option<Arc<Expr>>) {
    match &value.node {
        ExprNode::Cast {
            expr,
            to,
            mode: CastMode::Ansi,
        } if !monotone => (
            Arc::new(Expr::new(ExprNode::Cast {
                expr: Arc::clone(expr),
                to: to.clone(),
                mode: CastMode::Try,
            })),
            Some(Arc::clone(value)),
        ),
        _ => (Arc::clone(value), None),
    }
}

#[cfg(test)]
mod tests {
    use krishiv_types::{Collation, DataType as T, DecimalType};

    use super::keeps_order;

    fn dec(p: u32, s: u32) -> T {
        T::Decimal(DecimalType::try_new(p, s).unwrap())
    }

    /// The design's list of order-keeping coercions (unit 0), and casts that are not.
    #[test]
    fn keeps_order_follows_the_designs_list() {
        use krishiv_types::{DayTimeField as DT, YearMonthField as YM};
        let dti = |start, end| T::DayTimeInterval { start, end };
        let ymi = |start, end| T::YearMonthInterval { start, end };
        let lcase = T::collated_string(Collation::parse("UTF8_LCASE").unwrap());
        let keeps = [
            (T::Integer, T::Integer, false),
            (T::Null, T::String, false),
            (T::Byte, T::Long, false),
            (T::Short, T::Integer, false),
            (T::Integer, dec(10, 0), false),
            (T::Long, dec(20, 0), false),
            (dec(5, 2), dec(10, 2), false),
            (dec(5, 2), dec(10, 4), false),
            (T::Integer, T::Float, false),
            (T::Long, T::Double, false),
            (dec(10, 2), T::Float, false),
            (dec(10, 2), T::Double, false),
            (T::Float, T::Double, false),
            (T::Date, T::Timestamp, false),
            (T::Date, T::TimestampNtz, false),
            (T::TimestampNtz, T::Timestamp, true),
            (dti(DT::Hour, DT::Hour), dti(DT::Day, DT::Second), false),
            (dti(DT::Hour, DT::Minute), dti(DT::Hour, DT::Second), false),
            (ymi(YM::Month, YM::Month), ymi(YM::Year, YM::Month), false),
        ];
        for (from, to, fixed) in keeps {
            assert!(keeps_order(&from, &to, fixed), "{from:?} -> {to:?}");
        }
        let breaks = [
            (T::String, T::Long, true),
            (T::Integer, T::String, true),
            (T::Long, T::Integer, true),
            (T::Double, T::Float, true),
            (dec(10, 4), dec(10, 2), true),
            (dec(10, 2), dec(11, 4), true),
            (T::Timestamp, T::Date, true),
            // A narrowing drops a field; across families the units differ.
            (dti(DT::Day, DT::Second), dti(DT::Day, DT::Day), true),
            (ymi(YM::Year, YM::Month), ymi(YM::Year, YM::Year), true),
            (ymi(YM::Month, YM::Month), dti(DT::Day, DT::Day), true),
            // A region's DST gap moves local times forward.
            (T::TimestampNtz, T::Timestamp, false),
            // A collated STRING orders by its collation, not its bytes.
            (T::String, lcase.clone(), true),
            (lcase, T::String, true),
        ];
        for (from, to, fixed) in breaks {
            assert!(!keeps_order(&from, &to, fixed), "{from:?} -> {to:?}");
        }
    }
}
