// SPDX-License-Identifier: Apache-2.0
//! The wire form of the window operators (`WindowNode`, `WindowGroupLimitNode`), checked on decode.

use krishiv_exec::window::{
    FrameBound, FrameUnits, GroupLimitPlan, RankLike, WindowFrame, WindowFunction,
    WindowFunctionPlan, WindowPlan,
};
use krishiv_exec::{KeyedMergePlan, MergeRule};

use crate::arrow::type_from;
use crate::decode::{aggregate_expr, enum_map, required, sort_keys, usize_of, usizes};
use crate::error::{Result, corrupt};
use crate::proto as pb;

/// The window functions of one window operator from their wire form.
pub(crate) fn window_plan(w: &pb::WindowNode) -> Result<WindowPlan> {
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

/// A window group limit from its wire form; a limit of 0 rows is refused.
pub(crate) fn group_limit(g: &pb::WindowGroupLimitNode) -> Result<GroupLimitPlan> {
    if g.limit == 0 {
        return Err(corrupt("a window group limit of 0 rows"));
    }
    Ok(GroupLimitPlan {
        partition_by: usizes(&g.partition_by)?,
        order_by: sort_keys(&g.order_by)?,
        function: rank_like(g.function)?,
        limit: g.limit,
    })
}

/// A rank-like function from its wire form.
pub(crate) fn rank_like(function: i32) -> Result<RankLike> {
    enum_map!(pb::RankLikeFunction, function, "rank-like function", {
        RowNumber => RankLike::RowNumber,
        Rank => RankLike::Rank,
        DenseRank => RankLike::DenseRank,
    })
}

pub(crate) fn window_function(f: &pb::WindowFunctionPlan) -> Result<WindowFunctionPlan> {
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

/// A keyed merge of one key's rows.
pub(crate) fn keyed_merge(m: &pb::KeyedMergeNode) -> Result<KeyedMergePlan> {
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
