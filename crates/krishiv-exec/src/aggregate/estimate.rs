// SPDX-License-Identifier: Apache-2.0
//! Estimated memory of a hash aggregation (MEM-EST, design 4.2): each driver
//! holds its index and spill headroom, and the groups' key rows and states
//! are in as many copies as there are drivers, never more than input rows.

use arrow_schema::DataType;

use super::rowtable::{BUCKET_BYTES, sink_index_bytes};
use super::sink::HEADROOM;
use super::table::AggCore;
use super::{AggregateExpr, AggregateFunction, AggregateSpec};
use crate::error::Result;

/// What a hash aggregation's memory estimate is made from.
pub(crate) struct AggregateInput {
    /// Estimated input rows.
    pub(crate) rows: u64,
    /// Estimated groups (ignored for a global aggregate).
    pub(crate) groups: u64,
    /// Heap bytes of one group's string and binary keys.
    pub(crate) key_heap: usize,
    /// The width of each aggregate's argument, in the spec's order.
    pub(crate) arg_widths: Vec<usize>,
    /// Estimated distinct (keys, argument) pairs of each `DISTINCT`
    /// argument, with a pair's width.
    pub(crate) distinct: Vec<(u64, usize)>,
    /// Drivers that each fill a table.
    pub(crate) drivers: usize,
}

/// `(peak, min)` bytes of the aggregation of `spec`, and whether a state of
/// unknown size is left out, so the real peak may be higher. The minimum is
/// each driver's spill headroom and one level-0 spill partition.
pub(crate) fn aggregate_estimate(
    spec: AggregateSpec,
    input: &AggregateInput,
) -> Result<((u64, u64), bool)> {
    let core = AggCore::new(spec)?;
    let drivers = input.drivers.max(1) as u64;
    let global = core.spec.group_by.is_empty();
    let mut unknown = false;
    let mut group = if global {
        0
    } else {
        // Keys without a row layout are held encoded: their width.
        let stride = core.rows.as_ref().map_or(0, crate::rows::RowLayout::stride);
        // An index at load 2/3 takes a bucket and a half per group.
        stride + input.key_heap + BUCKET_BYTES * 3 / 2
    };
    // Bytes that grow with the input rows, whatever the groups.
    let mut by_rows = 0u64;
    for (i, a) in core.spec.aggregates.iter().enumerate() {
        let width = input.arg_widths.get(i).copied().unwrap_or(0);
        // An estimate must not run a UDF's factory; its state has no
        // known size anyway.
        let state = match a.function {
            AggregateFunction::Udf(_) => 0,
            _ => core.accumulator(a)?.group_bytes(),
        };
        group += state;
        if keeps_values(a) {
            by_rows = by_rows.saturating_add(input.rows.saturating_mul(width as u64));
        } else if holds_one_value(a) {
            group += width;
        }
        unknown |= unknown_size(a, state);
    }
    for &(pairs, width) in &input.distinct {
        by_rows = by_rows.saturating_add(pairs.saturating_mul(width as u64));
    }
    // Each driver may hold every group, but not more groups than rows.
    let held = if global {
        drivers
    } else {
        input.groups.saturating_mul(drivers).min(input.rows)
    };
    let data = held.saturating_mul(group as u64).saturating_add(by_rows);
    let headroom = drivers.saturating_mul(HEADROOM as u64);
    let index = if global {
        0
    } else {
        drivers.saturating_mul(sink_index_bytes(input.drivers) as u64)
    };
    let peak = data.saturating_add(index).saturating_add(headroom);
    // A global aggregate has nothing to partition.
    let min = if global {
        peak
    } else {
        let bits = crate::hash::level0_bits(input.drivers, false);
        (data >> bits).saturating_add(headroom)
    };
    Ok(((peak, min), unknown))
}

/// The state holds every value it is given.
fn keeps_values(a: &AggregateExpr) -> bool {
    use AggregateFunction as F;
    matches!(
        a.function,
        F::CollectList
            | F::CollectSet
            | F::ListAgg { .. }
            | F::Mode
            | F::ModeMin
            | F::ModeMax
            | F::Percentile { .. }
            | F::PercentileDisc { .. }
    )
}

/// The state holds one value of a variable-width argument on the heap.
fn holds_one_value(a: &AggregateExpr) -> bool {
    use AggregateFunction as F;
    matches!(
        a.function,
        F::Min
            | F::Max
            | F::First { .. }
            | F::Last { .. }
            | F::AnyValue { .. }
            | F::MaxBy
            | F::MinBy
            | F::MaxByKeyFirst
            | F::MinByKeyFirst
    ) && !matches!(&a.arg_type, t if t.primitive_width().is_some() || *t == DataType::Boolean)
}

/// A state whose size the accumulator does not report per group.
fn unknown_size(a: &AggregateExpr, state: usize) -> bool {
    use AggregateFunction as F;
    matches!(
        a.function,
        F::Udf(_) | F::Percentile { .. } | F::PercentileDisc { .. } | F::PercentileApprox { .. }
    ) || (state == 0 && !keeps_values(a))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{Field, Schema};

    use super::*;
    use crate::aggregate::{AggInput, AggregateOutput, MomentRules};

    fn spec(group_by: Vec<usize>, function: AggregateFunction, arg: DataType) -> AggregateSpec {
        let input = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", arg.clone(), true),
        ]));
        AggregateSpec {
            input,
            group_by,
            aggregates: vec![AggregateExpr {
                ansi: None,
                function,
                args: vec![1],
                input: AggInput::Raw,
                arg_type: arg,
                name: "a".to_owned(),
                mask: None,
                element: None,
            }],
            output: AggregateOutput::Final,
            ansi: true,
            spill: None,
            require_unit_weights: false,
            moments: MomentRules::default(),
            unsorted_map_keys_from: usize::MAX,
            udafs: None,
        }
    }

    fn input(rows: u64, groups: u64, drivers: usize) -> AggregateInput {
        AggregateInput {
            rows,
            groups,
            key_heap: 0,
            arg_widths: vec![8],
            distinct: Vec::new(),
            drivers,
        }
    }

    fn sum(group_by: Vec<usize>) -> AggregateSpec {
        spec(group_by, AggregateFunction::Sum, DataType::Int64)
    }

    #[test]
    fn peak_grows_with_groups_and_is_capped_by_rows() {
        let peak = |groups| {
            let ((peak, min), lower) =
                aggregate_estimate(sum(vec![0]), &input(1_000_000, groups, 4)).unwrap();
            assert!(min <= peak && !lower);
            peak
        };
        assert!(peak(1_000) < peak(100_000));
        // 4 drivers x 250,000 groups already reach the rows.
        assert_eq!(peak(250_000), peak(900_000));
    }

    #[test]
    fn each_group_takes_at_least_its_key_and_state() {
        let ((a, _), _) = aggregate_estimate(sum(vec![0]), &input(1 << 30, 1_000, 1)).unwrap();
        let ((b, _), _) = aggregate_estimate(sum(vec![0]), &input(1 << 30, 2_000, 1)).unwrap();
        let core = AggCore::new(sum(vec![0])).unwrap();
        let state = core
            .accumulator(&core.spec.aggregates[0])
            .unwrap()
            .group_bytes();
        assert!(b - a >= 1_000 * (8 + state as u64));
    }

    #[test]
    fn a_global_aggregate_holds_one_group_per_driver_and_cannot_shrink() {
        let ((peak, min), _) = aggregate_estimate(sum(Vec::new()), &input(1 << 30, 0, 4)).unwrap();
        assert_eq!(peak, min);
        assert!(peak < 4 * (HEADROOM as u64 + 64));
    }

    #[test]
    fn collected_values_grow_with_the_rows() {
        let collect = spec(vec![0], AggregateFunction::CollectList, DataType::Int64);
        let ((peak, _), lower) = aggregate_estimate(collect, &input(1_000_000, 10, 4)).unwrap();
        assert!(peak >= 8_000_000 && !lower);
    }

    #[test]
    fn an_exact_percentile_is_a_lower_bound() {
        let percentile = spec(
            vec![0],
            AggregateFunction::Percentile {
                percentages: vec![0.5],
                array: false,
                reverse: false,
            },
            DataType::Int64,
        );
        let (_, lower) = aggregate_estimate(percentile, &input(1_000, 10, 1)).unwrap();
        assert!(lower);
    }
}
