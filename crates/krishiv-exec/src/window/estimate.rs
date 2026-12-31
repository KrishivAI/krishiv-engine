// SPDX-License-Identifier: Apache-2.0
//! The planner's estimate of a window's memory (design 4.2).

use super::{WindowPlan, eval};
use crate::error::Result;

/// The most rows [`eval::cost`] is asked for at once: its arithmetic is unchecked, as it is made for the rows
/// of real batches, and this leaves 2^24 bytes per row before it overflows.
const COSTED_ROWS: usize = 1 << (usize::BITS - 24);

/// The evaluation cost of a partition of `n` estimated rows, which can be any number up to `usize::MAX`.
/// The cost is subadditive, so whole multiples of a smaller cost cover the larger one.
fn estimated_cost(plan: &WindowPlan, n: usize) -> Result<usize> {
    let rows = n.min(COSTED_ROWS);
    let cost = eval::cost(plan, rows, 1, rows, rows)?;
    Ok(cost.saturating_mul(n.div_ceil(COSTED_ROWS).max(1)))
}

/// The estimated (peak, minimum) bytes of the window `plan` over `rows` input rows of `width` bytes, the
/// largest partition holding `partition` of them, on `drivers` threads with batches of `batch` rows.
///
/// A thread buffers one partition (at least a batch) and evaluates it; together the threads hold at most the
/// input. The minimum is one batch per thread, evaluated from the partition's copy on disk.
///
/// # Errors
/// When a function's output type has no cost.
pub(crate) fn window_estimate(
    plan: &WindowPlan,
    rows: usize,
    partition: usize,
    width: usize,
    batch: usize,
    drivers: usize,
) -> Result<(usize, usize)> {
    let held = |n: usize| -> Result<usize> {
        Ok(n.saturating_mul(width)
            .saturating_add(estimated_cost(plan, n)?))
    };
    let drivers = drivers.max(1);
    let unit = partition.max(batch).min(rows);
    // Threads with a partition of their own.
    let busy = rows.div_ceil(unit.max(1)).clamp(1, drivers);
    let peak = held(unit)?.saturating_mul(busy);
    let min = held(batch.min(rows))?.saturating_mul(busy);
    Ok((peak, min))
}

/// Whether `plan` has an aggregate UDF: its state is not in
/// [`window_estimate`], which is then only a lower bound.
pub(crate) fn window_state_unknown(plan: &WindowPlan) -> bool {
    plan.functions.iter().any(
        |f| matches!(&f.function, super::WindowFunction::Aggregate(a) if super::udaf::is_udf(a)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    use crate::aggregate::{AggInput, AggregateExpr, AggregateFunction, UdafCall};
    use crate::window::{FrameUnits, WindowFrame, WindowFunction, WindowFunctionPlan};

    fn plan() -> WindowPlan {
        WindowPlan {
            partition_by: vec![0],
            order_by: Vec::new(),
            functions: vec![WindowFunctionPlan {
                function: WindowFunction::RowNumber,
                frame: WindowFrame::whole(FrameUnits::Rows),
                filter: None,
                name: "n".to_owned(),
            }],
        }
    }

    #[test]
    fn a_thread_holds_its_largest_partition_and_no_more_than_the_input() {
        let small = window_estimate(&plan(), 1_000_000, 10, 16, 4096, 4).unwrap();
        let large = window_estimate(&plan(), 1_000_000, 500_000, 16, 4096, 4).unwrap();
        assert!(large.0 > small.0);
        assert!(small.1 <= small.0 && large.1 <= large.0);
        // Two partitions fill two of the four threads.
        let one = window_estimate(&plan(), 500_000, 500_000, 16, 4096, 1).unwrap();
        assert_eq!(large.0, 2 * one.0);
    }

    #[test]
    fn an_empty_input_holds_nothing_large() {
        let (peak, min) = window_estimate(&plan(), 0, 0, 16, 4096, 4).unwrap();
        assert!(peak < 1024 && min <= peak);
    }

    #[test]
    fn a_row_count_near_the_largest_integer_saturates() {
        let max = usize::MAX;
        let (peak, min) = window_estimate(&plan(), max, max, 16, 4096, 4).unwrap();
        assert_eq!(peak, max);
        assert!(min < max);
        // `range(9223372036854775807)` without a `PARTITION BY`, and rows of no width.
        let half = max / 2;
        let (peak, _) = window_estimate(&plan(), half, half, 0, 4096, 4).unwrap();
        assert!(peak > half);
        // Where the scaling starts, the cost does not fall.
        let below = estimated_cost(&plan(), COSTED_ROWS).unwrap();
        assert!(estimated_cost(&plan(), COSTED_ROWS + 1).unwrap() >= below);
    }

    #[test]
    fn only_an_aggregate_udf_leaves_the_state_unknown() {
        assert!(!window_state_unknown(&plan()));
        let mut with_udf = plan();
        with_udf.functions[0].function = WindowFunction::Aggregate(AggregateExpr {
            ansi: None,
            function: AggregateFunction::Udf(Box::new(UdafCall {
                name: "probe".to_owned(),
                version: 1,
                args: Vec::new(),
                arg_types: Vec::new(),
                result: krishiv_types::DataType::Long,
                nullable: false,
                state: Vec::new(),
            })),
            args: Vec::new(),
            input: AggInput::Raw,
            arg_type: DataType::Int64,
            name: "a".to_owned(),
            mask: None,
            element: None,
        });
        assert!(window_state_unknown(&with_udf));
    }
}
