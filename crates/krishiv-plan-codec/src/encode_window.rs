// SPDX-License-Identifier: Apache-2.0
//! Window functions and their frames to their wire form (kept out of `encode.rs`, which is at the file-size cap).

use std::cell::Cell;

use krishiv_exec::window::{FrameBound, FrameUnits, WindowFunction, WindowFunctionPlan};

use crate::encode::arrow_bytes;
use crate::encode_agg::{aggregate_expr, named_function};
use crate::error::{CodecError, Result};
use crate::proto as pb;

pub(crate) fn window_function(
    f: &WindowFunctionPlan,
    nested: &Cell<bool>,
) -> Result<pb::WindowFunctionPlan> {
    use pb::window_function_plan::Function;
    let function = match &f.function {
        WindowFunction::RowNumber => Function::RowNumber(pb::Empty {}),
        WindowFunction::Rank => Function::Rank(pb::Empty {}),
        WindowFunction::DenseRank => Function::DenseRank(pb::Empty {}),
        WindowFunction::PercentRank => Function::PercentRank(pb::Empty {}),
        WindowFunction::CumeDist => Function::CumeDist(pb::Empty {}),
        WindowFunction::Ntile(buckets) => Function::Ntile(*buckets),
        WindowFunction::Aggregate(a) => Function::Aggregate(Box::new(aggregate_expr(a, nested)?)),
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

/// The bytes that name what `f` computes, for the definition hash of a checkpoint: the function with its parameters and
/// its frame as `krishiv.plan.v1` writes them. The columns `f` reads, their types and the output name are left out; the
/// caller hashes what the columns hold, and which of them are the filter, the default and the start time. The numbers
/// of the proto never change (ADR 0040), so neither do these bytes.
///
/// # Errors
/// [`CodecError::Unsupported`] for a function no plan can hold.
pub fn window_function_definition(f: &WindowFunctionPlan) -> Result<Vec<u8>> {
    use pb::window_function_plan::Function;
    use prost::Message as _;
    let mut plan = window_function(f, &Cell::new(false))?;
    plan.name.clear();
    plan.filter = None;
    match &mut plan.function {
        Some(Function::OffsetValue(offset)) => {
            offset.input = 0;
            offset.default = None;
            offset.data_type.clear();
        }
        Some(Function::NthValue(nth)) => {
            nth.input = 0;
            nth.data_type.clear();
        }
        Some(Function::CounterDiff(diff)) => {
            diff.counter = 0;
            diff.start_time = None;
            diff.data_type.clear();
        }
        Some(Function::Aggregate(call)) => {
            if let WindowFunction::Aggregate(a) = &f.function {
                **call = named_function(a)?;
            }
        }
        _ => {}
    }
    Ok(plan.encode_to_vec())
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

#[cfg(test)]
mod tests {
    use arrow_schema::DataType as ArrowType;
    use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction};
    use krishiv_exec::window::WindowFrame;

    use super::*;

    fn plan(function: WindowFunction) -> WindowFunctionPlan {
        WindowFunctionPlan {
            function,
            frame: WindowFrame::running(FrameUnits::Rows),
            filter: None,
            name: "a".to_owned(),
        }
    }

    fn lag(input: usize, offset: i64, default: Option<usize>) -> WindowFunctionPlan {
        plan(WindowFunction::Offset {
            input,
            offset,
            default,
            ignore_nulls: false,
            data_type: ArrowType::Int64,
        })
    }

    #[test]
    fn a_definition_is_the_function_and_not_what_it_reads() {
        let bytes = |f: &WindowFunctionPlan| window_function_definition(f).unwrap();
        let mut other = lag(4, -1, Some(2));
        other.filter = Some(3);
        other.name = "b".to_owned();
        assert_eq!(bytes(&lag(1, -1, None)), bytes(&other));
        assert_ne!(bytes(&lag(1, -1, None)), bytes(&lag(1, -2, None)));

        let sum = |column, name| {
            let call = AggregateExpr::new(AggregateFunction::Sum, column, ArrowType::Int64, name);
            plan(WindowFunction::Aggregate(call))
        };
        assert_eq!(bytes(&sum(1, "a")), bytes(&sum(2, "b")));
        let mut whole = sum(1, "a");
        whole.frame.upper = FrameBound::UnboundedFollowing;
        assert_ne!(bytes(&sum(1, "a")), bytes(&whole));
        assert_ne!(bytes(&plan(WindowFunction::Rank)), bytes(&sum(1, "a")));
    }
}
