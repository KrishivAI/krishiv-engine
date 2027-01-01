// SPDX-License-Identifier: Apache-2.0
//! The aggregate expressions of `krishiv.plan.v1`, written side of
//! `decode_aggregate`.

use std::cell::Cell;
use std::sync::Arc;

use krishiv_exec::aggregate::{AggInput, AggregateExpr, AggregateFunction, UdafCall};

use crate::arrow::schema_bytes;
use crate::encode::{arrow_bytes, flagged_schema_bytes, indexes, spark_type};
use crate::error::{CodecError, Result};
use crate::features::arrow_type_is_nested;
use crate::proto as pb;

pub(crate) fn aggregate_expr(a: &AggregateExpr, nested: &Cell<bool>) -> Result<pb::AggregateExpr> {
    let mut expr = aggregate_function(a, nested)?;
    if let Some(f) = &a.element {
        expr.result_element =
            flagged_schema_bytes(&arrow_schema::Schema::new(vec![Arc::clone(f)]), nested);
    }
    Ok(expr)
}

/// The bytes that name what `a` computes, for the definition hash of a streaming query's
/// checkpoint: the function with its parameters as `krishiv.plan.v1` writes them. The arguments,
/// the filter, their types and the output name are left out; the caller hashes the columns `a`
/// reads. The numbers of the proto never change (ADR 0040), so neither do these bytes.
///
/// # Errors
/// [`CodecError::Unsupported`] for an aggregate no plan can hold.
pub fn aggregate_definition(a: &AggregateExpr) -> Result<Vec<u8>> {
    use prost::Message as _;
    Ok(named_function(a)?.encode_to_vec())
}

/// `a` as [`aggregate_definition`] writes it.
pub(crate) fn named_function(a: &AggregateExpr) -> Result<pb::AggregateExpr> {
    let mut expr = aggregate_function(a, &Cell::new(false))?;
    expr.args.clear();
    expr.arg_type.clear();
    expr.name.clear();
    expr.mask = None;
    if let Some(call) = &mut expr.udaf {
        // Arrow's own schema bytes, and what the arguments' columns and the state schema say.
        call.args.clear();
        call.arg_types.clear();
        call.state.clear();
        call.nullable = false;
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
        AggregateFunction::ModeBuilt { .. } => (pb::AggregateFunction::ModeBuilt, false),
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
        AggregateFunction::Product => (pb::AggregateFunction::Product, false),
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
        mode_value: crate::encode_mode::mode_value(&a.function, &a.arg_type)?,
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

#[cfg(test)]
mod tests {
    use arrow_schema::DataType as ArrowType;

    use super::*;

    #[test]
    fn a_definition_is_the_function_and_not_what_it_reads() {
        let call = |function, arg, ty, name| AggregateExpr::new(function, arg, ty, name);
        let sum = call(AggregateFunction::Sum, 1, ArrowType::Int64, "a");
        let mut other = call(AggregateFunction::Sum, 4, ArrowType::Float64, "b");
        other.mask = Some(2);
        let max = call(AggregateFunction::Max, 1, ArrowType::Int64, "a");
        let bytes = |a| aggregate_definition(a).unwrap();
        assert_eq!(bytes(&sum), bytes(&other));
        assert_ne!(bytes(&sum), bytes(&max));
    }
}
