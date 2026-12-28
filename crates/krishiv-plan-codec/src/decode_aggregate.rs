// SPDX-License-Identifier: Apache-2.0
//! The wire forms of the aggregate functions that carry parameters (`percentile`, `percentile_approx`,
//! `percentile_disc`, `approx_count_distinct`, `histogram_numeric`) and of an aggregate UDF's call, checked on decode
//! (moved out of `decode.rs` to keep it under 2,000 lines).

use krishiv_exec::aggregate::{AggregateFunction, BuiltValue, UdafCall};

use crate::error::{Result, corrupt};
use crate::proto as pb;

/// The `mode` of a value that its call makes.
pub(crate) fn mode_built_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    match built_value(&a.mode_value)? {
        BuiltValue::Read => Err(corrupt("a built mode of a value that is read")),
        value => Ok(AggregateFunction::ModeBuilt { value }),
    }
}

/// The value of a `ModeBuilt` from its preorder list.
fn built_value(nodes: &[pb::ModeValue]) -> Result<BuiltValue> {
    if nodes.is_empty() {
        return Err(corrupt("a built mode without its value"));
    }
    let mut rest = nodes.iter();
    let value = built_node(&mut rest, BuiltValue::MAX_DEPTH)?;
    if rest.next().is_some() {
        return Err(corrupt("a built mode value with entries left over"));
    }
    Ok(value)
}

/// The next value of `rest`, which may nest `levels` more times.
fn built_node(rest: &mut std::slice::Iter<'_, pb::ModeValue>, levels: usize) -> Result<BuiltValue> {
    use pb::ModeValueKind as Kind;
    let Some(v) = rest.next() else {
        return Err(corrupt("a built mode value that ends early"));
    };
    match Kind::try_from(v.kind).unwrap_or(Kind::Unspecified) {
        Kind::Parts => {
            let Some(below) = levels.checked_sub(1) else {
                return Err(corrupt("a built mode value that nests too deeply"));
            };
            let parts = (0..v.parts).map(|_| built_node(rest, below));
            Ok(BuiltValue::Parts(parts.collect::<Result<_>>()?))
        }
        Kind::Read if v.parts == 0 => Ok(BuiltValue::Read),
        Kind::Literal if v.parts == 0 => Ok(BuiltValue::Literal),
        _ => Err(corrupt(
            "a built mode value of an unknown kind or with parts",
        )),
    }
}

/// A `percentile` function from its wire form: the percentages must be
/// present, finite and in `[0.0, 1.0]` (the analyzer folds them), and no
/// parameter of another variant may be set.
pub(crate) fn percentile_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    let bad = || corrupt("a `percentile` of bad parameters");
    if a.percentile_accuracy != 0 || a.percentile_legacy || a.hll_precision != 0 {
        return Err(bad());
    }
    if (a.percentages.is_empty() && !a.percentile_array)
        || a.percentages
            .iter()
            .any(|p| !p.is_finite() || !(0.0..=1.0).contains(p))
    {
        return Err(bad());
    }
    Ok(AggregateFunction::Percentile {
        percentages: a.percentages.clone(),
        array: a.percentile_array,
        reverse: a.percentile_reverse,
    })
}

/// A `percentile_approx` function from its wire form.
pub(crate) fn percentile_approx_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    let bad = || corrupt("a `percentile_approx` of bad parameters");
    if a.percentile_reverse || a.percentile_legacy || a.hll_precision != 0 {
        return Err(bad());
    }
    if a.percentile_accuracy <= 0
        || (a.percentages.is_empty() && !a.percentile_array)
        || a.percentages
            .iter()
            .any(|p| !p.is_finite() || !(0.0..=1.0).contains(p))
    {
        return Err(bad());
    }
    Ok(AggregateFunction::PercentileApprox {
        percentages: a.percentages.clone(),
        array: a.percentile_array,
        accuracy: a.percentile_accuracy,
    })
}

/// A `percentile_disc` function from its wire form: one percentage.
pub(crate) fn percentile_disc_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    let bad = || corrupt("a `percentile_disc` of bad parameters");
    if a.percentile_accuracy != 0 || a.hll_precision != 0 {
        return Err(bad());
    }
    if (a.percentages.is_empty() && !a.percentile_array)
        || a.percentages
            .iter()
            .any(|p| !p.is_finite() || !(0.0..=1.0).contains(p))
    {
        return Err(bad());
    }
    Ok(AggregateFunction::PercentileDisc {
        percentages: a.percentages.clone(),
        array: a.percentile_array,
        reverse: a.percentile_reverse,
        legacy: a.percentile_legacy,
    })
}

/// An `approx_count_distinct` function from its wire form.
pub(crate) fn hll_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    let bad = || corrupt("an `approx_count_distinct` of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
        || !(4..=30).contains(&a.hll_precision)
    {
        return Err(bad());
    }
    Ok(AggregateFunction::ApproxCountDistinct { p: a.hll_precision })
}

/// A `histogram_numeric` function from its wire form.
pub(crate) fn histogram_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
        || a.hll_precision != 0
        || a.histogram_bins < 2
    {
        return Err(corrupt("a `histogram_numeric` of bad parameters"));
    }
    Ok(AggregateFunction::HistogramNumeric {
        nb: a.histogram_bins,
    })
}

/// An aggregate's map-order boundary (`unsorted_map_keys_from`): a position in
/// its grouping columns, so never past them.
pub(crate) fn map_order_boundary(a: &pb::AggregateNode) -> Result<Option<usize>> {
    let from = a
        .unsorted_map_keys_from
        .map(crate::decode::usize_of)
        .transpose()?;
    if from.is_some_and(|k| k > a.group_by.len()) {
        return Err(corrupt(
            "an aggregate whose map-order boundary is past its keys",
        ));
    }
    Ok(from)
}

/// The call of an aggregate UDF from its wire form.
pub(crate) fn udaf_call(u: Option<&pb::UdafCall>) -> Result<UdafCall> {
    let u = u.ok_or_else(|| corrupt("an aggregate UDF without its call"))?;
    let fields = |b: &[u8]| -> Result<Vec<arrow_schema::Field>> {
        Ok(crate::arrow::schema_from(b)?
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect())
    };
    let state = fields(&u.state)?;
    if state.is_empty() {
        return Err(corrupt("an aggregate UDF without state columns"));
    }
    let args = fields(&u.args)?;
    if u.arg_types.len() != args.len() {
        return Err(corrupt(
            "an aggregate UDF whose argument types and columns differ",
        ));
    }
    Ok(UdafCall {
        name: u.name.clone(),
        version: u32::try_from(u.version).map_err(|_| corrupt("a UDF version out of range"))?,
        arg_types: u
            .arg_types
            .iter()
            .map(crate::decode::spark_type)
            .collect::<Result<_>>()?,
        args,
        result: crate::decode::spark_type(
            u.result
                .as_ref()
                .ok_or_else(|| corrupt("an aggregate UDF without its result type"))?,
        )?,
        nullable: u.nullable,
        state,
    })
}
