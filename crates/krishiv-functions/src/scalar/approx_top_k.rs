// SPDX-License-Identifier: Apache-2.0
//! `approx_top_k_estimate(state, k)`: Spark's `ApproxTopKEstimate` at tag v4.2.0 (`ApproxTopKExpressions.scala`).
//! For each row: `k` must not be NULL (`APPROX_TOP_K_NULL_ARG`), then `checkK` and `checkMaxItemsTracked(max, k)`
//! against the state's `maxItemsTracked`, then the sketch's top `k` items as `array<struct<item, count>>`. A NULL
//! state row is NULL (Spark fails on it with a null pointer).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Fields};
use krishiv_common::error::{ApproxTopKMaxItemsTrackedLessThanK, ApproxTopKNullArg, KrishivError};

use super::args::{Inputs, Prim, internal, to_binary};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};
use crate::registry::approx_top_k::{check_max_items_tracked, non_positive, result_type};
use crate::sketch::approx_top_k::TopKBuffer;
use crate::sketch::top_k_arrow::{ArrowItem, ItemKind, result_column};
use crate::with_top_k_item;

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["approx_top_k_estimate"];

/// The item type of a state struct of Spark's four fields.
fn state_item(t: &DataType) -> Option<&DataType> {
    match t {
        DataType::Struct(f) if f.len() == 4 => Some(f[2].data_type()),
        _ => None,
    }
}

/// `checkK(k)` then `checkMaxItemsTracked(max, k)`.
fn check_sizes(k: i32, max: i32) -> Result<(), KrishivError> {
    if k <= 0 {
        return Err(non_positive("k", i64::from(k)));
    }
    check_max_items_tracked(i64::from(max))?;
    if max < k {
        return Err(ApproxTopKMaxItemsTrackedLessThanK {
            max_items_tracked: max.to_string(),
            k: k.to_string(),
        }
        .into());
    }
    Ok(())
}

/// The estimates of one batch, over items of `kind`.
fn estimate<T: ArrowItem>(
    x: &Inputs<'_>,
    kind: ItemKind,
    out: &DataType,
) -> Result<ArrayRef, KrishivError> {
    let k = x.int(1)?;
    let state = x.column(0)?;
    let s = state.as_struct_opt().ok_or_else(|| {
        internal("approx_top_k_estimate: a state that is not a struct".to_owned())
    })?;
    let sketches = to_binary(s.column(0).as_ref())?;
    let maxes = s.column(1).as_primitive_opt::<Int32Type>().ok_or_else(|| {
        internal("approx_top_k_estimate: a state size that is not an int".to_owned())
    })?;
    let mut rows = Vec::with_capacity(x.rows());
    for i in 0..x.rows() {
        let k = match &k {
            Prim::Array(v) => v.is_valid(i).then(|| v.value(i)),
            Prim::Scalar(v) => *v,
        };
        let k = k.ok_or_else(|| -> KrishivError {
            ApproxTopKNullArg {
                arg_name: "`k`".to_owned(),
            }
            .into()
        })?;
        if s.is_null(i) || sketches.is_null(i) || maxes.is_null(i) {
            rows.push(None);
            continue;
        }
        check_sizes(k, maxes.value(i))?;
        // Fable P2 (I2 @9b2b3b618): no `2^lgCur`-slot map per row when the items fit it.
        let top = TopKBuffer::<T>::top_k_of_bytes(
            sketches.value(i),
            T::ctx(kind),
            usize::try_from(k).unwrap_or(0),
        )
        .ok_or_else(|| {
            internal("approx_top_k_estimate: a sketch whose bytes do not decode".to_owned())
        })?;
        rows.push(Some(top));
    }
    result_column(rows, out)
}

/// `array<struct<item, count>>` type `t` with its item field of type `item`.
fn with_item(t: &DataType, item: &DataType) -> DataType {
    let DataType::List(element) = t else {
        return t.clone();
    };
    let DataType::Struct(fields) = element.data_type() else {
        return t.clone();
    };
    let fields: Fields = fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if i == 0 {
                Arc::new(f.as_ref().clone().with_data_type(item.clone()))
            } else {
                Arc::clone(f)
            }
        })
        .collect();
    DataType::List(Arc::new(
        element
            .as_ref()
            .clone()
            .with_data_type(DataType::Struct(fields)),
    ))
}

pub(super) fn bind(name: &str, args: &[BindArg], _opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let types: Vec<DataType> = args.iter().map(BindArg::data_type).collect();
    let binding = (|| {
        let [state, DataType::Int32] = types.as_slice() else {
            return Err(bad_types(listed, args));
        };
        let item = state_item(state).ok_or_else(|| bad_types(listed, args))?;
        let kind = ItemKind::of(item).ok_or_else(|| bad_types(listed, args))?;
        let out = krishiv_types::DataType::from_arrow(item)
            .map(|t| result_type(t).to_arrow())
            .map_err(|e| {
                internal(format!(
                    "approx_top_k_estimate over items of type {item:?}: {e}"
                ))
            })?;
        // Registry functions see decimals on the `Decimal128` carrier; the result's items keep it.
        let out = match item {
            DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
                with_item(&out, &DataType::Decimal128(*p, *s))
            }
            _ => out,
        };
        let ret = out.clone();
        Ok(Binding::new(
            ret,
            move |x: &Inputs<'_>| with_top_k_item!(kind, T => estimate::<T>(x, kind, &out)),
        ))
    })();
    Some((listed, binding))
}

/// The Arrow result type for items of `item`, for tests.
#[cfg(test)]
pub(super) fn result_arrow(item: &DataType) -> Option<DataType> {
    krishiv_types::DataType::from_arrow(item)
        .ok()
        .map(|t| result_type(t).to_arrow())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_are_checked_as_spark_checks_them() {
        assert!(check_sizes(2, 10).is_ok());
        let e = check_sizes(0, 10).map_err(|e| e.to_string()).err();
        assert!(e.is_some_and(|e| e.contains("APPROX_TOP_K_NON_POSITIVE_ARG")));
        let e = check_sizes(2, 1).map_err(|e| e.to_string()).err();
        assert!(e.is_some_and(|e| e.contains("APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K")));
        assert!(result_arrow(&DataType::Int32).is_some());
        assert!(state_item(&DataType::Int32).is_none());
    }
}
