// SPDX-License-Identifier: Apache-2.0
//! The signatures of `__iceberg_mask(action, column)` and `__iceberg_mask_salted(action, column)`: the column
//! masks of an Iceberg REST catalog's read restrictions. Only the analyzer builds them; `action` is a literal
//! (`krishiv_kernels::iceberg_mask::MaskAction::text`), and the salted one holds the digest whose salt changes
//! with every query.

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_kernels::iceberg_mask::MaskAction;
use krishiv_types::DataType;

use super::defs::{Spec, exact, scalar};
use crate::signature::{ArgType, CallTypes, Constant, InputType, Inputs};

/// The column's type; not NULL-able for a fixed value.
fn result(c: &CallTypes<'_>, salted: bool) -> Result<ArgType, KrishivError> {
    let action = match c.constant(0) {
        Some(Constant::String(text)) => MaskAction::parse(text),
        _ => None,
    };
    let column = c.args().get(1);
    match (action, column.and_then(|a| a.data_type.as_ref())) {
        (Some(action), Some(t))
            if action.takes(t) && (action == MaskAction::Sha256QueryLocal) == salted =>
        {
            let nullable = column.is_none_or(|a| a.nullable);
            Ok(ArgType::new(t.clone(), nullable && action.keeps_null()))
        }
        _ => Err(InternalError {
            message: "a column mask over a type it does not take".to_owned(),
        }
        .into()),
    }
}

/// The signatures of this family.
pub(super) fn specs() -> Vec<Spec> {
    let inputs = Inputs::Expects(vec![exact(DataType::String), InputType::Any]);
    let mut out = scalar(&["__iceberg_mask"], &inputs, |c| result(c, false));
    out.extend(scalar(&["__iceberg_mask_salted"], &inputs, |c| {
        result(c, true)
    }));
    out
}
