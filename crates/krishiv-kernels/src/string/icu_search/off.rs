// SPDX-License-Identifier: Apache-2.0
//! `replace` and `translate` over the ICU collations in a build without `collations-icu`: the
//! analyzer refuses them first.

use arrow_array::types::Int32Type;
use arrow_array::{GenericStringArray, OffsetSizeTrait};

use super::StrOperand;
use crate::error::KernelError;
use crate::ops::Operand;

/// `replace` under an ICU collation.
///
/// # Errors
/// Always `INTERNAL_ERROR`: this build has no ICU data.
pub fn replace_icu<O: OffsetSizeTrait>(
    _collation: Operand<'_, Int32Type>,
    _input: StrOperand<'_, O>,
    _search: StrOperand<'_, O>,
    _replacement: StrOperand<'_, O>,
) -> Result<GenericStringArray<O>, KernelError> {
    Err(KernelError::internal("no ICU data".to_owned()))
}

/// `translate` under an ICU collation.
///
/// # Errors
/// As [`replace_icu`].
pub fn translate_icu<O: OffsetSizeTrait>(
    collation: Operand<'_, Int32Type>,
    input: StrOperand<'_, O>,
    from: StrOperand<'_, O>,
    to: StrOperand<'_, O>,
) -> Result<GenericStringArray<O>, KernelError> {
    replace_icu(collation, input, from, to)
}
