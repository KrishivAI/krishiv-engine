// SPDX-License-Identifier: Apache-2.0
//! The internal functions of `ai_search`'s keyword part. Only the analyzer and the planner build
//! them, with the argument types they need, so nothing is cast here and the binding checks the types.

use krishiv_common::error::KrishivError;
use krishiv_types::{ArrayType, DataType};

use super::defs::{Spec, scalar};
use crate::signature::{ArgType, CallTypes, Inputs};

/// `[words in the text, occurrences of the 1st query word, of the 2nd, ...]`; NULL for a NULL text.
#[expect(clippy::unnecessary_wraps, reason = "the type of a result rule")]
fn counts(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let list = DataType::Array(ArrayType::new(DataType::Long, false).into());
    Ok(ArgType::new(list, true))
}

#[expect(clippy::unnecessary_wraps, reason = "the type of a result rule")]
fn score(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Double, true))
}

/// Every signature of this family.
pub(super) fn specs() -> Vec<Spec> {
    let mut out = scalar(&["__ai_search_counts"], &Inputs::Any, counts);
    out.extend(scalar(&["__ai_search_score"], &Inputs::Any, score));
    out
}
