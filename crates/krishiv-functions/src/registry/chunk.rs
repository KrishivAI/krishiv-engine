// SPDX-License-Identifier: Apache-2.0
//! The analysis signature of `chunk_text(text, max_chars[, overlap[, separators]])`, Krishiv's own
//! function: an array of non-null strings, nullable when an argument is.

use krishiv_types::{ArrayType, DataType};

use super::collection::split_result;
use super::defs::{Spec, scalar};
use crate::signature::{InputType, Inputs};

pub(super) fn specs() -> Vec<Spec> {
    let list = DataType::Array(ArrayType::new(DataType::String, true).into());
    let inputs = Inputs::Expects(vec![
        InputType::Exact(DataType::String),
        InputType::Exact(DataType::Integer),
        InputType::Exact(DataType::Integer),
        InputType::Exact(list),
    ]);
    scalar(&["chunk_text"], &inputs, split_result)
}
