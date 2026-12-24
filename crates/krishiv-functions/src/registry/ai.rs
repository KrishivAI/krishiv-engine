// SPDX-License-Identifier: Apache-2.0
//! The registry rows of Krishiv's AI functions: `ai_complete`, `try_ai_complete`, `ai_embed` and `ai_count_tokens`.
//!
//! The analyzer types a call itself, because the type of `ai_complete` follows its `response_format`; the result
//! types here are those of a call without one.

use krishiv_common::error::KrishivError;
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use super::Execution;
use super::defs::{Spec, scalar};
use crate::signature::{ArgType, Arity, CallTypes, InputType, Inputs};

/// The AI functions, sorted.
pub(super) const NAMES: &[&str] = &[
    "ai_complete",
    "ai_count_tokens",
    "ai_embed",
    "try_ai_complete",
];

/// How many arguments the AI function `name` takes; `None` for any other function.
pub(super) fn arity(name: &str) -> Option<Arity> {
    match name {
        "ai_complete" | "try_ai_complete" => Some(Arity::new(
            [false, true, true, true, true, false, false],
            "[1, 2, 3, 4]",
        )),
        "ai_embed" | "ai_count_tokens" => Some(Arity::new(
            [false, true, true, false, false, false, false],
            "[1, 2]",
        )),
        _ => None,
    }
}

pub(super) fn specs() -> Vec<Spec> {
    let text = || InputType::Exact(DataType::String);
    let with_model = Inputs::Expects(vec![text(), text()]);
    let complete = Inputs::Expects(vec![text(), text(), text(), InputType::Any]);
    let mut specs = scalar(&["ai_complete"], &complete, complete_result);
    specs.extend(scalar(&["try_ai_complete"], &complete, try_complete_result));
    specs.extend(scalar(&["ai_embed"], &with_model, embed_result));
    specs.extend(scalar(&["ai_count_tokens"], &with_model, count_result));
    for spec in &mut specs {
        spec.execution = Execution::Ai;
    }
    specs
}

fn complete_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::String, true))
}

fn try_complete_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let error = StructType::new([
        StructField::new("class", DataType::String, true),
        StructField::new("message", DataType::String, true),
    ]);
    let answer = StructType::new([
        StructField::new("result", DataType::String, true),
        StructField::new("error", DataType::Struct(error), true),
    ]);
    Ok(ArgType::new(DataType::Struct(answer), true))
}

fn embed_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let vector = ArrayType::new(DataType::Float, false);
    Ok(ArgType::new(DataType::Array(vector.into()), true))
}

fn count_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Integer, true))
}
