// SPDX-License-Identifier: Apache-2.0
//! The registry rows of Krishiv's AI functions: `ai_complete`, `ai_embed`, `ai_count_tokens`, `ai_similarity`, the
//! task functions (`ai_classify`, `ai_extract`, ...), the aggregates `ai_agg` and `ai_summarize_agg`, and the `try_` forms.
//!
//! The analyzer types a call itself, because the type of `ai_complete` follows its `response_format` and that of
//! `ai_extract` its fields; the result types here are those of a call without a format, and of one `value` field.

use krishiv_common::error::KrishivError;
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use super::Execution;
use super::defs::{Spec, scalar};
use crate::signature::{ArgType, Arity, CallTypes, FunctionKind, InputType, Inputs};

/// The AI functions, sorted.
pub(super) const NAMES: &[&str] = &[
    "ai_agg",
    "ai_classify",
    "ai_complete",
    "ai_count_tokens",
    "ai_embed",
    "ai_extract",
    "ai_filter",
    "ai_redact",
    "ai_sentiment",
    "ai_similarity",
    "ai_summarize",
    "ai_summarize_agg",
    "ai_translate",
    "try_ai_agg",
    "try_ai_classify",
    "try_ai_complete",
    "try_ai_extract",
    "try_ai_filter",
    "try_ai_redact",
    "try_ai_sentiment",
    "try_ai_summarize",
    "try_ai_summarize_agg",
    "try_ai_translate",
];

/// How many arguments the AI function `name` takes; `None` for any other function.
pub(super) fn arity(name: &str) -> Option<Arity> {
    match name.strip_prefix("try_").unwrap_or(name) {
        "ai_agg" | "ai_classify" | "ai_extract" => Some(Arity::new(
            [false, false, true, true, true, false, false],
            "[2, 3, 4]",
        )),
        "ai_translate" => Some(Arity::new(
            [false, false, true, true, true, true, false],
            "[2, 3, 4, 5]",
        )),
        "ai_sentiment" | "ai_summarize_agg" => Some(Arity::new(
            [false, true, true, true, false, false, false],
            "[1, 2, 3]",
        )),
        "ai_similarity" => Some(Arity::new(
            [false, false, true, true, false, false, false],
            "[2, 3]",
        )),
        "ai_complete" | "ai_summarize" | "ai_redact" => Some(Arity::new(
            [false, true, true, true, true, false, false],
            "[1, 2, 3, 4]",
        )),
        "ai_embed" | "ai_count_tokens" | "ai_filter" => Some(Arity::new(
            [false, true, true, false, false, false, false],
            "[1, 2]",
        )),
        _ => None,
    }
}

pub(super) fn specs() -> Vec<Spec> {
    let text = || InputType::Exact(DataType::String);
    let any = || InputType::Any;
    let with_model = Inputs::Expects(vec![text(), text()]);
    // The constant arguments of `Any` type are read, and refused, by the analyzer.
    let complete = Inputs::Expects(vec![text(), text(), text(), any()]);
    let with_argument = Inputs::Expects(vec![text(), any(), text(), any()]);
    let translate = Inputs::Expects(vec![text(), text(), text(), text(), any()]);
    let sentiment = Inputs::Expects(vec![text(), text(), any()]);
    let two_texts = Inputs::Expects(vec![text(), text()]);
    let similarity = Inputs::Expects(vec![text(), text(), text()]);
    let mut specs = scalar(&["ai_embed"], &with_model, embed_result);
    specs.extend(scalar(&["ai_count_tokens"], &with_model, count_result));
    specs.extend(scalar(&["ai_similarity"], &similarity, similarity_result));
    specs.extend(scalar(&["ai_complete", "ai_agg"], &complete, text_result));
    specs.extend(scalar(
        &["try_ai_complete", "try_ai_agg"],
        &complete,
        try_text_result,
    ));
    specs.extend(scalar(
        &["ai_classify", "ai_redact", "ai_summarize"],
        &with_argument,
        text_result,
    ));
    specs.extend(scalar(
        &["try_ai_classify", "try_ai_redact", "try_ai_summarize"],
        &with_argument,
        try_text_result,
    ));
    specs.extend(scalar(&["ai_extract"], &with_argument, extract_result));
    specs.extend(scalar(
        &["try_ai_extract"],
        &with_argument,
        try_extract_result,
    ));
    specs.extend(scalar(&["ai_translate"], &translate, text_result));
    specs.extend(scalar(&["try_ai_translate"], &translate, try_text_result));
    specs.extend(scalar(
        &["ai_sentiment", "ai_summarize_agg"],
        &sentiment,
        text_result,
    ));
    specs.extend(scalar(
        &["try_ai_sentiment", "try_ai_summarize_agg"],
        &sentiment,
        try_text_result,
    ));
    specs.extend(scalar(&["ai_filter"], &two_texts, filter_result));
    specs.extend(scalar(&["try_ai_filter"], &two_texts, try_filter_result));
    for spec in &mut specs {
        spec.execution = Execution::Ai;
        if spec.name.ends_with("_agg") {
            spec.kind = FunctionKind::Aggregate;
        }
    }
    specs
}

fn text_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::String, true))
}

fn try_text_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(try_result(DataType::String))
}

fn filter_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Boolean, true))
}

fn try_filter_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(try_result(DataType::Boolean))
}

fn extract_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(one_field(), true))
}

fn try_extract_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(try_result(one_field()))
}

fn one_field() -> DataType {
    DataType::Struct(StructType::new([StructField::new(
        "value",
        DataType::String,
        true,
    )]))
}

/// The struct a `try_` function returns around a `result` of this type.
fn try_result(result: DataType) -> ArgType {
    let error = StructType::new([
        StructField::new("class", DataType::String, true),
        StructField::new("message", DataType::String, true),
    ]);
    let answer = StructType::new([
        StructField::new("result", result, true),
        StructField::new("error", DataType::Struct(error), true),
    ]);
    ArgType::new(DataType::Struct(answer), true)
}

fn similarity_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Double, true))
}

fn embed_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    let vector = ArrayType::new(DataType::Float, false);
    Ok(ArgType::new(DataType::Array(vector.into()), true))
}

fn count_result(_: &CallTypes<'_>) -> Result<ArgType, KrishivError> {
    Ok(ArgType::new(DataType::Integer, true))
}
