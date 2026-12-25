// SPDX-License-Identifier: Apache-2.0
//! Calls of a model as plan data (I13, design `ai-async-call-impl.md` §1).
//!
//! An [`AiCall`] names what a call asks for: the function, the model by its declared name, the
//! template and the options. It never holds a credential, an endpoint or a header: the process that
//! runs the call resolves the model name through its own provider registry.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use krishiv_types::DataType;

use crate::{Expr, ExprNode, FunctionId, FunctionKind, ResolvedExpr, ResolvedFunction};

/// The functions that ask a model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum AiFunction {
    /// `ai_complete`: a text answer to a prompt.
    Complete,
    /// `ai_embed`: the embedding of a text or a binary value.
    Embed,
    /// `ai_count_tokens`: how many tokens the model sees in a text.
    CountTokens,
    /// `ai_classify`: one of the labels the call names, or NULL.
    Classify,
    /// `ai_extract`: the named fields of a text, as a struct.
    Extract,
    /// `ai_summarize`: a summary of a text.
    Summarize,
    /// `ai_translate`: a text in another language.
    Translate,
    /// `ai_sentiment`: `positive`, `negative`, `neutral` or `mixed`.
    Sentiment,
    /// `ai_redact`: a text with its personal data masked.
    Redact,
    /// `ai_filter`: whether a statement holds.
    Filter,
    /// `ai_agg`: an answer to an instruction over the texts of a group.
    Agg,
    /// `ai_summarize_agg`: one summary of the texts of a group.
    SummarizeAgg,
}

impl AiFunction {
    /// Whether the call asks a text model for an answer: `ai_complete` and every task function, whose prompt
    /// template is the call's `system` option.
    #[must_use]
    pub const fn is_completion(self) -> bool {
        !matches!(self, Self::Embed | Self::CountTokens)
    }

    /// Whether the call is a task function: its prompt template is Krishiv's, its answer checked.
    #[must_use]
    pub const fn is_task(self) -> bool {
        self.is_completion() && !matches!(self, Self::Complete)
    }

    /// Whether the call's input is the JSON array of a group's texts, which may be split over several requests.
    #[must_use]
    pub const fn is_aggregate(self) -> bool {
        matches!(self, Self::Agg | Self::SummarizeAgg)
    }
}

/// One call of a model: everything a request depends on except its input.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AiCall {
    /// What is asked.
    pub function: AiFunction,
    /// The `try_` form: a failed row gives an error value and the query goes on.
    pub is_try: bool,
    /// The declared name of the model, never its endpoint.
    pub model: String,
    /// The version of the prompt template, so that a changed template asks again.
    pub template_version: u32,
    /// The answer's schema as the query wrote it (`response_format`).
    pub response_format: Option<String>,
    /// The options of the call by name: `max_tokens`, `system` and `temperature`. The analyzer refuses any other.
    pub options: BTreeMap<String, String>,
}

impl AiCall {
    /// A call of `function` on `model` with no options.
    #[must_use]
    pub fn new(function: AiFunction, model: impl Into<String>) -> Self {
        Self {
            function,
            is_try: false,
            model: model.into(),
            template_version: 1,
            response_format: None,
            options: BTreeMap::new(),
        }
    }

    /// The SQL name.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match (self.function, self.is_try) {
            (AiFunction::Complete, false) => "ai_complete",
            (AiFunction::Complete, true) => "try_ai_complete",
            (AiFunction::Embed, false) => "ai_embed",
            (AiFunction::Embed, true) => "try_ai_embed",
            (AiFunction::CountTokens, false) => "ai_count_tokens",
            (AiFunction::CountTokens, true) => "try_ai_count_tokens",
            (AiFunction::Classify, false) => "ai_classify",
            (AiFunction::Classify, true) => "try_ai_classify",
            (AiFunction::Extract, false) => "ai_extract",
            (AiFunction::Extract, true) => "try_ai_extract",
            (AiFunction::Summarize, false) => "ai_summarize",
            (AiFunction::Summarize, true) => "try_ai_summarize",
            (AiFunction::Translate, false) => "ai_translate",
            (AiFunction::Translate, true) => "try_ai_translate",
            (AiFunction::Sentiment, false) => "ai_sentiment",
            (AiFunction::Sentiment, true) => "try_ai_sentiment",
            (AiFunction::Redact, false) => "ai_redact",
            (AiFunction::Redact, true) => "try_ai_redact",
            (AiFunction::Filter, false) => "ai_filter",
            (AiFunction::Filter, true) => "try_ai_filter",
            (AiFunction::Agg, false) => "ai_agg",
            (AiFunction::Agg, true) => "try_ai_agg",
            (AiFunction::SummarizeAgg, false) => "ai_summarize_agg",
            (AiFunction::SummarizeAgg, true) => "try_ai_summarize_agg",
        }
    }

    /// The call over `args`. It is never deterministic: two requests with one input may answer
    /// differently, and each one costs money, so no rule may copy, merge or move it.
    #[must_use]
    pub fn over(self, args: Vec<Arc<Expr>>, data_type: DataType) -> ResolvedFunction {
        ResolvedFunction {
            id: FunctionId::Ai(Box::new(self)),
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: false,
        }
    }

    /// Everything but the name, as one text two different calls never share: strings are quoted
    /// and escaped. Keys and identity strings hold it.
    #[must_use]
    pub fn identity(&self) -> String {
        let mut out = format!("model={:?},template={}", self.model, self.template_version);
        // Writing to a `String` cannot fail.
        if let Some(format) = &self.response_format {
            let _ = write!(out, ",response_format={format:?}");
        }
        for (key, value) in &self.options {
            let _ = write!(out, ",option {key:?}={value:?}");
        }
        out
    }
}

/// The model call `e` is, if it is one.
#[must_use]
pub fn ai_call(e: &Expr) -> Option<(&AiCall, &ResolvedFunction)> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => match &f.id {
            FunctionId::Ai(call) => Some((call, f)),
            _ => None,
        },
        _ => None,
    }
}
