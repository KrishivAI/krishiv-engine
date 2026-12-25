// SPDX-License-Identifier: Apache-2.0
//! The wire forms of a model call and of the node that runs it (feature `ai_functions`), kept out of `encode.rs`
//! and `decode.rs`, which are near the file-size cap.
//!
//! A plan names a model and never says how to reach it, so nothing here carries an endpoint or a credential. The
//! texts a query supplies (the model, the options, the response format) are classified as a source's options are:
//! an inline secret or a URL with credentials is refused (ADR 0038).

use std::collections::BTreeMap;

use krishiv_exec::physical::{AiCallPlan, PhysNode};
use krishiv_plan::{AiCall, AiFunction, AttrId, ai_call};

use crate::decode::{self, Decoder};
use crate::encode::{self, Encoder, map_entry};
use crate::error::{CodecError, Result, corrupt};
use crate::proto as pb;

/// The option whose key reads as sensitive ("token") and whose value is a count.
const MAX_TOKENS: &str = "max_tokens";

impl Encoder {
    /// An `AiEval` node.
    pub(crate) fn ai_eval(&mut self, node: &PhysNode) -> Result<pb::AiEvalNode> {
        let PhysNode::AiEval {
            input,
            layout,
            calls,
        } = node
        else {
            return Err(CodecError::Unsupported(
                "a node that is not an AiEval written as one".to_owned(),
            ));
        };
        Ok(pb::AiEvalNode {
            input: self.node_index(input)?,
            layout: encode::layout(layout),
            calls: calls
                .iter()
                .map(|c| {
                    Ok(pb::AiEvalCall {
                        call: self.expr(&c.call)?,
                        ansi: c.ansi,
                        guard: c.guard.as_ref().map(|g| self.expr(g)).transpose()?,
                        output: c.output.0,
                    })
                })
                .collect::<Result<_>>()?,
        })
    }
}

impl Decoder {
    /// An `AiEval` node, whose calls must be model calls.
    pub(crate) fn ai_eval(&mut self, a: &pb::AiEvalNode) -> Result<PhysNode> {
        Ok(PhysNode::AiEval {
            input: self.boxed(a.input)?,
            layout: decode::layout(&a.layout),
            calls: a
                .calls
                .iter()
                .map(|c| {
                    let call = self.expr_ref(c.call)?;
                    if ai_call(&call).is_none() {
                        return Err(corrupt("an AiEval call that is not a model call"));
                    }
                    Ok(AiCallPlan {
                        call,
                        ansi: c.ansi,
                        guard: c.guard.map(|g| self.expr_ref(g)).transpose()?,
                        output: AttrId(c.output),
                    })
                })
                .collect::<Result<_>>()?,
        })
    }
}

/// `value` when it holds no credential; an error naming `key` otherwise.
fn plain(key: &str, value: &str) -> Result<String> {
    Ok(map_entry(key, value)?.value)
}

/// One option of a call. A token limit is the one sensitive-looking key let through, and only with a count for its
/// value.
fn option(key: &str, value: &str) -> Result<pb::MapLiteralEntry> {
    if key == MAX_TOKENS && value.parse::<u64>().is_ok() {
        return Ok(pb::MapLiteralEntry {
            key: key.to_owned(),
            value: value.to_owned(),
        });
    }
    map_entry(key, value)
}

/// The identity of a model call.
pub(crate) fn encode_call(call: &AiCall) -> Result<pb::AiFunctionCall> {
    let function = match call.function {
        AiFunction::Complete => pb::AiFunctionKind::Complete,
        AiFunction::Embed => pb::AiFunctionKind::Embed,
        AiFunction::CountTokens => pb::AiFunctionKind::CountTokens,
        AiFunction::Classify => pb::AiFunctionKind::Classify,
        AiFunction::Extract => pb::AiFunctionKind::Extract,
        AiFunction::Summarize => pb::AiFunctionKind::Summarize,
        AiFunction::Translate => pb::AiFunctionKind::Translate,
        AiFunction::Sentiment => pb::AiFunctionKind::Sentiment,
        AiFunction::Redact => pb::AiFunctionKind::Redact,
        AiFunction::Filter => pb::AiFunctionKind::Filter,
        AiFunction::Agg => pb::AiFunctionKind::Agg,
        AiFunction::SummarizeAgg => pb::AiFunctionKind::SummarizeAgg,
        _ => {
            return Err(CodecError::Unsupported(format!(
                "`{}`, an AI function this version does not know",
                call.name()
            )));
        }
    };
    Ok(pb::AiFunctionCall {
        function: function as i32,
        is_try: call.is_try,
        model: plain("model", &call.model)?,
        template_version: call.template_version,
        response_format: call
            .response_format
            .as_deref()
            .map(|f| plain("response_format", f))
            .transpose()?,
        options: call
            .options
            .iter()
            .map(|(k, v)| option(k, v))
            .collect::<Result<_>>()?,
    })
}

/// The identity of a model call, each option key once.
pub(crate) fn decode_call(c: &pb::AiFunctionCall) -> Result<AiCall> {
    // Exhaustive, so a value added to the schema does not compile until it is mapped.
    let function = match pb::AiFunctionKind::try_from(c.function) {
        Ok(pb::AiFunctionKind::Complete) => AiFunction::Complete,
        Ok(pb::AiFunctionKind::Embed) => AiFunction::Embed,
        Ok(pb::AiFunctionKind::CountTokens) => AiFunction::CountTokens,
        Ok(pb::AiFunctionKind::Classify) => AiFunction::Classify,
        Ok(pb::AiFunctionKind::Extract) => AiFunction::Extract,
        Ok(pb::AiFunctionKind::Summarize) => AiFunction::Summarize,
        Ok(pb::AiFunctionKind::Translate) => AiFunction::Translate,
        Ok(pb::AiFunctionKind::Sentiment) => AiFunction::Sentiment,
        Ok(pb::AiFunctionKind::Redact) => AiFunction::Redact,
        Ok(pb::AiFunctionKind::Filter) => AiFunction::Filter,
        Ok(pb::AiFunctionKind::Agg) => AiFunction::Agg,
        Ok(pb::AiFunctionKind::SummarizeAgg) => AiFunction::SummarizeAgg,
        Ok(pb::AiFunctionKind::Unspecified) | Err(_) => {
            return Err(corrupt("an unknown AI function"));
        }
    };
    let mut options = BTreeMap::new();
    for e in &c.options {
        if options.insert(e.key.clone(), e.value.clone()).is_some() {
            return Err(corrupt("an option of an AI call given twice"));
        }
    }
    Ok(AiCall {
        function,
        is_try: c.is_try,
        model: c.model.clone(),
        template_version: c.template_version,
        response_format: c.response_format.clone(),
        options,
    })
}
