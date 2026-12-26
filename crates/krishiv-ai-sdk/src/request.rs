// SPDX-License-Identifier: Apache-2.0
//! The batches a provider gets. Their `Debug` shows sizes, never the text of a row.

use std::fmt;

use crate::ModelRef;

/// Settings of a completion that are the same for every row of a batch.
#[derive(Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct CompleteParams {
    /// The instruction sent before each prompt.
    pub system: Option<String>,
    /// The most tokens of one answer.
    pub max_tokens: Option<u32>,
    /// The sampling temperature.
    pub temperature: Option<f64>,
    /// The JSON schema an answer must follow, as JSON text.
    pub json_schema: Option<String>,
}

impl fmt::Debug for CompleteParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteParams")
            .field("system_bytes", &self.system.as_ref().map(String::len))
            .field("max_tokens", &self.max_tokens)
            .field("temperature", &self.temperature)
            .field(
                "json_schema_bytes",
                &self.json_schema.as_ref().map(String::len),
            )
            .finish()
    }
}

/// Prompts to complete, one per row.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct CompleteBatch {
    /// The model to call.
    pub model: ModelRef,
    /// The prompts.
    pub prompts: Vec<String>,
    /// The settings for all prompts.
    pub params: CompleteParams,
}

impl CompleteBatch {
    /// A batch of `prompts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, prompts: Vec<String>, params: CompleteParams) -> Self {
        Self {
            model,
            prompts,
            params,
        }
    }
}

impl fmt::Debug for CompleteBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteBatch")
            .field("model", &self.model)
            .field("rows", &self.prompts.len())
            .field("bytes", &bytes(&self.prompts))
            .field("params", &self.params)
            .finish()
    }
}

/// Texts to embed, one per row.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EmbedBatch {
    /// The model to call.
    pub model: ModelRef,
    /// The texts.
    pub texts: Vec<String>,
}

impl EmbedBatch {
    /// A batch of `texts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, texts: Vec<String>) -> Self {
        Self { model, texts }
    }
}

impl fmt::Debug for EmbedBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbedBatch")
            .field("model", &self.model)
            .field("rows", &self.texts.len())
            .field("bytes", &bytes(&self.texts))
            .finish()
    }
}

/// Texts to count the tokens of, one per row.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TokenBatch {
    /// The model whose tokens are counted.
    pub model: ModelRef,
    /// The texts.
    pub texts: Vec<String>,
}

impl TokenBatch {
    /// A batch of `texts` for `model`.
    #[must_use]
    pub fn new(model: ModelRef, texts: Vec<String>) -> Self {
        Self { model, texts }
    }
}

impl fmt::Debug for TokenBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenBatch")
            .field("model", &self.model)
            .field("rows", &self.texts.len())
            .field("bytes", &bytes(&self.texts))
            .finish()
    }
}

fn bytes(rows: &[String]) -> usize {
    rows.iter().map(String::len).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_shows_sizes_and_no_text() {
        let model = || ModelRef::new("m", "model-1");
        let rows = || vec!["private".to_owned(), "é".to_owned()];
        let params = CompleteParams {
            system: Some("private".to_owned()),
            json_schema: Some("private".to_owned()),
            ..CompleteParams::default()
        };
        for shown in [
            format!("{:?}", CompleteBatch::new(model(), rows(), params)),
            format!("{:?}", EmbedBatch::new(model(), rows())),
            format!("{:?}", TokenBatch::new(model(), rows())),
        ] {
            assert!(!shown.contains("private"), "{shown}");
            assert!(shown.contains("rows: 2, bytes: 9"), "{shown}");
        }
    }
}
