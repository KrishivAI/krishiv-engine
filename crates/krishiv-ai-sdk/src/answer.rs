// SPDX-License-Identifier: Apache-2.0
//! What a provider returns, and the checks on it.

use std::fmt;

use crate::{ProviderError, ProviderErrorKind};

/// The answer for one row, or why that row has none.
pub type Outcome<T> = Result<T, ProviderError>;

/// Tokens a provider reported; `None` where it reported nothing.
///
/// A provider that reports one total for several rows puts it on the first answered row and `None` on the others,
/// so that the sum over the rows is the total.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// Tokens of the input.
    pub input: Option<u64>,
    /// Tokens of the answer.
    pub output: Option<u64>,
}

/// The answer to one prompt.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Completion {
    /// The text of the answer.
    pub text: String,
    /// The tokens it took.
    pub usage: TokenUsage,
    /// The version of the model that answered, when the provider names it.
    pub model_version: Option<String>,
    /// Why `text` is no answer to the prompt. The row then fails, and its tokens are counted all the same.
    pub unusable: Option<&'static str>,
}

impl Completion {
    /// An answer with no reported model version.
    #[must_use]
    pub fn new(text: String, usage: TokenUsage) -> Self {
        Self {
            text,
            usage,
            model_version: None,
            unusable: None,
        }
    }
}

impl fmt::Debug for Completion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Completion")
            .field("bytes", &self.text.len())
            .field("usage", &self.usage)
            .field("model_version", &self.model_version)
            .field("unusable", &self.unusable)
            .finish()
    }
}

/// The vector for one text.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct Embedding {
    /// The vector.
    pub values: Vec<f32>,
    /// The tokens it took.
    pub usage: TokenUsage,
}

impl Embedding {
    /// A vector and the tokens it took.
    #[must_use]
    pub fn new(values: Vec<f32>, usage: TokenUsage) -> Self {
        Self { values, usage }
    }
}

impl fmt::Debug for Embedding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embedding")
            .field("dimension", &self.values.len())
            .field("usage", &self.usage)
            .finish()
    }
}

/// `answers`, when there is one for each of the `sent` rows.
///
/// # Errors
/// [`ProviderErrorKind::InvalidResponse`] for any other count: no answer can then be matched to its row.
pub fn check_rows<T>(sent: usize, answers: Vec<T>) -> Result<Vec<T>, ProviderError> {
    if answers.len() == sent {
        return Ok(answers);
    }
    Err(invalid(&format!(
        "the provider returned {} answers for {sent} rows",
        answers.len()
    )))
}

/// `answers`, when there is one for each of the `sent` rows. A vector that does not have `dimension` values, or
/// has one that is not finite, becomes that row's [`ProviderErrorKind::InvalidResponse`].
///
/// # Errors
/// As [`check_rows`].
pub fn check_embeddings(
    sent: usize,
    dimension: usize,
    answers: Vec<Outcome<Embedding>>,
) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
    let answers = check_rows(sent, answers)?;
    Ok(answers
        .into_iter()
        .map(|answer| answer.and_then(|e| check_embedding(dimension, e)))
        .collect())
}

fn check_embedding(dimension: usize, embedding: Embedding) -> Outcome<Embedding> {
    if embedding.values.len() != dimension {
        return Err(invalid(&format!(
            "the provider returned an embedding with {} dimensions; the model is declared with {dimension}",
            embedding.values.len()
        )));
    }
    if let Some(at) = embedding.values.iter().position(|v| !v.is_finite()) {
        return Err(invalid(&format!(
            "value {at} of the embedding is not a finite number"
        )));
    }
    Ok(embedding)
}

fn invalid(text: &str) -> ProviderError {
    ProviderError::new(ProviderErrorKind::InvalidResponse, text, &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn embedding(values: &[f32]) -> Embedding {
        Embedding::new(values.to_vec(), TokenUsage::default())
    }

    #[test]
    fn a_missing_or_extra_answer_fails_the_batch() {
        assert_eq!(check_rows(2, vec![1, 2]), Ok(vec![1, 2]));
        for answers in [vec![1], vec![1, 2, 3]] {
            let e = check_rows(2, answers).unwrap_err();
            assert_eq!(e.kind(), ProviderErrorKind::InvalidResponse);
        }
        assert!(check_embeddings(1, 2, vec![]).is_err());
    }

    #[test]
    fn a_bad_vector_fails_its_own_row_only() {
        let refused = ProviderError::new(ProviderErrorKind::InvalidRequest, "too long", &[]);
        let got = check_embeddings(
            6,
            2,
            vec![
                Ok(embedding(&[0.5, -1.0])),
                Ok(embedding(&[0.5])),
                Ok(embedding(&[0.5, f32::NAN])),
                Ok(embedding(&[f32::INFINITY, 0.5])),
                Ok(embedding(&[])),
                Err(refused.clone()),
            ],
        )
        .unwrap();
        assert_eq!(got[0], Ok(embedding(&[0.5, -1.0])));
        for row in &got[1..5] {
            let e = row.as_ref().unwrap_err();
            assert_eq!(e.kind(), ProviderErrorKind::InvalidResponse);
            assert!(!e.is_retryable());
        }
        assert_eq!(got[5], Err(refused));
    }

    #[test]
    fn debug_shows_no_answer_text() {
        let shown = format!(
            "{:?}",
            Completion::new("private".to_owned(), TokenUsage::default())
        );
        assert!(
            shown.contains("bytes: 7") && !shown.contains("private"),
            "{shown}"
        );
        assert!(format!("{:?}", embedding(&[0.25])).contains("dimension: 1"));
    }
}
