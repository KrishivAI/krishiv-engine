// SPDX-License-Identifier: Apache-2.0
//! [`ProviderError`] and the cleaning of its message.

use std::time::Duration;

use krishiv_common::redact::{REDACTED, redact};

/// The most characters a [`ProviderError`] message holds.
pub const MAX_MESSAGE_CHARS: usize = 512;

/// What went wrong with a request to a provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProviderErrorKind {
    /// The provider cannot be reached, or it answered with a server error.
    Unavailable,
    /// The provider refused the request because of a rate limit.
    RateLimited,
    /// No answer before the deadline.
    Timeout,
    /// The provider refused the credential.
    Authentication,
    /// The provider refused the request itself.
    InvalidRequest,
    /// The answer cannot be read, or it fails a check.
    InvalidResponse,
    /// The answer is larger than [`CallContext::max_response_bytes`](crate::CallContext::max_response_bytes).
    ResponseTooLarge,
    /// The provider or the model does not have this operation.
    Unsupported,
}

impl ProviderErrorKind {
    /// Whether the same request can succeed later.
    #[must_use]
    pub fn is_retryable(self) -> bool {
        matches!(self, Self::Unavailable | Self::RateLimited | Self::Timeout)
    }
}

/// A failed request. The message is safe to show: see [`ProviderError::new`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ProviderError {
    kind: ProviderErrorKind,
    message: String,
    retry_after: Option<Duration>,
}

impl ProviderError {
    /// An error with `text` as its message, after cleaning: every string in `secrets` is removed, then anything
    /// else that looks like a secret, control characters become spaces, and the rest is cut to
    /// [`MAX_MESSAGE_CHARS`].
    ///
    /// Pass every credential the request carried in `secrets`, and the provider's text uncut: a credential that
    /// was already cut in half is not recognised.
    #[must_use]
    pub fn new(kind: ProviderErrorKind, text: &str, secrets: &[&str]) -> Self {
        Self {
            kind,
            message: clean(text, secrets),
            retry_after: None,
        }
    }

    /// The same error with the wait the provider asked for.
    #[must_use]
    pub fn with_retry_after(mut self, wait: Duration) -> Self {
        self.retry_after = Some(wait);
        self
    }

    /// What went wrong.
    #[must_use]
    pub fn kind(&self) -> ProviderErrorKind {
        self.kind
    }

    /// The cleaned message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The wait the provider asked for before the next request.
    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// Whether the same request can succeed later.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        self.kind.is_retryable()
    }
}

fn clean(text: &str, secrets: &[&str]) -> String {
    // A credential read from a file often ends in a newline that the request did not carry.
    let mut secrets: Vec<&str> = secrets
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    // Longest first, so that a secret inside another one does not leave the rest of the longer one behind.
    secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
    let mut out = text.to_owned();
    for secret in secrets {
        out = out.replace(secret, REDACTED);
    }
    let out: String = redact(&out)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let out = out.trim();
    if out.chars().count() <= MAX_MESSAGE_CHARS {
        return out.to_owned();
    }
    let mut cut: String = out.chars().take(MAX_MESSAGE_CHARS - 1).collect();
    cut.push('…');
    cut
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn message(text: &str, secrets: &[&str]) -> String {
        ProviderError::new(ProviderErrorKind::Authentication, text, secrets)
            .message()
            .to_owned()
    }

    #[test]
    fn an_echoed_credential_is_removed() {
        let got = message("bad key k-12345 (k-12345)", &["k-12345"]);
        assert_eq!(got, format!("bad key {REDACTED} ({REDACTED})"));
    }

    #[test]
    fn a_credential_with_a_trailing_newline_is_removed() {
        assert!(!message("bad key k-12345", &["k-12345\n"]).contains("12345"));
    }

    #[test]
    fn a_secret_inside_a_longer_one_leaves_nothing_behind() {
        assert_eq!(message("abcdef", &["abc", "abcdef"]), REDACTED);
    }

    #[test]
    fn an_unknown_bearer_token_is_removed() {
        let got = message("Authorization: Bearer zyxwvut98765", &[]);
        assert!(!got.contains("zyxwvut98765"), "{got}");
    }

    #[test]
    fn a_credential_across_the_cut_leaves_no_part() {
        let text = format!("{}topsecretvalue", "x ".repeat(MAX_MESSAGE_CHARS / 2 - 4));
        let got = message(&text, &["topsecretvalue"]);
        assert!(!got.contains("tops"), "{got}");
    }

    #[test]
    fn a_long_message_is_cut_on_a_character() {
        let got = message(&"é".repeat(MAX_MESSAGE_CHARS + 1), &[]);
        assert_eq!(got.chars().count(), MAX_MESSAGE_CHARS);
        assert!(got.ends_with('…'));
    }

    #[test]
    fn control_characters_become_spaces() {
        assert_eq!(message("a\r\nb\u{1b}c\n", &[""]), "a  b c");
    }

    #[test]
    fn only_passing_failures_are_retryable() {
        use ProviderErrorKind as K;
        for kind in [K::Unavailable, K::RateLimited, K::Timeout] {
            assert!(kind.is_retryable(), "{kind:?}");
        }
        for kind in [
            K::Authentication,
            K::InvalidRequest,
            K::InvalidResponse,
            K::ResponseTooLarge,
            K::Unsupported,
        ] {
            assert!(!kind.is_retryable(), "{kind:?}");
        }
    }

    proptest! {
        #[test]
        fn no_message_holds_the_credential(
            before in ".{0,600}",
            secret in "[a-z0-9]{12,40}",
            after in ".{0,600}",
        ) {
            let got = message(&format!("{before}{secret}{after}"), &[&secret]);
            prop_assert!(!got.contains(&secret));
            prop_assert!(got.chars().count() <= MAX_MESSAGE_CHARS);
        }
    }
}
