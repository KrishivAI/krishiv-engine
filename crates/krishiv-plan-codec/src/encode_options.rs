// SPDX-License-Identifier: Apache-2.0
//! The wire form of read and write options: plain text and secret references
//! only (ADR 0038).

use krishiv_common::secret::{OptionValue, SecretUrl, SecretValue, UrlPart};

use crate::error::{CodecError, Result};
use crate::proto as pb;

/// One entry of an options map literal. Its entries are a call's options,
/// classified as a source's are: an inline secret or a URL with credentials
/// is refused (ADR 0038), and a literal cannot hold a secret reference.
pub(crate) fn map_entry(key: &str, value: &str) -> Result<pb::MapLiteralEntry> {
    match OptionValue::from_user(key, value) {
        OptionValue::Plain(value) => Ok(pb::MapLiteralEntry {
            key: key.to_owned(),
            value,
        }),
        OptionValue::Secret(_) => Err(CodecError::Unsupported(format!(
            "the option `{key}` is an inline secret (use a secret reference)"
        ))),
        OptionValue::Url(_) => Err(CodecError::Unsupported(format!(
            "the option `{key}` is a URL with credentials (use a secret reference)"
        ))),
    }
}

/// A URL with credentials in [`crate::identity`] bytes: its `Display` keeps the
/// location and redacts the credentials. Redaction hides everything up to the
/// last `@`, so in `s3://user:password@bucket/a@b` the bucket too; that URL is
/// refused, or another bucket would have the same bytes.
pub(crate) fn identity_url(key: &str, url: &SecretUrl) -> Result<pb::OptionValue> {
    for part in url.parts() {
        match part {
            // The parameters follow; a hidden value there holds no location.
            UrlPart::Text(text) if text.contains(['?', '#']) => break,
            UrlPart::Text(_) => {}
            UrlPart::Secret(secret) if secret.expose_secret().contains('/') => {
                return Err(CodecError::Unsupported(format!(
                    "the location in the option `{key}` cannot be told from its credentials: write \
                     `/` in the credentials as `%2F` and `@` in the path as `%40`, or give the \
                     credentials in their own options"
                )));
            }
            UrlPart::Secret(_) => {}
        }
    }
    option(key, &OptionValue::Plain(url.to_string()))
}

/// A plan carries plain text and `secret(scope, key)` references only.
pub(crate) fn option(key: &str, value: &OptionValue) -> Result<pb::OptionValue> {
    use pb::option_value::Kind;
    let kind = match value {
        OptionValue::Plain(s) => Kind::Plain(s.clone()),
        OptionValue::Secret(SecretValue::Reference { scope, key }) => Kind::Secret(pb::SecretRef {
            scope: scope.clone(),
            key: key.clone(),
        }),
        OptionValue::Secret(SecretValue::Inline(_)) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is an inline secret (use a secret reference)"
            )));
        }
        OptionValue::Url(_) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is a URL with credentials (use a secret reference)"
            )));
        }
    };
    Ok(pb::OptionValue { kind: Some(kind) })
}
