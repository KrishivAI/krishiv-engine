// SPDX-License-Identifier: Apache-2.0
//! The wire form of read and write options: plain text and secret references
//! only (ADR 0038).

use krishiv_common::secret::{OptionValue, SecretValue};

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
