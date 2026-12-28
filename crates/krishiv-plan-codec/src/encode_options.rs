// SPDX-License-Identifier: Apache-2.0
//! The wire form of read and write options: plain text and secret references
//! only (ADR 0038).

use krishiv_common::secret::OptionValue;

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
