// SPDX-License-Identifier: Apache-2.0
//! Short constructors for the errors of this crate, all [`FormatError`]s.

use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_io::FormatError;

/// Longest name from a file repeated in an error.
const MAX_NAME: usize = 64;
/// Longest message of another library repeated in an error.
#[cfg(feature = "hdf5")]
const MAX_MESSAGE: usize = 512;

/// The metadata of a store or file cannot be decoded.
pub(crate) fn bad_metadata(reason: impl Into<String>) -> FormatError {
    FormatError::CorruptFooter(reason.into())
}

/// A chunk or shard cannot be decoded.
pub(crate) fn bad_chunk(reason: impl Into<String>) -> FormatError {
    FormatError::Corrupt(reason.into())
}

/// The chunk decodes to more than the caller allows.
pub(crate) fn too_large(codec: &str, limit: usize) -> FormatError {
    FormatError::ChunkTooLarge {
        codec: codec.to_owned(),
        limit,
    }
}

/// The store uses something this reader does not support.
pub(crate) fn unsupported(feature: impl Into<String>) -> FormatError {
    FormatError::Other(
        KrishivUnsupportedFeature {
            feature: feature.into(),
        }
        .into(),
    )
}

/// `name`, which comes from a file, made safe to print: cut to 64 characters,
/// without control characters.
pub(crate) fn printable(name: &str) -> String {
    cut(name, MAX_NAME)
}

/// A message that may repeat bytes of a file, made safe to print.
#[cfg(feature = "hdf5")]
pub(crate) fn clean(message: &str) -> String {
    cut(message, MAX_MESSAGE)
}

fn cut(text: &str, max: usize) -> String {
    text.chars()
        .take(max)
        .map(|c| if c.is_control() { '?' } else { c })
        .collect()
}
