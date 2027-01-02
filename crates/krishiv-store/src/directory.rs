// SPDX-License-Identifier: Apache-2.0
//! What a store adapter says when the object asked for is a directory.

use std::fmt;

/// The path names a directory. A store with real directories wraps it in
/// `object_store::Error::NotFound` (as the source): a directory is not an object, and a caller
/// that asks whether it exists can tell it from a missing path without listing its parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsDirectory;

impl fmt::Display for IsDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("is a directory")
    }
}

impl std::error::Error for IsDirectory {}
