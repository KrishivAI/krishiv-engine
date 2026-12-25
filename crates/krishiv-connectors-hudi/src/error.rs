// SPDX-License-Identifier: Apache-2.0
//! Library errors as Krishiv errors.
//!
//! A Krishiv error raised inside the store (a refused path, a failed request, a cancelled query) travels
//! through the library as the source of its error and comes back out unchanged. Something the library does
//! not support is `UNSUPPORTED_FEATURE.TABLE_OPERATION`, a missing file `FAILED_READ_FILE.FILE_NOT_EXIST`,
//! and anything else `INTERNAL_ERROR` with the library's message cut to [`MAX_MESSAGE_CHARS`] characters.

use std::error::Error as StdError;

use hudi_core::error::CoreError;
use krishiv_common::error::{
    FailedReadFileFileNotExist, InternalError, KrishivError, KrishivUnsupportedFeature,
    UnsupportedFeatureTableOperation,
};

/// Characters of a library message kept in an error.
const MAX_MESSAGE_CHARS: usize = 2048;

/// The Krishiv error for `error`, raised while reading the table `table`.
pub(crate) fn from_hudi(error: &CoreError, table: &str) -> KrishivError {
    if let Some(ours) = chain(error).find_map(|e| e.downcast_ref::<KrishivError>()) {
        return ours.clone();
    }
    // An invalid value is a read the timeline cannot answer: an instant that was cleaned, for one.
    if let CoreError::Unsupported(what) | CoreError::InvalidValue(what) = error {
        return refused(table, what);
    }
    for e in chain(error) {
        if let Some(object_store::Error::NotFound { path, .. }) = e.downcast_ref() {
            return FailedReadFileFileNotExist { path: path.clone() }.into();
        }
    }
    internal(error.to_string())
}

/// An operation on the table `table` that is not supported.
pub(crate) fn refused(table: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table.to_owned(),
        operation: cut(operation),
    }
    .into()
}

pub(crate) fn unsupported(feature: impl Into<String>) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}

/// An `INTERNAL_ERROR` with `message`, cut.
pub(crate) fn internal(message: impl AsRef<str>) -> KrishivError {
    InternalError {
        message: cut(message.as_ref()),
    }
    .into()
}

/// `error` and its sources, outermost first.
fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&e| {
        // `io::Error::source` skips the error it wraps, and a transparent error is skipped by its source.
        if let Some(inner) = e.downcast_ref::<std::io::Error>().and_then(|e| e.get_ref()) {
            return Some(inner as &(dyn StdError + 'static));
        }
        if let Some(CoreError::Storage(inner)) = e.downcast_ref() {
            return Some(inner);
        }
        if let Some(CoreError::ReadLogFileError(inner)) = e.downcast_ref() {
            return Some(inner);
        }
        if let Some(hudi_core::storage::error::StorageError::ObjectStoreError(inner)) =
            e.downcast_ref()
        {
            return Some(inner);
        }
        e.source()
    })
}

fn cut(message: &str) -> String {
    message.chars().take(MAX_MESSAGE_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use hudi_core::storage::error::StorageError;
    use krishiv_common::error::ErrorClass;

    use super::*;

    #[test]
    fn a_krishiv_error_comes_back_through_the_library_unchanged() {
        let ours = refused("t", "x");
        let store = object_store::Error::Generic {
            store: "krishiv",
            source: Box::new(ours.clone()),
        };
        let e = CoreError::Storage(StorageError::ObjectStoreError(store));
        assert_eq!(from_hudi(&e, "t"), ours);
        let io = CoreError::ReadLogFileError(std::io::Error::other(ours.clone()));
        assert_eq!(from_hudi(&io, "t"), ours);
    }

    #[test]
    fn library_errors_map_to_their_classes() {
        let missing = object_store::Error::NotFound {
            path: "t/a.parquet".into(),
            source: "gone".into(),
        };
        let e = CoreError::Storage(StorageError::ObjectStoreError(missing));
        assert_eq!(
            from_hudi(&e, "t").error_class(),
            ErrorClass::FailedReadFileFileNotExist
        );
        let e = from_hudi(&CoreError::Unsupported("nested keys".into()), "db.t");
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
        assert!(e.to_string().contains("nested keys"), "{e}");
        let e = from_hudi(&CoreError::Schema("x".repeat(5000)), "t");
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        assert!(e.message().chars().count() <= MAX_MESSAGE_CHARS + 64);
    }
}
