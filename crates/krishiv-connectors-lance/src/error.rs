// SPDX-License-Identifier: Apache-2.0
//! Lance errors as Krishiv errors.
//!
//! A Krishiv error raised inside a store (a refused path, a store failure, a cancelled query)
//! travels through Lance as the source of its error and comes back out unchanged. Otherwise the
//! first Lance error in the chain that has a class of its own decides: a missing table is Spark's
//! `PATH_NOT_FOUND`, a missing file `FAILED_READ_FILE.FILE_NOT_EXIST`, a missing version, tag or
//! branch `KRISHIV_TIME_TRAVEL_NOT_FOUND`, something Lance does not support
//! `UNSUPPORTED_FEATURE.TABLE_OPERATION`. Anything else is `INTERNAL_ERROR` with Lance's message
//! cut to [`MAX_MESSAGE_CHARS`] characters.

use std::error::Error as StdError;

use krishiv_common::error::{
    FailedReadFileFileNotExist, InternalError, KrishivError, KrishivTimeTravelNotFound,
    PathNotFound, UnsupportedFeatureTableOperation,
};
use lance_core::Error;

/// Characters of a Lance message kept in an error.
const MAX_MESSAGE_CHARS: usize = 2048;

/// The Krishiv error for `error`, raised while reading the table `table`.
pub(crate) fn from_lance(error: &Error, table: &str) -> KrishivError {
    if let Some(ours) = chain(error).find_map(|e| e.downcast_ref::<KrishivError>()) {
        return ours.clone();
    }
    chain(error)
        .filter_map(|e| e.downcast_ref::<Error>())
        .find_map(|e| classified(e, table))
        .unwrap_or_else(|| internal(&error.to_string()))
}

/// An `INTERNAL_ERROR` with `message`, cut.
pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: cut(message),
    }
    .into()
}

/// `error` and its sources, outermost first.
fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&e| {
        // An error several readers share has an `Arc` as its source, whose own source skips the
        // error in it.
        if let Some(Error::Shared { source }) = e.downcast_ref::<Error>() {
            return Some(source.as_ref() as &(dyn StdError + 'static));
        }
        // `io::Error::source` skips the error it wraps.
        match e
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            Some(inner) => Some(inner as &(dyn StdError + 'static)),
            None => e.source(),
        }
    })
}

/// The error of a Lance error that has a class of its own.
fn classified(error: &Error, table: &str) -> Option<KrishivError> {
    Some(match error {
        Error::DatasetNotFound { .. } => PathNotFound {
            path: table.to_owned(),
        }
        .into(),
        Error::NotFound { uri, .. } => FailedReadFileFileNotExist { path: uri.clone() }.into(),
        // A malformed name names nothing either.
        Error::VersionNotFound { message, .. }
        | Error::RefNotFound { message, .. }
        | Error::InvalidRef { message, .. } => KrishivTimeTravelNotFound {
            message: cut(message),
        }
        .into(),
        Error::NotSupported { source, .. } => UnsupportedFeatureTableOperation {
            table_name: table.to_owned(),
            operation: cut(&source.to_string()),
        }
        .into(),
        _ => return None,
    })
}

fn cut(message: &str) -> String {
    message.chars().take(MAX_MESSAGE_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::{ErrorClass, KrishivCatalogLimitExceeded};

    use super::*;

    fn class(e: &Error) -> ErrorClass {
        from_lance(e, "t").error_class()
    }

    fn ours() -> KrishivError {
        KrishivCatalogLimitExceeded {
            source: "s".to_owned(),
            limit: "l".to_owned(),
            value: "v".to_owned(),
            config: "c".to_owned(),
        }
        .into()
    }

    #[test]
    fn lance_errors_map_to_their_classes() {
        let missing = Error::dataset_not_found("p", Box::new(Error::not_found("p/_versions")));
        assert_eq!(class(&missing), ErrorClass::PathNotFound);
        assert_eq!(
            class(&Error::not_found("a.lance")),
            ErrorClass::FailedReadFileFileNotExist
        );
        let e = from_lance(&Error::not_supported("nested blobs"), "db.t");
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
        assert!(e.to_string().contains("nested blobs"), "{e}");
        let malformed = Error::InvalidRef {
            message: "../b2".into(),
        };
        assert_eq!(class(&malformed), ErrorClass::KrishivTimeTravelNotFound);
        assert_eq!(class(&Error::internal("boom")), ErrorClass::InternalError);
    }

    #[test]
    fn a_wrapped_lance_error_keeps_its_class() {
        let e = Error::io_source(Box::new(Error::not_found("a.lance")));
        assert_eq!(class(&e), ErrorClass::FailedReadFileFileNotExist);
    }

    #[test]
    fn a_shared_lance_error_keeps_its_class() {
        // As Lance's file reader returns it: inside an object_store error.
        let shared = Error::Shared {
            source: std::sync::Arc::new(Error::not_found("a.lance")),
        };
        let e = Error::from(object_store::Error::from(shared));
        assert_eq!(class(&e), ErrorClass::FailedReadFileFileNotExist);
    }

    #[test]
    fn a_krishiv_error_comes_back_through_lance_unchanged() {
        assert_eq!(from_lance(&Error::io_source(Box::new(ours())), "t"), ours());
        // As our stores return it: inside an object_store error.
        let store = object_store::Error::Generic {
            store: "krishiv",
            source: Box::new(ours()),
        };
        assert_eq!(from_lance(&Error::from(store), "t"), ours());
        let io = std::io::Error::other(ours());
        assert_eq!(from_lance(&Error::io_source(Box::new(io)), "t"), ours());
        // It wins over the class of the Lance error around it.
        let e = Error::dataset_not_found("p", Box::new(ours()));
        assert_eq!(from_lance(&e, "t"), ours());
    }

    #[test]
    fn an_internal_message_is_cut() {
        let e = from_lance(&Error::internal("x".repeat(5000)), "t");
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        assert!(e.message().chars().count() <= MAX_MESSAGE_CHARS + 64);
    }
}
