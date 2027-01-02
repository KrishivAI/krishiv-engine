// SPDX-License-Identifier: Apache-2.0
//! Errors of the Paimon library as Krishiv errors, with a Spark error class.

use std::error::Error as StdError;

use krishiv_common::error::KrishivError;
use krishiv_common::error::{
    InternalError, KrishivTimeTravelNotFound, PathNotFound, UnsupportedFeatureTableOperation,
};

/// The longest message of the library that is passed on, in characters.
const MAX_MESSAGE_CHARS: usize = 2048;

/// `error`, met while working on the table shown to the user as `table`. An error of our own store below it
/// (a refused folder, missing rights, a cancelled query) comes out as it went in.
pub(crate) fn from_paimon(error: &paimon::Error, table: &str) -> KrishivError {
    if let Some(ours) = chain(error).find_map(|e| e.downcast_ref::<KrishivError>()) {
        return ours.clone();
    }
    match error {
        // The pinned library reports a branch, tag or time that finds nothing as invalid data.
        paimon::Error::DataInvalid { message, .. } if finds_nothing(message) => {
            KrishivTimeTravelNotFound {
                message: cut(&format!("{table}: {message}")),
            }
            .into()
        }
        paimon::Error::SnapshotNotExist { .. }
        | paimon::Error::TagNotExist { .. }
        | paimon::Error::BranchNotExist { .. } => KrishivTimeTravelNotFound {
            message: cut(&format!("{table}: {error}")),
        }
        .into(),
        paimon::Error::TableNotExist { .. } => PathNotFound {
            path: table.to_owned(),
        }
        .into(),
        paimon::Error::Unsupported { .. } | paimon::Error::IoUnsupported { .. } => {
            unsupported(table, &cut(&error.to_string()))
        }
        _ => internal(&error.to_string()),
    }
}

/// Whether `message` says that a branch or a time travel selector found no snapshot.
fn finds_nothing(message: &str) -> bool {
    (message.starts_with("Branch '") && message.ends_with("does not exist."))
        || (message.starts_with("Tag '") && message.ends_with("doesn't exist."))
        || message.starts_with("No snapshot found with timestamp")
        || message.starts_with("There is currently no snapshot later than or equal to watermark")
}

/// `operation` on `table` is not supported.
pub(crate) fn unsupported(table: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: cut(&format!("Paimon: {message}")),
    }
    .into()
}

fn cut(message: &str) -> String {
    match message.char_indices().nth(MAX_MESSAGE_CHARS) {
        Some((end, _)) => format!("{}...", message.get(..end).unwrap_or_default()),
        None => message.to_owned(),
    }
}

/// `error` and what caused it. An `io::Error` and the library's `UnexpectedError` hide the error they wrap from
/// `source`, so they are opened here.
fn chain<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |&current| {
        if let Some(inner) = current
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            return Some(inner);
        }
        if let Some(paimon::Error::UnexpectedError {
            source: Some(inner),
            ..
        }) = current.downcast_ref::<paimon::Error>()
        {
            return Some(inner.as_ref());
        }
        current.source()
    })
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::{ErrorClass, KrishivCatalogLimitExceeded};

    use super::*;

    #[test]
    fn an_error_of_ours_comes_out_as_it_went_in() {
        let ours: KrishivError = KrishivCatalogLimitExceeded {
            source: "s".into(),
            limit: "l".into(),
            value: "1".into(),
            config: "c".into(),
        }
        .into();
        let class = ours.error_class();
        let wrapped = paimon::Error::UnexpectedError {
            message: "reading".into(),
            source: Some(Box::new(std::io::Error::other(ours))),
        };
        assert_eq!(from_paimon(&wrapped, "t").error_class(), class);
    }

    #[test]
    fn missing_versions_and_tables_have_their_class() {
        let class = |e: paimon::Error| from_paimon(&e, "file:/t").error_class();
        assert_eq!(
            class(paimon::Error::SnapshotNotExist { snapshot_id: 9 }),
            ErrorClass::KrishivTimeTravelNotFound
        );
        assert_eq!(
            class(paimon::Error::TagNotExist {
                tag_name: "x".into()
            }),
            ErrorClass::KrishivTimeTravelNotFound
        );
        assert_eq!(
            class(paimon::Error::TableNotExist {
                full_name: "d.t".into()
            }),
            ErrorClass::PathNotFound
        );
        assert_eq!(
            class(paimon::Error::Unsupported {
                message: "x".into()
            }),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    }

    #[test]
    fn a_long_message_is_cut_between_characters() {
        let text = "é".repeat(MAX_MESSAGE_CHARS + 5);
        let shown = cut(&text);
        assert_eq!(shown.chars().count(), MAX_MESSAGE_CHARS + 3);
        assert_eq!(cut("short"), "short");
    }
}
