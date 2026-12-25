// SPDX-License-Identifier: Apache-2.0
//! The position of a replicated source in the commit that holds its rows
//! (design `0.4-postgres-cdc` §4a): an opaque text of the connector that reads
//! the source, and the name of the Iceberg tag that keeps the commit's snapshot
//! from expiring. They travel as write options, on the route of the
//! idempotency key; a table writes them only when it declares
//! [`TableCapabilities::stream_position`](super::TableCapabilities::stream_position).

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError};

/// The write option that carries the text of a [`StreamPosition`].
pub const STREAM_POSITION_OPTION: &str = "krishiv.write.position";

/// The write option that names the tag of a [`StreamPosition`].
pub const STREAM_POSITION_TAG_OPTION: &str = "krishiv.write.positionTag";

/// The key a table keeps the position under: in the snapshot summary on
/// Iceberg, in the commit info on Delta.
pub const STREAM_POSITION_PROPERTY: &str = "krishiv.position";

/// Where a replicated source stands once the rows of a commit are in the table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamPosition {
    text: String,
    tag: Option<String>,
}

impl StreamPosition {
    /// The position `text`, with the `tag` an Iceberg table moves to the
    /// commit's snapshot. A Delta table has no tags and ignores it.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an empty text or tag: the connector that reads the
    /// source writes both.
    pub fn new(text: impl Into<String>, tag: Option<String>) -> Result<Self, KrishivError> {
        let text = text.into();
        if text.is_empty() {
            return Err(malformed("it is empty"));
        }
        if tag.as_ref().is_some_and(String::is_empty) {
            return Err(malformed("its tag is empty"));
        }
        Ok(Self { text, tag })
    }

    /// The position in a write's `options`; `None` when they hold none.
    ///
    /// # Errors
    /// Those of [`Self::new`], and `INTERNAL_ERROR` for a tag without a
    /// position: a malformed position is never read as none.
    pub fn from_options(options: &BTreeMap<String, String>) -> Result<Option<Self>, KrishivError> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.clone())
        };
        let tag = get(STREAM_POSITION_TAG_OPTION);
        match get(STREAM_POSITION_OPTION) {
            Some(text) => Self::new(text, tag).map(Some),
            None if tag.is_some() => Err(malformed("there is a tag and no position")),
            None => Ok(None),
        }
    }

    /// The text the table keeps with the commit.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The Iceberg tag to move to the commit's snapshot.
    #[must_use]
    pub fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }
}

fn malformed(why: &str) -> KrishivError {
    InternalError {
        message: format!("a malformed stream position: {why}"),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(options: &[(&str, &str)]) -> Result<Option<StreamPosition>, KrishivError> {
        StreamPosition::from_options(
            &options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }

    #[test]
    fn a_position_is_read_from_the_options() {
        assert_eq!(read(&[("mergeSchema", "true")]).unwrap(), None);
        let bare = read(&[(STREAM_POSITION_OPTION, "{}")]).unwrap().unwrap();
        assert_eq!((bare.text(), bare.tag()), ("{}", None));
        // Option names match in any case, as Spark's do.
        let tagged = read(&[
            ("KRISHIV.write.position", "p"),
            ("krishiv.write.positiontag", "t"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!((tagged.text(), tagged.tag()), ("p", Some("t")));
    }

    #[test]
    fn a_malformed_position_is_never_read_as_none() {
        for options in [
            &[(STREAM_POSITION_OPTION, "")][..],
            &[(STREAM_POSITION_TAG_OPTION, "t")],
            &[
                (STREAM_POSITION_OPTION, "p"),
                (STREAM_POSITION_TAG_OPTION, ""),
            ],
        ] {
            let e = read(options).unwrap_err().to_string();
            assert!(e.contains("malformed stream position"), "{options:?}: {e}");
        }
    }
}
