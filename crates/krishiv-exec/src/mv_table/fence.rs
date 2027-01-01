// SPDX-License-Identifier: Apache-2.0
//! The writer token of a sink's commit (ADR 0085): the token the platform gave this start, and
//! the start's generation, kept in the table's own state so that every commit compares them.
//!
//! The lineage check ([`super::SinkLineage`]) knows the runs of one query id. The token is
//! ordered and keyed by a scope instead, the pipeline's id when the platform gives one: a full
//! refresh makes a new query id, and the old query must still be refused. Generations count one
//! query's starts, so they are compared only within one query id, and only at equal tokens.
//!
//! Each format reads the stored pair at the version it commits onto, again on every retry:
//! - Delta: two `txn` actions, [`SinkFence::delta_token_app_id`] with the token as its version
//!   and [`SinkFence::delta_generation_app_id`] with the generation. A table with
//!   `delta.setTransactionRetentionDuration` forgets a `txn` that is older than that, and with
//!   it the token, as it forgets the epoch mark: there the check holds only for a sink that
//!   commits more often.
//! - Iceberg: one table property, [`SinkFence::property`], holding [`SinkFence::to_text`]. It
//!   names only the last query id that committed; an earlier one's generation is not kept.
//!
//! [`SINK_FENCE`] in the commit's own metadata repeats the text with its scope
//! ([`SinkFence::to_tag`]). The check inside a commit never reads it. The sink's drivers do, before
//! they answer that an epoch has landed, so that a replaced run is told to stop there
//! ([`SinkFence::admit_tag`]).

use krishiv_common::error::{
    KrishivError, KrishivSinkWriterFencedLowerToken, KrishivSinkWriterFencedReplaced,
    KrishivSinkWriterFencedTokenRequired, KrishivSinkWriterFencedUnreadable,
};

use super::SinkMark;
use crate::Result;
use crate::error::internal;

/// The commit metadata key (Iceberg snapshot summary, Delta `commitInfo.tags`) holding
/// [`SinkFence::to_tag`], and the prefix of the Iceberg table property, which holds
/// [`SinkFence::to_text`].
pub const SINK_FENCE: &str = "krishiv.writer-token";

const TEXT_VERSION: &str = "v1:";
const NO_TOKEN: &str = "-";
const MAX_SCOPE: usize = 128;

/// The writer token and generation one start commits a sink with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkFence {
    mark: SinkMark,
    scope: String,
    token: Option<u64>,
    generation: u64,
}

/// What a table's state holds for a sink's scope: the highest token seen, and the generation of
/// the committing query id, if the table knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StoredFence {
    /// The highest writer token; `None` when no commit had one.
    pub token: Option<u64>,
    /// The highest generation of the committing query id.
    pub generation: Option<u64>,
}

impl SinkFence {
    /// The fence of `mark`'s commits. `scope` (`krishiv.stream.writerScope`) is `None` for the
    /// query's own id; it holds only `[A-Za-z0-9_-]`, 1 to 128 characters.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for another scope, which the reader of the config key refuses with an
    /// error the user can act on, and for a token or a generation above `i64::MAX`, which a
    /// Delta `txn` cannot hold.
    pub fn new(
        mark: SinkMark,
        scope: Option<&str>,
        token: Option<u64>,
        generation: u64,
    ) -> Result<Self> {
        let scope = scope.map_or_else(|| mark.query_id().to_owned(), str::to_owned);
        if !Self::is_scope(&scope) {
            return Err(internal(format!(
                "the writer scope of a sink is not valid: {scope:?}"
            )));
        }
        for number in token.into_iter().chain([generation]) {
            delta_version(number)?;
        }
        Ok(Self {
            mark,
            scope,
            token,
            generation,
        })
    }

    /// Whether `scope` can be the scope of a fence: 1 to 128 of `[A-Za-z0-9_-]`.
    #[must_use]
    pub fn is_scope(scope: &str) -> bool {
        (1..=MAX_SCOPE).contains(&scope.len())
            && scope
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }

    /// The scope the token is compared in.
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }

    /// The writer token of this start.
    #[must_use]
    pub fn token(&self) -> Option<u64> {
        self.token
    }

    /// The generation of this start.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The text form, `v1:<token or ->/<query id>/<generation>`. On-disk format.
    #[must_use]
    pub fn to_text(&self) -> String {
        fence_text(self.token, self.mark.query_id(), self.generation)
    }

    /// The text form with its scope, `v1:<scope>/<token or ->/<query id>/<generation>`: the
    /// value of [`SINK_FENCE`] in a commit's metadata. On-disk format.
    #[must_use]
    pub fn to_tag(&self) -> String {
        let text = self.to_text();
        let rest = text.strip_prefix(TEXT_VERSION).unwrap_or(&text);
        format!("{TEXT_VERSION}{}/{rest}", self.scope)
    }

    /// The Iceberg table property that holds [`Self::to_text`].
    #[must_use]
    pub fn property(&self) -> String {
        format!("{SINK_FENCE}.{}.{}", self.scope, self.mark.sink_id())
    }

    /// The Delta `txn` app id whose version is the token. Its third segment keeps it from
    /// reading as a mark.
    #[must_use]
    pub fn delta_token_app_id(&self) -> String {
        format!("{}/{}/token", self.scope, self.mark.sink_id())
    }

    /// The Delta `txn` app id whose version is the generation.
    #[must_use]
    pub fn delta_generation_app_id(&self) -> String {
        format!("{}/generation", self.mark.delta_app_id())
    }

    /// The `txn` actions of a Delta commit: app id and version. A start without a token leaves
    /// the token's out.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a number above `i64::MAX`, which [`Self::new`] refuses.
    pub fn delta_txns(&self) -> Result<Vec<(String, i64)>> {
        let mut txns = Vec::with_capacity(2);
        if let Some(token) = self.token {
            txns.push((self.delta_token_app_id(), delta_version(token)?));
        }
        txns.push((
            self.delta_generation_app_id(),
            delta_version(self.generation)?,
        ));
        Ok(txns)
    }

    /// Admits the commit onto a table that holds `stored`: the pair (token, generation) must
    /// not be below the stored one, no token being below every token.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_FENCED`, permanent: a retry meets the same record or a higher one.
    pub fn admit(&self, table: &str, stored: StoredFence) -> Result<()> {
        let (table, sink, scope) = (table.to_owned(), self.mark.to_string(), self.scope.clone());
        match (self.token, stored.token) {
            (None, Some(max)) => Err(KrishivError::from(KrishivSinkWriterFencedTokenRequired {
                table,
                sink,
                scope,
                max_token: max.to_string(),
            })),
            (Some(token), Some(max)) if token < max => {
                Err(KrishivError::from(KrishivSinkWriterFencedLowerToken {
                    table,
                    sink,
                    scope,
                    token: token.to_string(),
                    max_token: max.to_string(),
                }))
            }
            (own, seen) if own == seen && stored.generation > Some(self.generation) => {
                Err(KrishivError::from(KrishivSinkWriterFencedReplaced {
                    table,
                    sink,
                    scope,
                    generation: self.generation.to_string(),
                    max_generation: stored.generation.unwrap_or_default().to_string(),
                }))
            }
            _ => Ok(()),
        }
    }

    /// [`Self::admit`] with the stored text of [`Self::property`]; `None` for a table without
    /// the property.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_FENCED`, also for a text this version cannot read.
    pub fn admit_text(&self, table: &str, stored: Option<&str>) -> Result<()> {
        let Some(text) = stored else {
            return Ok(());
        };
        let Some((token, query_id, generation)) = parse(text) else {
            return Err(self.unreadable(table, text));
        };
        let generation = (query_id == self.mark.query_id()).then_some(generation);
        self.admit(table, StoredFence { token, generation })
    }

    /// [`Self::admit`] with the tag of a commit ([`Self::to_tag`]); `None` for a commit without
    /// one. Tokens are ordered within one scope, so the tag of another scope admits.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_FENCED`, also for a tag this version cannot read.
    pub fn admit_tag(&self, table: &str, stored: Option<&str>) -> Result<()> {
        let Some(tag) = stored else {
            return Ok(());
        };
        let Some((scope, text)) = parse_tag(tag) else {
            return Err(self.unreadable(table, tag));
        };
        if scope != self.scope {
            return Ok(());
        }
        self.admit_text(table, Some(&text))
    }

    /// The refusal of a stored record that cannot be read: it may be a higher one.
    #[must_use]
    pub fn unreadable(&self, table: &str, stored: &str) -> KrishivError {
        KrishivSinkWriterFencedUnreadable {
            table: table.to_owned(),
            sink: self.mark.to_string(),
            scope: self.scope.clone(),
            stored: stored.to_owned(),
        }
        .into()
    }
}

fn delta_version(number: u64) -> Result<i64> {
    i64::try_from(number)
        .map_err(|_| internal(format!("a sink's writer token or generation is {number}")))
}

fn fence_text(token: Option<u64>, query_id: &str, generation: u64) -> String {
    let token = token.map_or_else(|| NO_TOKEN.to_owned(), |t| t.to_string());
    format!("{TEXT_VERSION}{token}/{query_id}/{generation}")
}

/// Token, query id and generation of a text form; `None` for any other text, a newer version's
/// included. One spelling per value: no sign, no leading zero.
fn parse(text: &str) -> Option<(Option<u64>, &str, u64)> {
    let mut parts = text.strip_prefix(TEXT_VERSION)?.split('/');
    let (token, query_id, generation) = (parts.next()?, parts.next()?, parts.next()?);
    let token = match token {
        NO_TOKEN => None,
        number => Some(number.parse().ok()?),
    };
    let generation = generation.parse().ok()?;
    (fence_text(token, query_id, generation) == text).then_some((token, query_id, generation))
}

/// The scope and the text form of a tag; `None` for any other text.
fn parse_tag(tag: &str) -> Option<(&str, String)> {
    let (scope, rest) = tag.strip_prefix(TEXT_VERSION)?.split_once('/')?;
    let text = format!("{TEXT_VERSION}{rest}");
    (SinkFence::is_scope(scope) && parse(&text).is_some()).then_some((scope, text))
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    const QUERY: &str = "7d0a0f0e-3c1b-4a57-9b0e-2f5b8f3f6a01";
    const OTHER: &str = "7d0a0f0e-3c1b-4a57-9b0e-2f5b8f3f6a02";

    fn fence(query: &str, token: Option<u64>, generation: u64) -> SinkFence {
        let mark = SinkMark::new(query, "s0").expect("a mark");
        SinkFence::new(mark, Some("pipe-1"), token, generation).expect("a fence")
    }

    /// The class a commit is refused with, `None` when it is admitted.
    fn refused(own: &SinkFence, stored: &SinkFence) -> Option<ErrorClass> {
        let err = own.admit_text("t", Some(&stored.to_text())).err()?;
        Some(err.error_class())
    }

    #[test]
    fn tokens_are_ordered_before_generations() {
        let own = fence(QUERY, Some(5), 3);
        let cases = [
            // The same start, an earlier one, a later one.
            (fence(QUERY, Some(5), 3), None),
            (fence(QUERY, Some(5), 2), None),
            (
                fence(QUERY, Some(5), 4),
                Some(ErrorClass::KrishivSinkWriterFencedReplaced),
            ),
            // The token decides before the generation.
            (fence(QUERY, Some(4), 9), None),
            (
                fence(QUERY, Some(6), 1),
                Some(ErrorClass::KrishivSinkWriterFencedLowerToken),
            ),
            (fence(QUERY, None, 9), None),
            // Another query id of the scope: tokens only.
            (fence(OTHER, Some(5), 9), None),
            (
                fence(OTHER, Some(6), 1),
                Some(ErrorClass::KrishivSinkWriterFencedLowerToken),
            ),
        ];
        for (stored, expected) in cases {
            assert_eq!(refused(&own, &stored), expected, "{stored:?}");
        }
    }

    #[test]
    fn a_start_without_a_token_needs_one_once_the_table_has_one() {
        let own = fence(QUERY, None, 3);
        assert_eq!(refused(&own, &fence(QUERY, None, 3)), None);
        assert_eq!(
            refused(&own, &fence(QUERY, None, 4)),
            Some(ErrorClass::KrishivSinkWriterFencedReplaced)
        );
        assert_eq!(
            refused(&own, &fence(OTHER, Some(1), 1)),
            Some(ErrorClass::KrishivSinkWriterFencedTokenRequired)
        );
        own.admit_text("t", None).expect("a table without a record");
    }

    #[test]
    fn an_unreadable_record_is_refused() {
        let own = fence(QUERY, Some(5), 3);
        for text in [
            "",
            "v2:1/q/1",
            "v1:05/q/1",
            "v1:+5/q/1",
            "v1:5/q",
            "v1:5/q/1/2",
            "v1:x/q/1",
        ] {
            let err = own.admit_text("t", Some(text)).expect_err(text);
            assert_eq!(
                err.error_class(),
                ErrorClass::KrishivSinkWriterFencedUnreadable,
                "{text}"
            );
        }
    }

    #[test]
    fn a_tag_counts_only_in_its_scope() {
        let own = fence(QUERY, Some(5), 3);
        let of = |scope: &str| {
            let mark = SinkMark::new(QUERY, "s0").expect("a mark");
            SinkFence::new(mark, Some(scope), Some(6), 1).expect("a fence")
        };
        let class = |tag: &str| own.admit_tag("t", Some(tag)).err().map(|e| e.error_class());
        assert_eq!(
            class(&of("pipe-1").to_tag()),
            Some(ErrorClass::KrishivSinkWriterFencedLowerToken)
        );
        assert_eq!(class(&of("pipe-2").to_tag()), None);
        assert_eq!(class(&own.to_tag()), None);
        own.admit_tag("t", None).expect("a commit without a tag");
        // The form without a scope, a scope that is none, another version, a bad number.
        for tag in [
            own.to_text().as_str(),
            "v1:a.b/5/q/1",
            "v2:pipe-2/5/q/1",
            "v1:pipe-2/05/q/1",
            "",
        ] {
            assert_eq!(
                class(tag),
                Some(ErrorClass::KrishivSinkWriterFencedUnreadable),
                "{tag}"
            );
        }
    }

    #[test]
    fn stored_forms_are_fixed_and_no_marks() {
        let own = fence(QUERY, Some(5), 3);
        assert_eq!(own.to_tag(), format!("v1:pipe-1/5/{QUERY}/3"));
        assert_eq!(own.to_text(), format!("v1:5/{QUERY}/3"));
        assert_eq!(fence(QUERY, None, 3).to_text(), format!("v1:-/{QUERY}/3"));
        assert_eq!(own.property(), "krishiv.writer-token.pipe-1.s0");
        let txns = own.delta_txns().expect("txns");
        assert_eq!(
            txns,
            [
                ("pipe-1/s0/token".to_owned(), 5),
                (format!("{QUERY}/s0/generation"), 3)
            ]
        );
        assert_eq!(fence(QUERY, None, 3).delta_txns().expect("txns").len(), 1);
        // A scope that is the query's own id gives no mark either.
        let mark = SinkMark::new(QUERY, "s0").expect("a mark");
        let own = SinkFence::new(mark, None, Some(5), 3).expect("a fence");
        assert_eq!(own.scope(), QUERY);
        for (app_id, _) in own.delta_txns().expect("txns") {
            assert_eq!(SinkMark::from_delta_app_id(&app_id), None, "{app_id}");
        }
    }

    #[test]
    fn scopes_and_numbers_are_checked() {
        let new = |scope: &str, token| {
            let mark = SinkMark::new(QUERY, "s0").expect("a mark");
            SinkFence::new(mark, Some(scope), token, 1)
        };
        new(&"a".repeat(128), Some(1)).expect("the longest scope");
        for scope in ["", "a/b", "a.b", "a b", &"a".repeat(129)] {
            new(scope, Some(1)).expect_err(scope);
        }
        new("a", Some(u64::MAX)).expect_err("more than a txn version holds");
    }
}
