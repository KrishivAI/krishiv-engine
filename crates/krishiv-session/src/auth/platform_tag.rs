// SPDX-License-Identifier: Apache-2.0
//! The platform tag of a request (ADR 0075 part C): which space of the platform a statement is
//! booked under.
//!
//! ```text
//! x-krishiv-platform-tag: space_id=<id>       (<id> URL-encoded)
//! ```
//!
//! A service principal that acts for an end user may say so, when its
//! `krishiv.auth.principals.<name>.platformTags` lists the key. The tag is kept apart from the
//! session's and the request's own tags all the way to the usage record, so a user cannot write
//! one. A signed act-as assertion may carry it as the claim `space_id`, which then wins.
//!
//! [`PlatformTagRequest::from_headers`] reads the header; whether the caller may set the tag is
//! part of the one impersonation decision ([`super::ServerAuth::impersonate`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;

use super::impersonation::{Denial, is_name};
use super::{Authenticated, Surface};

/// The request header (HTTP) and metadata key (gRPC) of the platform tag.
pub const PLATFORM_TAG_HEADER: &str = "x-krishiv-platform-tag";

/// The one key there is: the platform's space.
const SPACE_ID: &str = "space_id";

/// Session tags, request tags and client settings may not start with this: the names are the
/// platform's.
const RESERVED_PREFIX: &str = "krishiv.platform.";

/// The platform tags a statement is booked under; empty for "not tagged".
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct PlatformTags {
    space_id: Option<Arc<str>>,
}

impl PlatformTags {
    /// Whether a later request of the operation or ticket started under these tags may carry
    /// `asked`: none, or the same. A request without a tag is accepted because the operation or
    /// ticket belongs to its caller already, and what it uses stays booked under these tags.
    #[must_use]
    pub fn admits(&self, asked: &Self) -> bool {
        asked.is_empty() || asked == self
    }

    /// The tag `space_id` = `id`; `None` when `id` is empty, longer than 256 bytes, padded with
    /// spaces, or holds a control or an invisible format character.
    #[must_use]
    pub fn space(id: &str) -> Option<Self> {
        (is_name(id) && id.trim() == id).then(|| Self {
            space_id: Some(Arc::from(id)),
        })
    }

    /// Whether there is no tag.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.space_id.is_none()
    }

    /// The tags as key and value.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.space_id.iter().map(|v| (SPACE_ID, &**v))
    }

    /// The tags as a map, the form of the usage record and of `system.queries`.
    #[must_use]
    pub fn to_map(&self) -> BTreeMap<String, String> {
        self.iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    }
}

/// What a request asked for as its platform tag.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlatformTagRequest {
    /// Nothing.
    #[default]
    None,
    /// A header or claim that is not one well-formed tag.
    Malformed,
    /// This tag, not checked against the caller's rights yet.
    Tag(PlatformTags),
}

impl PlatformTagRequest {
    /// The request of the values of the header [`PLATFORM_TAG_HEADER`]: none is
    /// [`Self::None`]; more than one, or one that is not `space_id=<URL-encoded id>`, is
    /// [`Self::Malformed`].
    ///
    /// ```
    /// use krishiv_session::auth::{PlatformTagRequest, PlatformTags};
    /// let read = |v: &'static [u8]| PlatformTagRequest::from_headers([v]);
    /// let sales = PlatformTags::space("sales eu").map(PlatformTagRequest::Tag);
    /// assert_eq!(Some(read(b"space_id=sales%20eu")), sales);
    /// assert_eq!(read(b"org_id=7"), PlatformTagRequest::Malformed);
    /// ```
    pub fn from_headers<'a>(values: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let mut values = values.into_iter();
        match (values.next(), values.next()) {
            (None, _) => Self::None,
            (Some(one), None) => parse(one).map_or(Self::Malformed, Self::Tag),
            (Some(_), Some(_)) => Self::Malformed,
        }
    }

    /// The request of an assertion's claim `space_id`, when it is there.
    #[cfg(feature = "oidc")]
    pub(super) fn from_claim(claim: Option<&serde_json::Value>) -> Self {
        match claim {
            None => Self::None,
            Some(v) => v
                .as_str()
                .and_then(PlatformTags::space)
                .map_or(Self::Malformed, Self::Tag),
        }
    }

    /// Whether the request asked for a tag, well formed or not.
    #[must_use]
    pub fn is_some(&self) -> bool {
        *self != Self::None
    }

    /// The key for the audit record: only a key this server knows, never the caller's text.
    #[must_use]
    pub fn audit_key(&self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Malformed => Some("unknown"),
            Self::Tag(tags) => tags.iter().map(|(k, _)| k).next(),
        }
    }
}

/// `space_id=<URL-encoded id>`.
fn parse(raw: &[u8]) -> Option<PlatformTags> {
    let (key, value) = std::str::from_utf8(raw).ok()?.split_once('=')?;
    if key != SPACE_ID {
        return None;
    }
    PlatformTags::space(&percent_decoded(value)?)
}

/// `value` with its `%XX` escapes decoded. Only what `encodeURIComponent` leaves as it is may
/// stand unescaped, so a comma (two headers folded into one), a space and any non-ASCII byte are
/// refused.
fn percent_decoded(value: &str) -> Option<String> {
    let hex = |b: Option<u8>| b.and_then(|b| char::from(b).to_digit(16));
    let mut out = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let high = hex(bytes.next())?;
            let low = hex(bytes.next())?;
            out.push(u8::try_from(high * 16 + low).ok()?);
        } else if b.is_ascii_alphanumeric() || b"-._~!*'()".contains(&b) {
            out.push(b);
        } else {
            return None;
        }
    }
    String::from_utf8(out).ok()
}

/// The keys of a `krishiv.auth.principals.<name>.platformTags` list; `Err` holds the first
/// entry that is not a known key.
pub(super) fn parse_keys(raw: &str) -> Result<Vec<String>, String> {
    let mut keys: Vec<String> = Vec::new();
    for key in raw.split(',').map(str::trim).filter(|k| !k.is_empty()) {
        if key != SPACE_ID {
            return Err(key.to_owned());
        }
        if !keys.iter().any(|k| k == key) {
            keys.push(key.to_owned());
        }
    }
    Ok(keys)
}

/// The refusal of a request that names another platform tag than the operation or ticket it
/// continues was started under ([`PlatformTags::admits`]), with its audit record: the caller, the
/// surface and the key, never the value. It is recorded only; the count of refused impersonations
/// stays with the act-as decision, which this caller passed.
#[must_use]
pub fn refuse_other_tag(caller: &Authenticated, surface: Surface) -> KrishivError {
    let principal = &caller.principal;
    let by = principal.delegated_by.as_deref();
    tracing::warn!(
        target: "krishiv::audit",
        listener = surface.as_str(),
        caller = by.unwrap_or(&principal.name),
        end_user = by.map(|_| principal.name.as_str()),
        decision = "denied",
        reason_code = Denial::MetadataMismatch.as_str(),
        platform_tag_key = "space_id",
        "impersonation"
    );
    Denial::MetadataMismatch.error()
}

/// Whether `name` (a tag or a setting) is under the platform's reserved prefix, whatever its
/// case and the spaces around it.
#[must_use]
pub fn is_platform_reserved(name: &str) -> bool {
    name.trim()
        .get(..RESERVED_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(RESERVED_PREFIX))
}

#[cfg(test)]
#[path = "platform_tag_tests.rs"]
mod tests;
