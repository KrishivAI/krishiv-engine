// SPDX-License-Identifier: Apache-2.0
//! The writer a pipeline run is started for (ADR 0085): a token, the pipeline it is valid for and the id of the start.

use std::sync::{Arc, OnceLock};

use krishiv_common::config::{PIPELINES_REQUEST_ID, STREAM_WRITER_SCOPE, STREAM_WRITER_TOKEN};
use krishiv_common::error::{
    KrishivError, KrishivPipelineWriterInvalidIncomplete,
    KrishivPipelineWriterInvalidScopeMismatch, KrishivPipelineWriterInvalidScopeNotUsable,
    KrishivPipelineWriterInvalidTokenTooLarge,
};
use serde::{Deserialize, Serialize};

use crate::Session;

/// The writer a pipeline run is started for.
///
/// A control plane that may start the same pipeline from more than one place gives each start a token. The request id
/// makes a start repeatable: the same request gets the same run.
///
/// The token holds where a streaming query runs: its checkpoint refuses a lower token, and a higher one stops an older
/// query. The refreshes of a pipeline run do not check it, so such a run is not enforced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Parts")]
#[non_exhaustive]
pub struct RunWriter {
    /// The writer token, from 1 to `i64::MAX`, as the setting takes it.
    pub token: u64,
    /// What the token is valid for: the pipeline's id. The first start of a pipeline chooses it, as a UUID.
    pub scope: String,
    /// The id of this start, chosen by the caller.
    pub request_id: String,
}

/// When a start was first sent, kept by a caller that may send it again: clones share it.
///
/// The catalog remembers a limited number of request ids. With this it can tell that a start comes so late that its id
/// may be forgotten, and refuse it, where it would else run a second time.
#[derive(Debug, Clone, Default)]
pub struct FirstSent(Arc<OnceLock<u64>>);

impl FirstSent {
    /// How many request ids the pipeline had dropped before this one could be among them, noted at the first send, which
    /// is this one if none was before.
    pub(super) fn at(&self, dropped: u64) -> u64 {
        *self.0.get_or_init(|| dropped)
    }
}

/// The highest writer token: the settings, the checkpoint log's readers and the admin API hold it in an `i64`.
pub(super) const MAX_TOKEN: u64 = i64::MAX.unsigned_abs();

/// A stored or sent writer before its parts are checked.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parts {
    token: u64,
    scope: String,
    request_id: String,
}

impl TryFrom<Parts> for RunWriter {
    type Error = KrishivError;

    fn try_from(parts: Parts) -> Result<Self, KrishivError> {
        let writer = Self {
            token: parts.token,
            scope: parts.scope,
            request_id: parts.request_id,
        };
        writer.check()?;
        Ok(writer)
    }
}

impl RunWriter {
    /// The writer of these three parts, or `None` when none of them is given.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_WRITER_INVALID.INCOMPLETE` when only some of the parts are given. An empty text and the token
    /// 0 count as missing. `KRISHIV_PIPELINE_WRITER_INVALID.TOKEN_TOO_LARGE` for a token above `i64::MAX`.
    pub fn from_parts(
        token: Option<u64>,
        scope: Option<String>,
        request_id: Option<String>,
    ) -> Result<Option<Self>, KrishivError> {
        if token.is_none() && scope.is_none() && request_id.is_none() {
            return Ok(None);
        }
        let token = token.filter(|token| *token > 0);
        let scope = scope.filter(|scope| !scope.trim().is_empty());
        let request_id = request_id.filter(|id| !id.trim().is_empty());
        let missing = [
            (token.is_none(), STREAM_WRITER_TOKEN.key),
            (scope.is_none(), STREAM_WRITER_SCOPE.key),
            (request_id.is_none(), PIPELINES_REQUEST_ID.key),
        ];
        match (token, scope, request_id) {
            (Some(token), Some(_), Some(_)) if token > MAX_TOKEN => {
                Err(KrishivPipelineWriterInvalidTokenTooLarge {
                    token: token.to_string(),
                    max: MAX_TOKEN.to_string(),
                }
                .into())
            }
            (Some(token), Some(scope), Some(request_id)) => Ok(Some(Self {
                token,
                scope,
                request_id,
            })),
            _ => Err(KrishivPipelineWriterInvalidIncomplete {
                missing: missing
                    .iter()
                    .filter(|(absent, _)| *absent)
                    .map(|(_, key)| format!("`{key}`"))
                    .collect::<Vec<_>>()
                    .join(", "),
            }
            .into()),
        }
    }

    /// The writer that `session`'s settings name, or `None` when they name none.
    ///
    /// # Errors
    /// As [`RunWriter::from_parts`].
    pub fn of_session(session: &Session) -> Result<Option<Self>, KrishivError> {
        // One snapshot for all three: a `SET` in between must not mix two writers.
        let config = session.state.conf.snapshot();
        let part = |key| crate::conf::get(&config, key);
        // The setting takes only whole numbers from 1 on; 0 stands for a value that is not one.
        let token = part(STREAM_WRITER_TOKEN.key).map(|token| token.trim().parse().unwrap_or(0));
        Self::from_parts(
            token,
            part(STREAM_WRITER_SCOPE.key),
            part(PIPELINES_REQUEST_ID.key),
        )
    }

    /// Refuses a writer with a missing part: the fields are public, so a caller can change them after
    /// [`from_parts`](Self::from_parts).
    fn check(&self) -> Result<(), KrishivError> {
        let Self {
            token,
            scope,
            request_id,
        } = self.clone();
        Self::from_parts(Some(token), Some(scope), Some(request_id)).map(drop)
    }

    /// Refuses a writer whose scope is not the pipeline `id`, shown to the caller as `shown`.
    pub(super) fn check_scope(&self, id: &str, shown: &str) -> Result<(), KrishivError> {
        self.check()?;
        if self.scope == id {
            return Ok(());
        }
        Err(KrishivPipelineWriterInvalidScopeMismatch {
            scope: self.scope.clone(),
            pipeline: shown.to_owned(),
        }
        .into())
    }

    /// The scope as the id of a new pipeline, shown to the caller as `shown`. `taken` says whether a pipeline has it.
    pub(super) fn new_id(&self, taken: bool, shown: &str) -> Result<String, KrishivError> {
        self.check()?;
        if is_uuid(&self.scope) && !taken {
            return Ok(self.scope.clone());
        }
        Err(KrishivPipelineWriterInvalidScopeNotUsable {
            pipeline: shown.to_owned(),
            scope: self.scope.clone(),
        }
        .into())
    }
}

/// Whether `text` is a UUID in its one canonical spelling: ids are compared as text.
fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(at, byte)| match at {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

#[cfg(test)]
#[path = "writer_tests.rs"]
mod tests;
