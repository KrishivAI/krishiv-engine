// SPDX-License-Identifier: Apache-2.0
//! What the text and Avro decoders share for `onBadRecord=dead_letter`: the
//! store of the records a decoder dropped, and the error a bad record has.

use krishiv_common::error::{KrishivError, MalformedRecordInParsingWithoutSuggestion};
use krishiv_types::bad_record::{BadRecord, BadRecords};

use crate::error::{FormatError, FormatResult};
use crate::options::{FormatOptions, ON_BAD_RECORD};

/// `MALFORMED_RECORD_IN_PARSING` for `raw`, caused by the classified error
/// when there is one: what `FAILFAST` raises.
pub(crate) fn malformed(raw: &str, cause: Option<KrishivError>) -> KrishivError {
    let e: KrishivError = MalformedRecordInParsingWithoutSuggestion {
        bad_record: raw.to_owned(),
        fail_fast_mode: "FAILFAST".to_owned(),
    }
    .into();
    match cause {
        Some(c) => e.with_cause(c),
        None => e,
    }
}

/// Whether `o` asks for a dead-letter table.
pub(crate) fn keeps_bad(o: &FormatOptions) -> bool {
    o.str(ON_BAD_RECORD) == Some("dead_letter")
}

/// The records a decoder dropped, kept only under `dead_letter`. The scan
/// takes them after each batch and names their file.
#[derive(Debug)]
pub(crate) struct Kept(Option<BadRecords>);

impl Kept {
    /// Keeps records when `keep` ([`keeps_bad`]), else drops them.
    pub(crate) fn new(keep: bool) -> Self {
        Self(keep.then(BadRecords::default))
    }

    /// Keeps the text record `raw`, `offset` being its place in the file when
    /// the decoder knows it. The reason is the classified error, or that the
    /// record is malformed.
    pub(crate) fn text(
        &self,
        raw: &str,
        offset: Option<u64>,
        cause: Option<KrishivError>,
    ) -> FormatResult<()> {
        self.push(|| {
            let e = cause.unwrap_or_else(|| malformed(raw, None));
            let r = BadRecord::new(raw.as_bytes(), &e);
            match offset {
                Some(at) => r.at(&at),
                None => r,
            }
        })
    }

    /// Keeps `record()`, which is not called when nothing is kept.
    pub(crate) fn push(&self, record: impl FnOnce() -> BadRecord) -> FormatResult<()> {
        match &self.0 {
            Some(kept) => kept.push(record()).map_err(FormatError::Failed),
            None => Ok(()),
        }
    }

    /// The records kept since the last call.
    pub(crate) fn take(&self) -> Vec<BadRecord> {
        self.0.as_ref().map(BadRecords::take).unwrap_or_default()
    }
}
