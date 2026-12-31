// SPDX-License-Identifier: Apache-2.0
//! What is known of a start's entry in the checkpoint log once the start is over (writer-token
//! run-path design, D5), and who is told before the first epoch ([`StartObserver`]).

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;

use super::token::StartReport;

/// Whether a start left its entry in the checkpoint log. Its holder decides from it whether the
/// same start may be tried elsewhere, so a doubt is never told as [`NotWritten`](Self::NotWritten).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StartEntry {
    /// This start wrote no entry: the log is as it was.
    #[default]
    NotWritten,
    /// The entry is at `slot`. The start may have failed after it, or been replaced.
    Written {
        /// The entry's slot in the log.
        slot: u64,
    },
    /// The store's answer to the write was lost: the entry may be there.
    Unknown,
}

/// How a start ended, as a [`StartObserver`] is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartOutcome {
    /// Whether the start's entry is in the log.
    pub entry: StartEntry,
    /// Which targets refuse an older writer; none when the start was refused or failed.
    pub report: Option<StartReport>,
}

/// Who keeps a record of a query's start.
pub trait StartObserver: Sync {
    /// Called once per run, after the start took its entry or was refused, and before any sink is
    /// opened or an epoch runs. A run that fails before its start does not call it: it wrote no
    /// entry.
    ///
    /// # Errors
    /// The record could not be kept, or its owner no longer wants the run: the run ends as failed
    /// without an epoch. After a start that failed by itself the start's own error is reported.
    fn start_ended(&self, outcome: StartOutcome) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// The observer of a query whose start nobody records.
#[derive(Debug, Clone, Copy, Default)]
pub struct Unobserved;

impl StartObserver for Unobserved {
    fn start_ended(&self, _outcome: StartOutcome) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(std::future::ready(Ok(())))
    }
}
