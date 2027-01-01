// SPDX-License-Identifier: Apache-2.0
//! The writer token's side of a start (writer-token design §3): what a start claims
//! ([`WriterClaim`]), whether the log's head still allows it, and a start that names the
//! checkpoint it must restore (a rollback).
//!
//! A token is the platform's update generation. The engine stores and compares it, nothing more:
//! a start below the log's highest token is refused. An equal one is a repeat: of the same request
//! when both starts name one (`update_id`), else the later start wins.
//! Without tokens every entry carries none, and the later start wins as before.

use std::collections::BTreeMap;

use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivStreamWriterFencedLowerToken,
    KrishivStreamWriterFencedReplaced, KrishivStreamWriterFencedTokenInUse,
    KrishivStreamWriterFencedTokenRequired,
};
use krishiv_types::stream::SinkId;

use super::operator::Accepted;
use super::start::Stop;
use crate::checkpoint_file::{concurrent_update, refused_file};
use crate::checkpoint_log::{Above, CheckpointLog};
use crate::log_entry::{EntryBody, EntryHeader, EntryKind, entry_path};
use crate::log_view::LogView;

/// `krishiv.stream.stateFormatUpgrade`: whether a start may write a newer format than the
/// checkpoint has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateFormatUpgrade {
    /// The start raises the format; an older build cannot read the checkpoint afterwards.
    Allow,
    /// The start is refused before it writes anything.
    Refuse,
}

/// Who starts the query, and what it expects of the checkpoint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriterClaim {
    /// `krishiv.stream.writerToken`.
    pub token: Option<u64>,
    /// The request that starts the query, kept in the `start` entry. Another start with the same
    /// token must name the same one.
    pub update_id: Option<String>,
    /// The checkpoint a rollback restores; the start is refused rather than restore another. An
    /// in-run restart leaves it unset: the log already holds the rollback.
    pub expected_checkpoint: Option<u64>,
    /// `krishiv.stream.stateFormatUpgrade`; unset, a start with a token refuses.
    pub state_format_upgrade: Option<StateFormatUpgrade>,
    /// For an in-run restart, the newest entry this run wrote: any entry above it is another
    /// run's, and this one was replaced.
    pub restart_after: Option<u64>,
}

/// The state format versions a start found, for its report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FormatVersions {
    /// What this build writes.
    pub build: u16,
    /// What the checkpoint's runs wrote; none for a new checkpoint.
    pub root: Option<u16>,
}

/// What a start reports to whoever holds the writer tokens (ADR 0085). An older run is fenced off
/// everywhere only when [`is_enforced`](Self::is_enforced).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartReport {
    /// The checkpoint refuses an older writer: true for every checkpoint this build writes.
    pub checkpoint_enforced: bool,
    /// Per sink, whether its target does too ([`StreamSink::enforces_writer_token`]).
    ///
    /// [`StreamSink::enforces_writer_token`]: crate::sink::StreamSink::enforces_writer_token
    pub sinks: BTreeMap<SinkId, bool>,
    /// The state formats of this build and of the checkpoint before this start.
    pub formats: FormatVersions,
}

impl StartReport {
    /// Whether the checkpoint and every sink refuse an older writer. Without a sink nothing shows
    /// that the output is protected, so an empty list is not enforced.
    #[must_use]
    pub fn is_enforced(&self) -> bool {
        self.checkpoint_enforced
            && !self.sinks.is_empty()
            && self.sinks.values().all(|enforced| *enforced)
    }
}

impl WriterClaim {
    /// The error of a run or a start that `slot`, with the token `max_token`, replaced.
    #[must_use]
    pub fn replaced(&self, slot: u64, max_token: Option<u64>) -> KrishivError {
        replaced(self.token, slot, max_token)
    }

    /// The error of a start whose log moved after it took `slot`.
    pub(super) async fn moved(&self, log: &CheckpointLog, slot: u64) -> KrishivError {
        match log.above(slot, self.token).await {
            Ok(Some(Above::Replaced { slot, token })) => self.replaced(slot, token),
            Ok(_) => concurrent_update(&entry_path(slot)),
            Err(e) => e,
        }
    }

    /// Whether `error` is a taken epoch record, cut or source-log name that an in-run restart may
    /// pass: nothing stands above `last_slot`, the newest entry this run wrote, so this run is
    /// still the newest start. The driver then takes it as
    /// [`crate::coordinator::attempts::FailureKind::Retryable`], which counts towards
    /// `krishiv.stream.maxEpochAttempts`; the restart numbers its epochs above every name. A taken
    /// `log/` slot always has an entry above, so it stays final. Ask once the run's writes ended.
    ///
    /// # Errors
    /// When the store fails.
    pub async fn name_taken(
        &self,
        log: &CheckpointLog,
        last_slot: u64,
        error: &KrishivError,
    ) -> Result<bool, KrishivError> {
        Ok(error.error_class() == ErrorClass::ConcurrentStreamLogUpdate
            && log.above(last_slot, self.token).await?.is_none())
    }

    /// Whether the log as it is now lets this start pass its token and request checks. Writes nothing.
    ///
    /// A caller that stops a running query to make room for this start asks first, so that a start
    /// the log refuses leaves that query running. The start makes the same checks again.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_WRITER_FENCED` when the log refuses the claim, and the store's errors.
    pub async fn check_start(&self, log: &CheckpointLog) -> Result<(), KrishivError> {
        let mut view = log.view().await?;
        self.check_head(&view)?;
        let mut checked = self.request_in(log, &mut view, false).await;
        if matches!(checked, Err(Stop::Moved)) {
            // The running query added an entry in between. It may do so each time, so the log as
            // one listing of it has it decides: nothing is listed again.
            let mut whole = LogView::new(log.slots(None).await?, None);
            while whole.head_entry()?.is_none() && log.read_next(&mut whole).await? {}
            self.check_head(&whole)?;
            checked = self.request_in(log, &mut whole, true).await;
        }
        match checked {
            Err(Stop::Refused(e)) => Err(e),
            // The others are ends about the chosen checkpoint, which this does not look at.
            _ => Ok(()),
        }
    }

    /// Whether a start with this claim loses against one with `other`: its token is lower, or the same one of another
    /// request.
    #[must_use]
    pub fn is_behind(&self, other: &Self) -> bool {
        match (self.token, other.token) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(own), Some(theirs)) if own == theirs => {
                let ids = self.update_id.as_ref().zip(other.update_id.as_ref());
                ids.is_some_and(|(own, theirs)| own != theirs)
            }
            (Some(own), Some(theirs)) => own < theirs,
        }
    }

    /// Whether the head allows this start: its token is not below the log's highest, and an
    /// in-run restart follows the run's own newest entry.
    pub(super) fn check_head(&self, view: &LogView) -> Result<(), KrishivError> {
        let head = view.head()?;
        let max_token = head.and_then(|h| h.max_token);
        let slot = view.head_slot().unwrap_or(0);
        if self.restart_after.is_some() && view.head_slot() != self.restart_after {
            return Err(self.replaced(slot, max_token));
        }
        match (self.token, max_token) {
            (None, Some(max)) => Err(KrishivStreamWriterFencedTokenRequired {
                slot: slot.to_string(),
                max_token: max.to_string(),
            }
            .into()),
            (Some(token), Some(max)) if token < max => Err(KrishivStreamWriterFencedLowerToken {
                slot: slot.to_string(),
                token: token.to_string(),
                max_token: max.to_string(),
            }
            .into()),
            _ => Ok(()),
        }
    }

    /// Whether a start whose token the log already has is a repeat of the request that brought it.
    ///
    /// The newest `start` with the token and an id decides: each one was accepted by this rule,
    /// so all of them hold the same id. A log whose starts with the token have no id does not
    /// say, and the later start wins. A token only a fence brought belongs to no start yet: just
    /// the start that names its checkpoint may take it, which [`Self::named`] checks. An in-run
    /// restart is held to the same rule: it repeats the request of the entry it follows. Entries
    /// that were never accepted ([`Accepted`]) decide nothing, whatever token they name.
    pub(super) async fn check_request(
        &self,
        log: &CheckpointLog,
        view: &mut LogView,
    ) -> Result<(), Stop> {
        self.request_in(log, view, false).await
    }

    /// [`check_request`](Self::check_request); `whole` when `view` is of the whole log, which is then not listed again.
    async fn request_in(
        &self,
        log: &CheckpointLog,
        view: &mut LogView,
        mut whole: bool,
    ) -> Result<(), Stop> {
        let (Some(token), Some(request)) = (self.token, &self.update_id) else {
            return Ok(());
        };
        let head = view.head().map_err(KrishivError::from)?;
        if head.and_then(|h| h.max_token) != Some(token) {
            return Ok(());
        }
        let in_use = |slot: u64| -> Stop {
            KrishivError::from(KrishivStreamWriterFencedTokenInUse {
                slot: slot.to_string(),
                token: token.to_string(),
                request_id: request.clone(),
            })
            .into()
        };
        let mut without_id = false;
        let mut unknown = None;
        let mut fence = None;
        let mut seen = 0;
        let mut accepted = Accepted::default();
        loop {
            // The entries read before this call come first.
            let Some((slot, entry)) = view.entries().nth(seen) else {
                if log.read_next(view).await? {
                    continue;
                }
                if whole {
                    break;
                }
                if !log.extend(view).await? {
                    return Err(Stop::Moved);
                }
                whole = true;
                continue;
            };
            seen += 1;
            let Ok(entry) = entry else {
                unknown.get_or_insert(slot);
                continue;
            };
            if !accepted.takes(entry) {
                continue;
            }
            if entry.header.max_token != Some(token) {
                break;
            }
            match (entry.kind, &entry.body) {
                (EntryKind::Start, Ok(EntryBody::Start(start))) => match &start.update_id {
                    Some(id) if id == request => return Ok(()),
                    Some(_) => return Err(in_use(slot)),
                    None => without_id = true,
                },
                (EntryKind::Start, _) => return Err(in_use(slot)),
                (EntryKind::Fence, _) => fence = Some(slot),
                _ => {}
            }
        }
        let names_checkpoint = fence.is_some() && self.expected_checkpoint.is_some();
        if names_checkpoint || (without_id && unknown.is_none()) {
            return Ok(());
        }
        Err(in_use(unknown.or(fence).or(view.head_slot()).unwrap_or(0)))
    }

    /// Refuses a start that would raise the checkpoint's format when the claim does not allow it.
    pub(super) fn check_format(&self, formats: FormatVersions) -> Result<(), KrishivError> {
        let default = match self.token {
            Some(_) => StateFormatUpgrade::Refuse,
            None => StateFormatUpgrade::Allow,
        };
        match formats.root {
            Some(root)
                if root < formats.build
                    && self.state_format_upgrade.unwrap_or(default)
                        == StateFormatUpgrade::Refuse =>
            {
                Err(refused_file(
                    format!(
                        "this start would raise the checkpoint's state format from version {root} \
                         to {}, and older builds could not read it afterwards; set \
                         `krishiv.stream.stateFormatUpgrade` to `allow` to go on",
                        formats.build
                    ),
                    None,
                ))
            }
            _ => Ok(()),
        }
    }

    /// `header` with the rollback fields this start's entry at `slot` will hold. For a start that
    /// names a checkpoint, checks that it is the newest one and that this token fenced the log
    /// above it; a repeat of a named start keeps the slot of the first.
    pub(super) async fn named(
        &self,
        log: &CheckpointLog,
        view: &mut LogView,
        header: EntryHeader,
        slot: u64,
    ) -> Result<EntryHeader, Stop> {
        let Some(expected) = self.expected_checkpoint else {
            return Ok(header);
        };
        let Some(token) = self.token else {
            return Err(refused(format!(
                "a start that names checkpoint {expected} needs `krishiv.stream.writerToken`"
            )));
        };
        while view.candidates().next().is_none() && log.read_next(view).await? {}
        let newest = view.candidates().next();
        let epoch = newest.and_then(|c| c.header.and_then(|h| h.epoch));
        let same = header.rollback_epoch == Some(expected);
        if same && header.rollback_token == Some(token) {
            return match epoch {
                Some(e) if e > expected => Err(Stop::AlreadyStarted { expected, token }),
                _ => Ok(header),
            };
        }
        // After an operator's fence the damaged entry is the newest: the fence settled which
        // checkpoint counts, and the choice is judged as a fall-back.
        if let Some(rebuilt) = header.rebuilt_slot
            && newest.is_none_or(|c| c.slot < rebuilt)
        {
            return if same {
                Ok(header)
            } else {
                Err(refused(format!(
                    "the log was fenced past a damaged entry at `{}` and has no checkpoint since; \
                     a start can name checkpoint {expected} only after its tables were restored \
                     to it",
                    entry_path(rebuilt)
                )))
            };
        }
        let at = match newest {
            Some(c) if epoch == Some(expected) && c.manifest.is_ok() => c.slot,
            Some(c) => {
                let found = epoch.map_or_else(|| "unreadable".to_owned(), |e| e.to_string());
                return Err(refused(format!(
                    "the start names checkpoint {expected}, but the newest one, `{}` (epoch \
                     {found}), is another or cannot be read",
                    entry_path(c.slot)
                )));
            }
            None => {
                return Err(refused(format!(
                    "the start names checkpoint {expected}, but {} has none",
                    log.location()
                )));
            }
        };
        if !view.fenced_above(at, token) {
            return Err(refused(format!(
                "the start names checkpoint {expected}, but no fence with token {token} is above \
                 `{}`: fence the log with this token first",
                entry_path(at)
            )));
        }
        Ok(header.with_rollback(slot, expected, token))
    }
}

/// The error of a writer with `token` that another start, a fence or a seal at `slot` replaced:
/// `REPLACED` with a token, `CONCURRENT_STREAM_LOG_UPDATE` without one.
pub(crate) fn replaced(token: Option<u64>, slot: u64, max_token: Option<u64>) -> KrishivError {
    match token {
        None => concurrent_update(&entry_path(slot)),
        Some(token) => KrishivStreamWriterFencedReplaced {
            slot: slot.to_string(),
            token: token.to_string(),
            max_token: max_token.map_or_else(|| "unknown".to_owned(), |t| t.to_string()),
        }
        .into(),
    }
}

fn refused(message: String) -> Stop {
    Stop::Refused(refused_file(message, None))
}

/// What is known of a start that names a checkpoint, once the call is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedOutcome {
    /// The log holds the rollback: an entry with this checkpoint and token was accepted, by this
    /// call or an earlier one.
    Started,
    /// The log does not hold it, and this call wrote nothing.
    NotStarted,
    /// Neither could be shown; ask again with the same checkpoint and token.
    Unknown,
}

impl NamedOutcome {
    /// Reads the log after a call that failed. `wrote`: the call created an entry, or cannot tell.
    pub(super) async fn after(log: &CheckpointLog, claim: &WriterClaim, wrote: bool) -> Self {
        let Ok(view) = log.view().await else {
            return Self::Unknown;
        };
        let Ok(head) = view.head_entry() else {
            return Self::Unknown;
        };
        let holds = head.is_some_and(|(_, e)| {
            claim.expected_checkpoint.is_some()
                && e.header.rollback_epoch == claim.expected_checkpoint
                && e.header.rollback_token == claim.token
        });
        match (holds, wrote) {
            (true, _) => Self::Started,
            (false, false) => Self::NotStarted,
            (false, true) => Self::Unknown,
        }
    }
}
