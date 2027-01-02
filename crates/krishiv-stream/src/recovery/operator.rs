// SPDX-License-Identifier: Apache-2.0
//! The entries an operator or the platform writes without a run: a [`fence`], which stops every run
//! with a lower token, a [`seal`], after which nothing starts, and the fence over a newest entry
//! that cannot be read ([`fence_damaged`]). [`headers`] is the platform's look at the log.

use std::collections::BTreeSet;

use krishiv_common::error::{KrishivError, KrishivStreamWriterFencedLowerToken};
use krishiv_types::stream::SinkId;

use super::token::replaced;
use crate::checkpoint_file::{CheckpointFileError, concurrent_update, refused_file};
use crate::checkpoint_log::{Above, CheckpointLog};
use crate::log_entry::{EntryBody, EntryHeader, EntryKind, LogEntry, OperatorBody, entry_path};
use crate::log_view::{LogHeadError, LogView};
use crate::manifest::Manifest;

/// How often a start, a [`fence`] or a [`seal`] reads the log again after a running query's checkpoint came in
/// between.
pub(super) const ROUNDS: usize = 100;

/// What a fence or a seal left in the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fenced {
    /// The entry that stands for the action: the new one, or the head when nothing was written.
    pub slot: u64,
    /// Its header.
    pub header: EntryHeader,
    /// Whether this call wrote it; `false` is "already fenced" or "already sealed".
    pub written: bool,
}

/// Writes a fence with `token`, which must be above every token of the log. With the log's own
/// highest token nothing is written, and the head answers.
///
/// # Errors
/// `KRISHIV_STREAM_WRITER_FENCED` for a lower token, a sealed log, or another start, fence or seal
/// that came in between; an unreadable head (see [`fence_damaged`]); `CONCURRENT_STREAM_LOG_UPDATE`
/// when a running query's checkpoints came in between each time; the store's error.
pub async fn fence(
    log: &CheckpointLog,
    token: u64,
    update_id: Option<String>,
) -> Result<Fenced, KrishivError> {
    operator_entry(log, token, OperatorBody { update_id }, EntryKind::Fence).await
}

/// Seals the log with `token`, at least the highest of the log: no start and no fence follows. A
/// sealed log stays as it is.
///
/// # Errors
/// As [`fence`].
pub async fn seal(
    log: &CheckpointLog,
    token: u64,
    update_id: Option<String>,
) -> Result<Fenced, KrishivError> {
    operator_entry(log, token, OperatorBody { update_id }, EntryKind::Sealed).await
}

async fn operator_entry(
    log: &CheckpointLog,
    token: u64,
    body: OperatorBody,
    kind: EntryKind,
) -> Result<Fenced, KrishivError> {
    let sealing = kind == EntryKind::Sealed;
    let body = if sealing {
        EntryBody::Sealed(body)
    } else {
        EntryBody::Fence(body)
    };
    let mut taken = 0;
    for _ in 0..ROUNDS {
        let view = log.view().await?;
        let head = view.head_entry()?;
        if let Some((slot, entry)) = head {
            let sealed = entry.kind == EntryKind::Sealed;
            if sealed && !sealing {
                return Err(LogHeadError::Sealed { slot }.into());
            }
            check_not_lower(token, slot, &entry.header)?;
            if sealed || (!sealing && entry.header.max_token == Some(token)) {
                // Another action may have put this entry into a slot that retention had freed, and it writes it
                // again above the newest one. Until then the log is not fenced.
                if entry.kind != EntryKind::Checkpoint
                    && let Some(Above::Replaced { slot, .. } | Above::Other { slot }) =
                        log.above(slot, None).await?
                {
                    taken = slot;
                    continue;
                }
                return Ok(Fenced {
                    slot,
                    header: entry.header.clone(),
                    written: false,
                });
            }
        }
        let slot = match head {
            None => 0,
            Some((slot, _)) => after(slot)?,
        };
        let header = EntryHeader::operator(head.map(|(_, e)| &e.header), token);
        taken = slot;
        if !log.create_entry(slot, &header, &body).await? {
            continue;
        }
        match log.above(slot, Some(token)).await? {
            None => {
                return Ok(Fenced {
                    slot,
                    header,
                    written: true,
                });
            }
            Some(Above::Replaced { slot, token: max }) => {
                return Err(replaced(Some(token), slot, max));
            }
            // The slot was one that retention had freed.
            Some(Above::Other { slot }) => taken = slot,
        }
    }
    Err(concurrent_update(&entry_path(taken)))
}

fn check_not_lower(token: u64, slot: u64, head: &EntryHeader) -> Result<(), KrishivError> {
    match head.max_token {
        Some(max) if token < max => Err(lower_token(token, slot, max)),
        _ => Ok(()),
    }
}

fn lower_token(token: u64, slot: u64, max: u64) -> KrishivError {
    KrishivStreamWriterFencedLowerToken {
        slot: slot.to_string(),
        token: token.to_string(),
        max_token: max.to_string(),
    }
    .into()
}

fn after(slot: u64) -> Result<u64, KrishivError> {
    slot.checked_add(1).ok_or_else(|| {
        LogHeadError::Exhausted {
            path: entry_path(slot),
        }
        .into()
    })
}

/// The last start on a root that named its checkpoint: a rollback, or a repair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedStart {
    /// The checkpoint it named.
    pub epoch: u64,
    /// Its token.
    pub token: u64,
}

/// A sink of the query, as [`fence_damaged`] must know it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootSink {
    /// Its id.
    pub id: SinkId,
    /// Whether the sink stores the mark of its last commit, as a table does.
    pub stores_mark: bool,
    /// Whether the operator accepts, for this sink by name, that rows may repeat. It counts only
    /// for a sink that stores no mark.
    pub accept_repeats: bool,
}

/// The operator's action over a newest entry whose header does not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DamagedHead {
    /// The damaged entry's number.
    pub slot: u64,
    /// The new token. The damaged entry may have held a higher one than any that can be read, so
    /// this must be above every token given out for the pipeline.
    pub token: u64,
    /// The platform's id of the action.
    pub update_id: Option<String>,
    /// The last start on this root that named its checkpoint, whatever its reason; `None` is the
    /// operator's explicit "there was none".
    pub last_named: Option<NamedStart>,
    /// Every sink of the query. One that only the newest checkpoint knows counts as a table.
    pub sinks: Vec<RootSink>,
}

/// Writes a fence right after a newest entry that cannot be read, with the bounds that entry held
/// rebuilt from the rest of the root. The start that follows is judged as a fall-back until the
/// first checkpoint above the fence.
///
/// Repeated after a crash with the same token, it answers with the fence the first call wrote.
///
/// `txn_ids` comes from the readable headers alone: no sink writes them anywhere else yet.
///
/// # Errors
/// `KRISHIV_STREAM_WRITER_FENCED` for a token that is not above the highest readable one, or when
/// another entry replaced the fence; `CONCURRENT_STREAM_LOG_UPDATE` when the log went on after the
/// damaged entry, so a run was alive and the action must be decided again; a refusal when the entry
/// reads or a newer build wrote it, and when `last_named` does not fit what the log says; the
/// store's error. A refused action changes nothing.
pub async fn fence_damaged(
    log: &CheckpointLog,
    action: &DamagedHead,
) -> Result<Fenced, KrishivError> {
    let view = whole(log).await?;
    let slot = after(action.slot)?;
    match view.head_entry() {
        Err(LogHeadError::Unreadable { path, source }) if view.head_slot() == Some(action.slot) => {
            if !source.is_corrupt() {
                return Err(LogHeadError::Unreadable { path, source }.into());
            }
        }
        // This action's own fence, from a call whose answer was lost.
        Ok(Some((s, e)))
            if s == slot
                && e.kind == EntryKind::Fence
                && e.header.token == Some(action.token)
                && e.header.rebuilt_slot == Some(slot) =>
        {
            if let Some(Above::Replaced { slot, .. } | Above::Other { slot }) =
                log.above(slot, None).await?
            {
                return Err(concurrent_update(&entry_path(slot)));
            }
            return Ok(Fenced {
                slot,
                header: e.header.clone(),
                written: false,
            });
        }
        Ok(Some((s, _))) if s == action.slot => {
            return Err(refused(format!(
                "the log entry {} can be read, so it needs no fence over a damaged entry",
                entry_path(s)
            )));
        }
        _ => return Err(concurrent_update(&entry_path(slot))),
    }

    let chain = accepted(&view);
    let base = chain.first().map(|(_, e)| &e.header);
    if let Some((s, e)) = chain.first()
        && let Some(max) = e.header.max_token
        && action.token <= max
    {
        return Err(lower_token(action.token, *s, max));
    }
    let new_rollback = check_last_named(action, &chain)?;

    let mut header = EntryHeader::operator(base, action.token);
    header.max_generation = header.max_generation.max(log.newest_generation().await?);
    let epochs = log.record_epochs().await?;
    let bound = header
        .max_epoch
        .max(header.rebuilt_epoch)
        .max(epochs.last().copied())
        .max(log.commit_epochs().await?.last().copied());
    header = header.with_rebuilt(slot, bound);
    if let Some(named) = new_rollback {
        header = header.with_rollback(slot, named.epoch, named.token);
    }
    let body = EntryBody::Fence(OperatorBody {
        update_id: action.update_id.clone(),
    });
    if !log.create_entry(slot, &header, &body).await? {
        return Err(concurrent_update(&entry_path(slot)));
    }
    match log.above(slot, Some(action.token)).await? {
        None => Ok(Fenced {
            slot,
            header,
            written: true,
        }),
        Some(Above::Replaced { slot, token }) => Err(replaced(Some(action.token), slot, token)),
        Some(Above::Other { slot }) => Err(concurrent_update(&entry_path(slot))),
    }
}

/// Checks the operator's answer against the entries that read: `Some` when the fence itself must
/// store the rollback, `None` when it copies what the log has.
fn check_last_named(
    action: &DamagedHead,
    chain: &[(u64, &LogEntry)],
) -> Result<Option<NamedStart>, KrishivError> {
    let stored = chain.first().and_then(|(_, e)| {
        let h = &e.header;
        h.rollback_epoch
            .zip(h.rollback_token)
            .map(|(epoch, token)| NamedStart { epoch, token })
    });
    let named = match (action.last_named, stored) {
        (None, None) => return Ok(None),
        (Some(a), Some(s)) if a == s => return Ok(None),
        (Some(a), s) if s.is_none_or(|s| a.token > s.token) => a,
        (_, Some(s)) => {
            return Err(refused(format!(
                "the last start that named its checkpoint is not the one given: the log has \
                 checkpoint {} with token {}",
                s.epoch, s.token
            )));
        }
        (Some(a), None) => a,
    };
    if named.token >= action.token {
        return Err(refused(format!(
            "the fence's token {} is not above {}, the token of the last start that named its \
             checkpoint",
            action.token, named.token
        )));
    }
    let newest = chain.iter().find_map(|(_, e)| match &e.body {
        Ok(EntryBody::Checkpoint(m)) => Some(&**m),
        _ => None,
    });
    let Some(newest) = newest.filter(|m| m.epoch.0 == named.epoch) else {
        let has = newest.map_or_else(
            || "none can be read".to_owned(),
            |m| format!("the newest that can be read is {}", m.epoch.0),
        );
        return Err(refused(format!(
            "no start can have named checkpoint {}: {has}",
            named.epoch
        )));
    };
    check_sinks(&action.sinks, newest)?;
    Ok(Some(named))
}

/// A rollback only the operator knows skips the records above its checkpoint, so no sink may hold
/// anything above it, now or later. Nothing here can ask a table or make it refuse a late commit,
/// so any sink that stores a mark refuses the action.
fn check_sinks(sinks: &[RootSink], newest: &Manifest) -> Result<(), KrishivError> {
    let accepted = |id: &SinkId| {
        sinks
            .iter()
            .filter(|s| s.id == *id)
            .all(|s| !s.stores_mark && s.accept_repeats)
            && sinks.iter().any(|s| s.id == *id)
    };
    let ids: BTreeSet<&SinkId> = sinks
        .iter()
        .map(|s| &s.id)
        .chain(newest.sinks.keys())
        .collect();
    let open: Vec<&str> = ids
        .into_iter()
        .filter(|id| !accepted(id))
        .map(SinkId::as_str)
        .collect();
    if open.is_empty() {
        return Ok(());
    }
    Err(refused(format!(
        "no readable log entry has the last start that named its checkpoint, and these sinks may \
         hold rows from after that checkpoint: {}; a full refresh is the way out",
        open.join(", ")
    )))
}

/// The entries that read and that a run or an operator went on from, newest first.
fn accepted(view: &LogView) -> Vec<(u64, &LogEntry)> {
    let mut rule = Accepted::default();
    view.entries()
        .filter_map(|(slot, entry)| Some((slot, entry.ok()?)))
        .filter(|(_, entry)| rule.takes(entry))
        .collect()
}

/// Tells, newest entry first, which ones a run or an operator went on from. A start or a fence
/// that landed in a slot retention had freed is left out: the entries above it do not carry its
/// values. With no readable entry above it, it cannot be told apart and counts.
#[derive(Debug, Default)]
pub(super) struct Accepted {
    /// The highest token, the highest generation and the rollback slot of the last entry taken.
    above: Option<(Option<u64>, Option<u32>, Option<u64>)>,
    oldest_start: Option<u32>,
}

impl Accepted {
    /// Whether `entry`, the next readable one below those asked about before, was accepted.
    pub(super) fn takes(&mut self, entry: &LogEntry) -> bool {
        let h = &entry.header;
        let own = (h.max_token, h.max_generation, h.rollback_slot);
        if entry.kind != EntryKind::Checkpoint {
            let carried = self
                .above
                .is_none_or(|a| a.0 >= own.0 && a.1 >= own.1 && a.2 >= own.2);
            // Accepted starts have rising generations.
            let repeated = entry.kind == EntryKind::Start
                && self.oldest_start.is_some_and(|g| h.generation >= Some(g));
            if !carried || repeated {
                return false;
            }
            if entry.kind == EntryKind::Start {
                self.oldest_start = h.generation;
            }
        }
        self.above = Some(own);
        true
    }
}

/// One entry of the log without its body.
#[derive(Debug, Clone, PartialEq)]
pub struct LoggedHeader {
    /// The entry's number.
    pub slot: u64,
    /// Its kind and header, or why they do not read.
    pub entry: Result<(EntryKind, EntryHeader), CheckpointFileError>,
}

/// The headers of the whole log, newest first.
///
/// # Errors
/// `CONCURRENT_STREAM_LOG_UPDATE` when a running query's retention deleted an entry meanwhile; the
/// store's error.
pub async fn headers(log: &CheckpointLog) -> Result<Vec<LoggedHeader>, KrishivError> {
    Ok(whole(log)
        .await?
        .entries()
        .map(|(slot, entry)| LoggedHeader {
            slot,
            entry: entry
                .map(|e| (e.kind, e.header.clone()))
                .map_err(Clone::clone),
        })
        .collect())
}

/// The whole log, every entry read.
async fn whole(log: &CheckpointLog) -> Result<LogView, KrishivError> {
    let mut view = LogView::new(log.slots(None).await?, None);
    while log.read_next(&mut view).await? {}
    Ok(view)
}

fn refused(message: String) -> KrishivError {
    refused_file(message, None)
}
