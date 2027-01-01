// SPDX-License-Identifier: Apache-2.0
//! The notification mode of [`FileSource`]: which cut lists the directory, which one reads the
//! queue, and when a message is acknowledged.
//!
//! A message is acknowledged once each of its files is in an entry of the durable log, or needs no
//! entry (loaded already, gone, too old, no input). Not later, at the epoch's commit: a query that
//! fails again and again would let good messages expire into a dead-letter queue. Not earlier: a
//! crash would lose the file until the next listing.
//!
//! Only a message that is about new files of this stream and nothing else is acknowledged. One that
//! names no file, has no known form, has another event too, or names a file that a listing would
//! not give (outside the input path, not matched by its pattern, hidden, a directory marker) can
//! belong to another reader: it is left alone, and the queue's own retention or dead-letter queue
//! decides about it. What it names of this stream is loaded all the same, once.
//!
//! The lock of the log is always taken before the one of the state, and neither is held across an
//! await.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::future::try_join_all;

use krishiv_exec::Result;

use super::super::notifications::{
    Notice, NoticeBody, NotificationCounts, NotificationOptions, NotificationQueue, Place, Scope,
};
use super::{FileEntry, FileSource, Log};

/// How many messages one request of a queue returns at most, for all supported clouds at least.
const NOTICES_PER_REQUEST: usize = 10;

/// A cut stops asking for messages here, so that a queue full of messages about other files
/// cannot hold it for ever. A message counts once for each file it names, as each can cost a
/// request to the store, and so does each file left from an earlier cut, which is asked for again.
/// What an answer of the queue has beyond it waits for the next cut; only a message that names more
/// files than this by itself goes over it, in a cut with no other file to ask for.
const NOTICES_PER_CUT: usize = 10_000;

/// How many files the messages that wait may name together. A file can wait for many cuts, and each
/// delivery of a message that names it has a receipt of its own. Beyond it the oldest messages are
/// left to the queue: they come back, and are acknowledged once their files are in the log.
const FILES_OF_HELD: usize = NOTICES_PER_CUT;

/// After this many messages that the queue did not remove, a cut removes no more: each try can cost
/// a request that fails slowly.
const FAILED_REMOVALS_PER_CUT: usize = 16;

/// How many messages the queue is asked to remove at once; the failures are looked at in between.
const REMOVALS_PER_CALL: usize = 100;

/// How many files the store is asked for at the same time.
const STATS_AT_ONCE: usize = 32;

/// A listing that a cut made.
#[derive(Debug, Clone, Copy)]
pub(super) struct Listing {
    /// The time before it.
    pub(super) at: i64,
    /// Whether the read limits left files of it out.
    pub(super) more: bool,
}

/// The state of the notification mode.
#[derive(Debug)]
pub(super) struct Notified {
    queue: Arc<dyn NotificationQueue>,
    scope: Scope,
    backfill_ms: i64,
    parallelism: usize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The last listing whose files are all in the log or left out by the limits.
    listed_at: Option<i64>,
    /// That listing had more files than the limits let through: list again.
    more_to_list: bool,
    /// Files named by messages and not yet in the log, by the path that was asked for.
    files: BTreeMap<String, FileEntry>,
    /// Messages that wait for a file of `files`.
    held: Vec<Held>,
    /// Messages received and not looked at, for which the last cut had no room. They come before
    /// new ones: left to return to the queue, they would use up their deliveries.
    deferred: VecDeque<Notice>,
    /// What a message of the queue's last answer cost on average; 0 before the first. Fewer are
    /// asked for when they are expensive, as they would expire while they wait in `deferred`.
    usual_cost: usize,
    /// Messages that the queue did not remove in this cut.
    failed_removals: usize,
    counts: NotificationCounts,
}

/// How much of [`NOTICES_PER_CUT`] a message takes.
fn cost(notice: &Notice) -> usize {
    match &notice.body {
        NoticeBody::Files(files) | NoticeBody::Mixed(files) => files.len().max(1),
        NoticeBody::Nothing | NoticeBody::Malformed => 1,
    }
}

#[derive(Debug)]
struct Held {
    receipt: String,
    paths: Vec<String>,
}

impl State {
    /// How many messages to ask the queue for, when a cut wants `most` and has `left` to spend.
    fn request(&self, most: usize, left: usize) -> usize {
        most.min((left / self.usual_cost.max(1)).max(1))
    }

    /// Keeps an answer of the queue.
    fn keep(&mut self, received: Vec<Notice>) {
        let total = received
            .iter()
            .fold(0_usize, |sum, notice| sum.saturating_add(cost(notice)));
        if !received.is_empty() {
            self.usual_cost = total.div_ceil(received.len());
        }
        self.deferred.extend(received);
    }

    /// Takes out the receipts of the messages that wait for no file any more, and forgets the oldest
    /// of the others when they name more than [`FILES_OF_HELD`] files.
    fn settled(&mut self) -> Vec<String> {
        let files = &self.files;
        let waits = |held: &Held| held.paths.iter().any(|p| files.contains_key(p));
        let (held, settled) = std::mem::take(&mut self.held).into_iter().partition(waits);
        self.held = held;
        self.forget_oldest();
        let settled: Vec<Held> = settled;
        settled.into_iter().map(|held| held.receipt).collect()
    }

    fn forget_oldest(&mut self) {
        let mut named: usize = self.held.iter().map(|held| held.paths.len()).sum();
        let too_many = self.held.iter().take_while(|held| {
            let over = named > FILES_OF_HELD;
            named = named.saturating_sub(held.paths.len());
            over
        });
        let too_many = too_many.count();
        self.held.drain(..too_many);
        self.counts.unacknowledged += too_many as u64;
    }

    /// Takes out the next messages, at most `most` of them and with a cost of at most `left`, and
    /// gives that cost too. The first message is taken whatever it costs in a cut that has asked
    /// the store for nothing yet.
    fn draw(&mut self, most: usize, left: usize) -> (Vec<Notice>, usize) {
        let (mut drawn, mut spent) = (Vec::new(), 0_usize);
        while drawn.len() < most {
            let Some(next) = self.deferred.front().map(cost) else {
                break;
            };
            let first = left == NOTICES_PER_CUT && drawn.is_empty();
            if !first && spent.saturating_add(next) > left {
                break;
            }
            spent = spent.saturating_add(next);
            drawn.extend(self.deferred.pop_front());
        }
        (drawn, spent)
    }

    fn bytes(&self) -> u64 {
        self.files
            .values()
            .fold(0, |sum, file| sum.saturating_add(file.size))
    }
}

/// What a file that the store has means for the log.
enum Standing {
    New,
    Loaded,
    TooOld,
}

fn standing(source: &FileSource, log: &Log, file: &FileEntry) -> Standing {
    if log.seen.contains(&source.identity(file)) {
        Standing::Loaded
    } else if (source.threshold(log)).is_some_and(|oldest| file.modified_ms < oldest) {
        Standing::TooOld
    } else {
        Standing::New
    }
}

impl Notified {
    pub(super) fn new(
        queue: Arc<dyn NotificationQueue>,
        scope: Scope,
        options: &NotificationOptions,
    ) -> Self {
        Self {
            queue,
            scope,
            backfill_ms: options.backfill_interval_ms,
            parallelism: options.fetch_parallelism.max(1),
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn counts(&self) -> NotificationCounts {
        self.lock().counts
    }

    /// Forgets what the log of an earlier start knew; its unacknowledged messages come back.
    pub(super) fn reset(&self) {
        let mut state = self.lock();
        let counts = state.counts;
        *state = State {
            counts,
            ..State::default()
        };
    }

    /// Whether the cut at `now` lists the directory: the first one after a start, one after a
    /// listing that the limits cut short, one after the backfill interval, and one after the
    /// clock went back.
    pub(super) fn must_list(&self, now: i64) -> bool {
        let state = self.lock();
        state.more_to_list
            || state
                .listed_at
                .is_none_or(|at| now < at || now.saturating_sub(at) >= self.backfill_ms)
    }

    /// The files that messages named and the log does not have: those left from earlier cuts, and
    /// as many new ones as the limits have room for. More would only expire while they wait. Also
    /// whether the queue had no message left: otherwise there can be files that are not among them.
    ///
    /// # Errors
    /// Those of the queue and the store. No message is acknowledged for a file that the store was
    /// not asked for.
    pub(super) async fn receive(
        &self,
        source: &FileSource,
        max_files: Option<u64>,
        max_bytes: Option<u64>,
    ) -> Result<(Vec<FileEntry>, bool)> {
        self.lock().failed_removals = 0;
        let mut left = NOTICES_PER_CUT.saturating_sub(self.refresh(source).await?);
        let drained = loop {
            let ask = {
                let state = self.lock();
                let max_files =
                    max_files.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
                if max_bytes.is_some_and(|max| state.bytes() >= max) {
                    0
                } else {
                    (NOTICES_PER_REQUEST * self.parallelism)
                        .min(max_files.saturating_sub(state.files.len()))
                        .min(left)
                }
            };
            if ask == 0 {
                break false;
            }
            if self.lock().deferred.is_empty() {
                let request = self.lock().request(ask, left);
                let received = self.queue.receive(request).await?;
                self.lock().keep(received);
            }
            let (notices, spent) = self.lock().draw(ask, left);
            if notices.is_empty() {
                break self.lock().deferred.is_empty();
            }
            left = left.saturating_sub(spent);
            self.take(source, notices).await?;
            self.acknowledge().await;
        };
        Ok((self.lock().files.values().cloned().collect(), drained))
    }

    /// Asks the store again for the files left from an earlier cut: they may be gone or changed.
    /// Gives how many it asked for.
    async fn refresh(&self, source: &FileSource) -> Result<usize> {
        let paths: Vec<String> = self.lock().files.keys().cloned().collect();
        let asked = paths.len();
        let found = stat_all(source, paths).await?;
        let log = source.lock();
        let mut state = self.lock();
        for (path, file) in found {
            state.files.remove(&path);
            state.sort(source, &log, path, file);
        }
        Ok(asked)
    }

    /// Sorts the files of `notices` and holds the messages that are about this stream. Nothing
    /// changes when the store fails.
    async fn take(&self, source: &FileSource, notices: Vec<Notice>) -> Result<()> {
        let mut counts = NotificationCounts::default();
        let mut held = Vec::with_capacity(notices.len());
        let mut ask = Vec::new();
        {
            let log = source.lock();
            let state = self.lock();
            // The time of an overwritten file is part of what it is known by: ask the store.
            let by_path = !source.options.allow_overwrites;
            for Notice { receipt, body } in notices {
                counts.received += 1;
                let mut paths = Vec::new();
                // Whether the message is about this stream alone, which may remove it then.
                let mut ours = matches!(&body, NoticeBody::Files(files) if !files.is_empty());
                let files = match body {
                    NoticeBody::Files(files) | NoticeBody::Mixed(files) => files,
                    NoticeBody::Nothing => Vec::new(),
                    NoticeBody::Malformed => {
                        counts.malformed += 1;
                        Vec::new()
                    }
                };
                for file in files {
                    let path = match self.scope.place(&file) {
                        Place::Input(path) if source.is_input(&path) => path,
                        Place::Input(_) | Place::Ignored => {
                            ours = false;
                            counts.ignored += 1;
                            continue;
                        }
                        Place::Refused => {
                            ours = false;
                            counts.refused += 1;
                            continue;
                        }
                    };
                    if by_path && log.seen.contains(&source.path_identity(&path, 0)) {
                        counts.duplicate += 1;
                        continue;
                    }
                    if !(by_path && state.files.contains_key(&path)) {
                        ask.push(path.clone());
                    }
                    paths.push(path);
                }
                paths.sort_unstable();
                paths.dedup();
                if ours {
                    held.push(Held { receipt, paths });
                }
            }
        }
        ask.sort_unstable();
        ask.dedup();
        let found = stat_all(source, ask).await?;
        let log = source.lock();
        let mut state = self.lock();
        for (path, file) in found {
            state.sort(source, &log, path, file);
        }
        state.held.append(&mut held);
        state.counts.received += counts.received;
        state.counts.malformed += counts.malformed;
        state.counts.ignored += counts.ignored;
        state.counts.refused += counts.refused;
        state.counts.duplicate += counts.duplicate;
        Ok(())
    }

    /// After a cut: its entry, if it made one, is in the log. Forgets the files that need no entry
    /// any more, acknowledges their messages, and notes `listing` if the cut made one.
    pub(super) async fn settle(&self, source: &FileSource, listing: Option<Listing>) {
        {
            let log = source.lock();
            let mut state = self.lock();
            if let Some(Listing { at, more }) = listing {
                (state.listed_at, state.more_to_list) = (Some(at), more);
            }
            let mut too_old = 0;
            state
                .files
                .retain(|_, file| match standing(source, &log, file) {
                    Standing::New => true,
                    Standing::Loaded => false,
                    Standing::TooOld => {
                        too_old += 1;
                        false
                    }
                });
            state.counts.too_old += too_old;
        }
        self.acknowledge().await;
        self.lock().failed_removals = 0;
    }

    /// Acknowledges the settled messages. A failure is only counted: the message comes back, and
    /// its files are in the log then. So are messages that are not tried after
    /// [`FAILED_REMOVALS_PER_CUT`] failures.
    async fn acknowledge(&self) {
        let receipts = self.lock().settled();
        for some in receipts.chunks(REMOVALS_PER_CALL) {
            let give_up = self.lock().failed_removals >= FAILED_REMOVALS_PER_CUT;
            let failed = if give_up {
                some.len()
            } else {
                let failed = self.queue.acknowledge(some).await;
                failed.map_or(some.len(), |n| n.min(some.len()))
            };
            let mut state = self.lock();
            state.counts.unacknowledged += failed as u64;
            state.failed_removals = state.failed_removals.saturating_add(failed);
        }
    }
}

impl State {
    /// Keeps `file`, found under `path`, when it is to be loaded, and counts it otherwise.
    fn sort(&mut self, source: &FileSource, log: &Log, path: String, file: Option<FileEntry>) {
        let Some(file) = file else {
            self.counts.missing += 1;
            return;
        };
        match standing(source, log, &file) {
            Standing::New => drop(self.files.insert(path, file)),
            Standing::Loaded => self.counts.duplicate += 1,
            Standing::TooOld => self.counts.too_old += 1,
        }
    }
}

/// What the store has at `paths`.
async fn stat_all(
    source: &FileSource,
    paths: Vec<String>,
) -> Result<Vec<(String, Option<FileEntry>)>> {
    let mut found = Vec::with_capacity(paths.len());
    for chunk in paths.chunks(STATS_AT_ONCE) {
        found.extend(try_join_all(chunk.iter().map(|path| source.store.stat(path))).await?);
    }
    Ok(paths.into_iter().zip(found).collect())
}
