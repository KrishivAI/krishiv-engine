// SPDX-License-Identifier: Apache-2.0
//! Queries that write their rows to a target directory (X12b).
//!
//! The last stage writes the rows to files. Then the intent is saved, the write is committed ([`crate::commit`]), that
//! is saved, and only then does the client hear of it. Once an intent is saved the scheduler has ended the query, so no
//! task of it starts and nothing can fail it: only the commit files say how the write ended. A leader that finds an
//! intent in the log starts there.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

use super::{
    CLIENT_TIMEOUT, Leader, LeaderArgs, Message, Prepared, RESULT_QUEUE, ask, failure, lock,
};
use crate::commit::{self, Attempt, Committed, DataWriter, Intent, STATE_UNKNOWN};
use crate::events::emit;
use crate::flight::{RowSender, end_message, rows_message};
use crate::journal;
use crate::sched::Event;
use crate::session::text;
use crate::{Result, internal};

/// How often a commit with an unknown outcome is tried, and the pause between two tries.
const TRIES: u32 = 5;
const TRY_PAUSE: Duration = Duration::from_millis(200);

/// The points of a commit at which a leader can be told to pause, besides the records.
pub(super) const BEFORE_COMMIT: &str = "before-commit";
pub(super) const AFTER_COMMIT: &str = "after-commit";

/// A write with a saved intent.
pub(super) struct Write {
    key: String,
    target: PathBuf,
    write: String,
    started: Instant,
    rows: RowSender,
}

/// What a commit needs of its leader.
#[derive(Clone)]
pub(super) struct Committer {
    pub(super) args: Arc<LeaderArgs>,
    pub(super) inbox: mpsc::UnboundedSender<Message>,
    pub(super) query: u64,
    pub(super) term: u64,
    pub(super) target: PathBuf,
    pub(super) write: String,
}

fn failed(what: &str, target: &Path, e: &std::io::Error) -> krishiv_common::error::KrishivError {
    internal(format!("{what} {}: {e}", target.display()))
}

impl Committer {
    /// The committer of a query with a target, as the leader starts it.
    pub(super) fn new(leader: &Leader, query: u64, key: &str, into: &str) -> Self {
        Self {
            args: Arc::clone(&leader.args),
            inbox: leader.inbox.clone(),
            query,
            term: leader.term,
            target: PathBuf::from(into),
            write: commit::write_id(key),
        }
    }

    /// A file for the rows. File calls block, so they run where the runtime can move its other work away.
    pub(super) fn file(&self) -> Result<DataWriter> {
        tokio::task::block_in_place(|| DataWriter::new(&self.target, &self.write, self.term))
            .map_err(|e| failed("a data file in", &self.target, &e))
    }

    pub(super) fn add(&self, file: &mut DataWriter, batch: &RecordBatch) -> Result<()> {
        let lines = text(std::slice::from_ref(batch))?;
        tokio::task::block_in_place(|| file.add(&lines))
            .map_err(|e| failed("writing rows to", &self.target, &e))
    }

    /// Makes the file durable; the intent to commit it.
    pub(super) fn intent(&self, file: DataWriter) -> Result<Intent> {
        let ready = tokio::task::block_in_place(|| {
            let file = file.finish()?;
            Ok((commit::head(&self.target)?, file))
        });
        let (base, file) = ready.map_err(|e| failed("finishing the rows in", &self.target, &e))?;
        Ok(Intent {
            query: self.query,
            write: self.write.clone(),
            base,
            files: vec![file],
        })
    }

    /// Stops here if the leader was told to: for good, or for `--pause-ms`.
    async fn pause(&self, at: &str) {
        static SEEN: AtomicU32 = AtomicU32::new(0);
        let Some(pause) = self.args.pause_at.as_ref().filter(|p| p.kind == at) else {
            return;
        };
        if SEEN.fetch_add(1, Ordering::Relaxed) + 1 != pause.nth {
            return;
        }
        let at = format!("{at}:{}", pause.nth);
        emit(
            "paused",
            json!({ "at": at, "query": self.query, "term": self.term }),
        );
        if self.args.pause_ms == 0 {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(Duration::from_millis(self.args.pause_ms)).await;
        emit(
            "goes_on",
            json!({ "at": at, "query": self.query, "term": self.term }),
        );
    }

    /// Commits, and tells the leader how it ended. `saved` says that the intent is in the log, from an earlier leader.
    /// Ends without a word when the leader does not answer: the next one finds the intent.
    pub(super) async fn settle(self, mut intent: Intent, mut saved: bool) {
        let mut fresh = !saved;
        let mut tries = 0;
        let outcome = loop {
            if !saved {
                let asked = intent.clone();
                let answer = ask(&self.inbox, |reply| Message::Intent {
                    intent: asked,
                    reply,
                });
                if answer.await.is_err() {
                    self.told("write_left", json!({ "base": intent.base }));
                    return;
                }
                saved = true;
            }
            self.pause(BEFORE_COMMIT).await;
            let tried = tokio::task::block_in_place(|| {
                commit::attempt(&self.target, &intent, self.term, fresh)
            });
            match tried {
                Ok(Attempt::Committed { version, rows }) => {
                    self.told("write_in", json!({ "version": version, "rows": rows }));
                    self.pause(AFTER_COMMIT).await;
                    break Ok(Committed {
                        query: self.query,
                        version,
                        rows,
                    });
                }
                Ok(Attempt::Moved(head)) => {
                    self.told(
                        "commit_conflict",
                        json!({ "base": intent.base, "head": head }),
                    );
                    // The attempt is known to have failed, but only a saved intent may name another base.
                    intent.base = head;
                    saved = false;
                }
                Ok(Attempt::Unknown(why)) => break Err(format!("{STATE_UNKNOWN}: {why}")),
                Err(e) => {
                    fresh = false;
                    tries += 1;
                    self.told("commit_failed", json!({ "error": e.to_string() }));
                    if tries == TRIES {
                        break Err(format!("{STATE_UNKNOWN}: {e}"));
                    }
                    tokio::time::sleep(TRY_PAUSE).await;
                }
            }
        };
        let _ = self.inbox.send(Message::Settled {
            query: self.query,
            outcome,
        });
    }

    fn told(&self, event: &str, mut fields: serde_json::Value) {
        fields["query"] = self.query.into();
        fields["write"] = self.write.as_str().into();
        fields["term"] = self.term.into();
        emit(event, fields);
    }
}

/// The one row that a client gets for its write: the version and the rows in it.
fn answer(done: &Committed) -> std::result::Result<arrow_flight::FlightData, Status> {
    let column = |n: u64| {
        let n = i64::try_from(n).unwrap_or(i64::MAX);
        Arc::new(Int64Array::from(vec![n])) as _
    };
    let batch = RecordBatch::try_from_iter([
        ("version", column(done.version)),
        ("rows", column(done.rows)),
    ])
    .map_err(|e| Status::internal(format!("the answer to a write: {e}")))?;
    rows_message(0, &batch)
}

/// Sends the end of a write to its client.
fn send(rows: RowSender, outcome: std::result::Result<Committed, String>) {
    tokio::spawn(async move {
        let messages = match outcome {
            Ok(done) => vec![answer(&done), Ok(end_message(0))],
            Err(error) => vec![Err(failure(&error))],
        };
        for message in messages {
            if rows.send_timeout(message, CLIENT_TIMEOUT).await.is_err() {
                return;
            }
        }
    });
}

impl Leader {
    /// Saves an intent; after its first one the query has no tasks and cannot fail. A dropped `reply` says no.
    pub(super) fn intent(&mut self, intent: Intent, reply: oneshot::Sender<()>) {
        let query = intent.query;
        if !self.writes.contains_key(&query) {
            let Some(q) = self.queries.get(&query).filter(|q| q.error.is_none()) else {
                return;
            };
            let write = Write {
                key: q.prepared.key.clone(),
                target: PathBuf::from(&q.prepared.submit.into),
                write: intent.write.clone(),
                started: q.started,
                rows: q.rows.clone(),
            };
            self.writes.insert(query, write);
        }
        self.write(journal::Record::Intent(intent));
        if self.queries.contains_key(&query) {
            self.step(Event::Finished { query });
        }
        self.after(move |_| {
            let _ = reply.send(());
        });
    }

    /// A commit is known to be in, or its outcome cannot be known.
    pub(super) fn settled(&mut self, query: u64, outcome: std::result::Result<Committed, String>) {
        if let Ok(done) = &outcome {
            self.write(journal::Record::Committed(*done));
        }
        self.after(move |leader| leader.end_write(query, outcome));
    }

    fn end_write(&mut self, query: u64, outcome: std::result::Result<Committed, String>) {
        if !self.writes.contains_key(&query) {
            return;
        }
        self.write(journal::Record::Ended(query));
        let Some(w) = self.writes.get(&query) else {
            return;
        };
        emit(
            "query_done",
            json!({
                "query": query, "key": w.key, "term": self.term, "error": outcome.as_ref().err(), "write": w.write,
                "version": outcome.as_ref().ok().map(|d| d.version), "seconds": w.started.elapsed().as_secs_f64(),
            }),
        );
        self.after(move |leader| {
            let Some(w) = leader.writes.remove(&query) else {
                return;
            };
            if let Ok(done) = &outcome {
                leader.commits.insert(w.key.clone(), *done);
                clean(&w.target, &w.write);
            }
            leader.ended.push_back((Instant::now(), w.key));
            send(w.rows, outcome);
        });
    }

    /// Goes on with a write whose intent an earlier leader saved.
    pub(super) fn resume_write(
        &mut self,
        key: String,
        into: &str,
        intent: Intent,
        committed: Option<Committed>,
    ) {
        let query = intent.query;
        let (rows, receiver) = mpsc::channel(RESULT_QUEUE);
        lock(&self.results.0).insert(key.clone(), receiver);
        let committer = Committer::new(self, query, &key, into);
        let write = Write {
            key,
            target: committer.target.clone(),
            write: intent.write.clone(),
            started: Instant::now(),
            rows,
        };
        self.writes.insert(query, write);
        self.after(move |leader| match committed {
            Some(done) => leader.end_write(query, Ok(done)),
            None => {
                tokio::spawn(committer.settle(intent, true));
            }
        });
    }

    /// Answers a client that asks again about a write that ended: its first answer may be lost.
    pub(super) fn answer_again(&self, query: u64, prepared: &Prepared) {
        let runs = self.queries.contains_key(&query) || self.writes.contains_key(&query);
        let mut results = lock(&self.results.0);
        if prepared.submit.into.is_empty() || runs || results.contains_key(&prepared.key) {
            return;
        }
        let (rows, receiver) = mpsc::channel(RESULT_QUEUE);
        results.insert(prepared.key.clone(), receiver);
        let outcome = self.commits.get(&prepared.key).copied().ok_or_else(|| {
            format!(
                "{STATE_UNKNOWN}: the write ended without a known commit, and its error is gone"
            )
        });
        send(rows, outcome);
    }

    /// Deletes the files of a query that ended before its first intent, once its end is saved.
    pub(super) fn drop_files(&mut self, key: &str, into: &str) {
        if !into.is_empty() {
            let (target, write) = (PathBuf::from(into), commit::write_id(key));
            self.after(move |_| clean(&target, &write));
        }
    }
}

/// Deletes what a write that is over left behind. A failure leaves litter and nothing else.
fn clean(target: &Path, write: &str) {
    if !target.is_dir() {
        return;
    }
    match tokio::task::block_in_place(|| commit::clean(target, write)) {
        Ok(files) => emit("write_cleaned", json!({ "write": write, "files": files })),
        Err(e) => emit(
            "write_not_cleaned",
            json!({ "write": write, "error": e.to_string() }),
        ),
    }
}

/// What is wrong with a query's target, if anything.
pub(super) fn check_target(into: &str) -> Result<()> {
    if into.is_empty() {
        return Ok(());
    }
    if !Path::new(into).is_absolute() {
        return Err(internal(format!(
            "the target {into:?} is not an absolute path"
        )));
    }
    // A leader of version 1 could not read the records of a commit.
    if crate::version::active() < 2 {
        return Err(internal(crate::version::refused(
            crate::version::FEATURE,
            "writes need active version 2",
        )));
    }
    Ok(())
}
