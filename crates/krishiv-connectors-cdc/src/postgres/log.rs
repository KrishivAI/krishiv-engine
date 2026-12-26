// SPDX-License-Identifier: Apache-2.0
//! The finished segments the tables of a slot still need, and what each table can read of them.
//!
//! The feed's driver appends and the tables look; nothing here waits or does I/O, except [`Log::covers`].

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow_schema::{FieldRef, SchemaRef};
use krishiv_connector_sdk::ReadLimit;
use tokio::sync::watch;

use super::Lsn;
use super::feed::{Delivery, FeedError, StopReason};
use super::rows::{ColumnMapping, Fit, fit};
use super::segment::{Part, PartFile};

/// Why no more segments come.
#[derive(Debug, thiserror::Error)]
pub enum Ended {
    /// Reading the slot failed.
    #[error("reading the replication slot failed")]
    Feed(#[from] FeedError),
    /// The server ended the stream.
    #[error("the Postgres server shut down")]
    Server,
    /// The future that reads the slot was dropped.
    #[error("the task that reads the replication slot was stopped")]
    Dropped,
}

/// Why a table cannot be read on from a position.
#[derive(Debug, Clone)]
pub(super) enum Halt {
    /// The log starts after the position.
    Gap { from: Lsn },
    /// The table has columns the query does not read yet; the schema has them too.
    NewColumns(SchemaRef),
    /// The table lacks columns the query reads, and has these that it does not read.
    Gone {
        columns: Vec<String>,
        new: Vec<FieldRef>,
    },
    /// The table has a column of the query and the one it is mapped to.
    Both { column: String, target: String },
    /// A column has another type than the query reads.
    OtherType {
        column: String,
        file: String,
        query: String,
    },
    /// The table stopped at `at`.
    Stopped {
        at: Lsn,
        reason: Option<Arc<StopReason>>,
    },
    /// Nothing more comes.
    Ended(Arc<Ended>),
}

#[derive(Debug)]
struct Held {
    end: Lsn,
    parts: Vec<Part>,
}

#[derive(Debug)]
struct State {
    /// The log covers the changes after this position,
    from: Lsn,
    /// up to this one.
    end: Lsn,
    segments: VecDeque<Held>,
    /// The tables that may still read, and the position up to which each needs nothing any more.
    needs: BTreeMap<u32, Option<Lsn>>,
    stopped: BTreeMap<u32, (Lsn, Option<Arc<StopReason>>)>,
    ended: Option<Arc<Ended>>,
}

impl State {
    fn stopped_before(&self, table: u32, position: Lsn) -> Option<Halt> {
        self.stopped
            .get(&table)
            .filter(|(at, _)| *at < position)
            .map(|(at, reason)| Halt::Stopped {
                at: *at,
                reason: reason.clone(),
            })
    }

    fn check_start(&self, start: Lsn) -> Result<(), Halt> {
        if start < self.from {
            return Err(Halt::Gap { from: self.from });
        }
        Ok(())
    }

    /// The position up to which no table needs a file.
    fn unneeded(&self) -> Lsn {
        self.needs
            .iter()
            .filter_map(|(table, done)| {
                let done = done.unwrap_or(self.from);
                let finished = self.stopped.get(table).is_some_and(|(at, _)| *at <= done);
                (!finished).then_some(done)
            })
            .min()
            .unwrap_or(self.end)
    }
}

/// The log of one run of the reader.
#[derive(Debug)]
pub(super) struct Log {
    state: watch::Sender<State>,
}

impl Log {
    /// An empty log that starts at `from`, for `tables`.
    pub(super) fn new(from: Lsn, tables: impl IntoIterator<Item = u32>) -> Self {
        Self {
            state: watch::Sender::new(State {
                from,
                end: from,
                segments: VecDeque::new(),
                needs: tables.into_iter().map(|t| (t, None)).collect(),
                stopped: BTreeMap::new(),
                ended: None,
            }),
        }
    }

    /// Appends a segment.
    pub(super) fn push(&self, delivery: Delivery) {
        let Delivery {
            segment,
            mut reasons,
        } = delivery;
        self.state.send_modify(|state| {
            for (table, at) in segment.stopped {
                let reason = reasons.remove(&table).map(Arc::new);
                state.stopped.entry(table).or_insert((at, reason));
            }
            state.end = segment.end;
            match state.segments.back_mut() {
                // An idle server sends only positions: they must not pile up.
                Some(last) if last.parts.is_empty() && segment.parts.is_empty() => {
                    last.end = segment.end;
                }
                _ => state.segments.push_back(Held {
                    end: segment.end,
                    parts: segment.parts,
                }),
            }
        });
    }

    /// Records why no more segments come; the first reason stays.
    pub(super) fn finish(&self, why: Ended) {
        self.state.send_if_modified(|state| {
            let first = state.ended.is_none();
            if first {
                state.ended = Some(Arc::new(why));
            }
            first
        });
    }

    /// The end of the newest segment.
    pub(super) fn end(&self) -> Lsn {
        self.state.borrow().end
    }

    /// Why no more segments come.
    pub(super) fn ended(&self) -> Option<Arc<Ended>> {
        self.state.borrow().ended.clone()
    }

    /// How many segments there are, and the size of their files.
    pub(super) fn size(&self) -> (usize, u64) {
        let state = self.state.borrow();
        let files = state.segments.iter().flat_map(|s| &s.parts);
        (state.segments.len(), files.map(|p| p.file.size).sum())
    }

    /// Whether `table` has not said yet from where it reads.
    pub(super) fn is_new(&self, table: u32) -> bool {
        matches!(self.state.borrow().needs.get(&table), Some(None))
    }

    /// `table` needs nothing up to `position` any more.
    pub(super) fn passed(&self, table: u32, position: Lsn) {
        self.state.send_if_modified(|state| {
            if let Some(done) = state.needs.get_mut(&table) {
                *done = (*done).max(Some(position));
            }
            false
        });
    }

    /// `table` is not read any more.
    pub(super) fn leave(&self, table: u32) {
        self.state.send_if_modified(|state| {
            state.needs.remove(&table);
            false
        });
    }

    /// Takes the segments that no table needs out of the log, and returns their files.
    pub(super) fn release(&self) -> Vec<PartFile> {
        let mut files = Vec::new();
        self.state.send_if_modified(|state| {
            let unneeded = state.unneeded();
            while let Some(segment) = state.segments.pop_front_if(|s| s.end <= unneeded) {
                state.from = segment.end;
                files.extend(segment.parts.into_iter().map(|p| p.file));
            }
            false
        });
        files
    }

    /// How far `table` can be read from `start` within `limit`: the end of a segment, of the table's changes
    /// with the columns in `query`, or `start` when there is nothing new.
    ///
    /// The first segment with changes of the table is taken whole, even over the limit.
    pub(super) fn latest(
        &self,
        table: u32,
        query: &SchemaRef,
        mapping: &ColumnMapping,
        start: Lsn,
        limit: &ReadLimit,
    ) -> Result<Lsn, Halt> {
        let state = self.state.borrow();
        state.check_start(start)?;
        let mut reached = start;
        let mut taken = Taken::default();
        for segment in state.segments.iter().filter(|s| s.end > start) {
            let parts = segment.parts.iter();
            let parts = parts.filter(|p| p.table == table && p.file.to > start);
            let before = taken;
            let mut halt: Option<(Lsn, Halt)> = None;
            for part in parts {
                if let Err(why) = readable(part, query, mapping) {
                    halt = Some((part.file.from, why));
                    break;
                }
                taken.add(&part.file);
            }
            if before.files > 0 && taken.files > before.files && taken.exceeds(limit) {
                return Ok(reached);
            }
            if let Some((at, why)) = halt {
                return if at.max(reached) > start {
                    Ok(at.max(reached))
                } else {
                    Err(why)
                };
            }
            if let Some(why) = state.stopped_before(table, segment.end) {
                let Halt::Stopped { at, .. } = why else {
                    return Err(why);
                };
                return if at > start { Ok(at) } else { Err(why) };
            }
            reached = segment.end;
        }
        if reached == start {
            // The segment with the stop can be gone, when the table had read up to it.
            if let Some((at, reason)) = state.stopped.get(&table).filter(|(at, _)| *at <= start) {
                return Err(Halt::Stopped {
                    at: *at,
                    reason: reason.clone(),
                });
            }
            if let Some(why) = &state.ended {
                return Err(Halt::Ended(Arc::clone(why)));
            }
        }
        Ok(reached)
    }

    /// Waits until the log reaches `to`, or never will.
    pub(super) async fn covers(&self, to: Lsn) -> Result<(), Halt> {
        let mut state = self.state.subscribe();
        let state = state
            .wait_for(|s| s.end >= to || s.ended.is_some())
            .await
            // The sender is `self`.
            .map_err(|_| Halt::Ended(Arc::new(Ended::Dropped)))?;
        match &state.ended {
            Some(why) if state.end < to => Err(Halt::Ended(Arc::clone(why))),
            _ => Ok(()),
        }
    }

    /// The files with changes of `table` in `(from, to]`, which the log must cover.
    pub(super) fn files(
        &self,
        table: u32,
        query: &SchemaRef,
        mapping: &ColumnMapping,
        from: Lsn,
        to: Lsn,
    ) -> Result<Vec<PartFile>, Halt> {
        let state = self.state.borrow();
        if from >= to {
            return Ok(Vec::new());
        }
        state.check_start(from)?;
        if let Some(why) = state.stopped_before(table, to) {
            return Err(why);
        }
        let parts = state.segments.iter().flat_map(|s| &s.parts);
        parts
            .filter(|p| p.table == table && p.file.to > from && p.file.from < to)
            .map(|p| readable(p, query, mapping).map(|()| p.file.clone()))
            .collect()
    }
}

fn readable(part: &Part, query: &SchemaRef, mapping: &ColumnMapping) -> Result<(), Halt> {
    match fit(part.schema.rows(), query, mapping) {
        Fit::Fits => Ok(()),
        Fit::NewColumns(merged) => Err(Halt::NewColumns(merged)),
        Fit::Gone { columns, new } => Err(Halt::Gone { columns, new }),
        Fit::Both { column, target } => Err(Halt::Both { column, target }),
        Fit::OtherType {
            column,
            file,
            query,
        } => Err(Halt::OtherType {
            column,
            file,
            query,
        }),
    }
}

/// What a read has so far.
#[derive(Debug, Clone, Copy, Default)]
struct Taken {
    rows: u64,
    files: u64,
    bytes: u64,
}

impl Taken {
    fn add(&mut self, file: &PartFile) {
        self.rows += file.rows;
        self.files += 1;
        self.bytes += file.size;
    }

    fn exceeds(self, limit: &ReadLimit) -> bool {
        match limit {
            ReadLimit::All => false,
            ReadLimit::MaxRows(max) => self.rows > *max,
            ReadLimit::MaxFiles(max) => self.files > *max,
            ReadLimit::MaxBytes(max) => self.bytes > *max,
            ReadLimit::Composite(limits) => limits.iter().any(|l| self.exceeds(l)),
            // A limit that this version does not know does not hold anything back.
            _ => false,
        }
    }
}

#[cfg(test)]
#[path = "log_tests.rs"]
mod tests;
