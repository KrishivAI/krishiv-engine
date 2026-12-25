// SPDX-License-Identifier: Apache-2.0
//! An exactly-once sink over plain files: a transaction is two staged files, a commit renames them into `out/` and
//! then records the group in one `mark` file. Two broken variants show that the test notices duplicates and losses.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_stream::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, StreamTaskContext, TxnPayload, WriterId,
};
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::kill::{Point, Trap};

/// The state partitions of the query, each with its own output file.
pub(crate) const PARTITIONS: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Follows the contract.
    Correct,
    /// Ignores its mark and appends every time.
    NaiveAppend,
    /// Does not commit what a start asks it to commit again.
    SkipsRecovered,
}

#[derive(Debug)]
pub(crate) struct FileSink {
    pub(crate) root: PathBuf,
    pub(crate) mode: Mode,
    pub(crate) writer: WriterId,
    pub(crate) trap: Trap,
}

pub(crate) fn sink_id() -> SinkId {
    SinkId::parse("files").unwrap()
}

/// The start of a staged file's name; the partition follows.
pub(crate) fn staged_prefix(generation: u32, epoch: u64, writer: WriterId) -> String {
    format!("g{generation}-e{epoch}-w{}-", writer.hex())
}

/// The generation, the epoch and the writer in a staged file's name.
fn staged_by(name: &str) -> (u32, u64, &str) {
    let mut parts = name.split('-');
    let generation = parts.next().unwrap().strip_prefix('g').unwrap();
    let epoch = parts.next().unwrap().strip_prefix('e').unwrap();
    let writer = parts.next().unwrap().strip_prefix('w').unwrap();
    (generation.parse().unwrap(), epoch.parse().unwrap(), writer)
}

pub(crate) fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

impl FileSink {
    fn staged(&self, prefix: &str, partition: u32) -> PathBuf {
        self.root
            .join("staged")
            .join(format!("{prefix}p{partition}"))
    }

    /// What a task's writer does at the barrier: `output` has one list of rows per partition.
    pub(crate) fn stage(
        &self,
        generation: u32,
        epoch: EpochId,
        output: &[Vec<String>],
    ) -> PreparedTxn {
        let prefix = staged_prefix(generation, epoch.0, self.writer);
        for (partition, rows) in (0..).zip(output) {
            let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
            fs::write(self.staged(&prefix, partition), text).unwrap();
        }
        PreparedTxn {
            sink_id: sink_id(),
            epoch,
            generation,
            format_version: 1,
            has_file_actions: true,
            payload: TxnPayload::Staged(prefix.into()),
        }
    }

    fn mark(&self) -> Option<u64> {
        match fs::read_to_string(self.root.join("mark")) {
            Ok(text) => Some(text.parse().unwrap()),
            Err(e) => {
                assert_eq!(e.kind(), ErrorKind::NotFound);
                None
            }
        }
    }

    fn publish(&self, txn: &PreparedTxn, c: u64) {
        let out = self.root.join("out");
        let TxnPayload::Staged(prefix) = &txn.payload else {
            panic!("this sink stages files");
        };
        for partition in 0..PARTITIONS {
            let from = self.staged(prefix, partition);
            let name = format!("e{}-p{partition}", txn.epoch.0);
            if self.mode == Mode::NaiveAppend {
                let copy = names(&out).len();
                fs::copy(from, out.join(format!("{name}-{copy}"))).unwrap();
            } else if let Err(e) = fs::rename(from, out.join(&name)) {
                // An earlier process renamed it and died before the mark.
                assert_eq!(e.kind(), ErrorKind::NotFound);
                assert!(out.join(&name).exists(), "{name} is neither staged nor out");
            }
            if partition == 0 {
                self.trap.at(Point::BetweenRenames, c);
            }
        }
    }
}

impl StreamSink for FileSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, _: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        unreachable!("the test's task stages its output itself")
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        Box::pin(async move {
            let c = key.c.0;
            if key.recovered && self.mode == Mode::SkipsRecovered {
                return Ok(StreamCommitOutcome::Committed);
            }
            let mark = if self.mode == Mode::NaiveAppend {
                None
            } else {
                self.mark()
            };
            if mark >= Some(c) {
                return Ok(StreamCommitOutcome::NoOp);
            }
            self.trap.at(Point::BeforeRename, c);
            for txn in txns.iter().filter(|txn| Some(txn.epoch.0) > mark) {
                self.publish(txn, c);
            }
            self.trap.at(Point::AfterRenames, c);
            let tmp = self.root.join("mark.tmp");
            fs::write(&tmp, c.to_string()).unwrap();
            fs::rename(tmp, self.root.join("mark")).unwrap();
            self.trap.at(Point::AfterMark, c);
            Ok(StreamCommitOutcome::Committed)
        })
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        Box::pin(async move {
            self.trap.at(Point::BeforeRecover, 0);
            let dir = self.root.join("staged");
            let mut left = LeftStaged::default();
            for name in names(&dir) {
                let (g, e, writer) = staged_by(&name);
                if !cleanup.writers.iter().any(|w| w.hex() == writer) {
                    left.files += 1;
                    left.bytes += fs::metadata(dir.join(name)).unwrap().len();
                    continue;
                }
                let protected = cleanup.floor.is_some_and(|(fg, fe)| g <= fg && e <= fe.0)
                    || cleanup
                        .keep
                        .iter()
                        .any(|t| (t.generation, t.epoch.0) == (g, e));
                if g < cleanup.generation
                    && Some(EpochId(e)) > cleanup.committed_through
                    && !protected
                {
                    fs::remove_file(dir.join(name)).unwrap();
                }
            }
            self.trap.at(Point::AfterRecover, 0);
            Ok(left)
        })
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async { Ok(()) })
    }
}
