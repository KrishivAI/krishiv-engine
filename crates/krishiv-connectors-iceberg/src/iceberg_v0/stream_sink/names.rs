// SPDX-License-Identifier: Apache-2.0
//! The names of the files that a streaming query stages, and which of them a restart may delete.
//!
//! A file's write id is `s<query>-g<generation>-e<epoch>-w<writer>-<sink>`. The epoch in it is a
//! lower bound of the file's own: a task opens a file before it knows which epoch the rows end in.

use std::collections::BTreeSet;

use krishiv_stream::WriterId;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

/// Who staged a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Staged {
    pub(super) generation: u32,
    /// No rows of an epoch before this one are in the file.
    pub(super) epoch: u64,
    /// The writer's id in hex.
    pub(super) writer: String,
}

impl Staged {
    /// The write id for the files of `sink` in `query`.
    pub(super) fn write_id(&self, query: QueryId, sink: &SinkId) -> String {
        format!(
            "{}{}-e{}-w{}-{}",
            prefix(query),
            self.generation,
            self.epoch,
            self.writer,
            sink.as_str()
        )
    }

    /// Reads the name of a data file; `None` when `sink` of `query` did not stage it.
    pub(super) fn parse(name: &str, query: QueryId, sink: &SinkId) -> Option<Self> {
        let (name, format) = name.rsplit_once('.')?;
        // The table's `write.format.default` at the time of the write.
        matches!(format, "parquet" | "avro" | "orc").then_some(())?;
        let (stem, number) = name.rsplit_once('-')?;
        if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let marker = format!("-{}", prefix(query));
        let (_, rest) = stem.split_once(&marker)?;
        let (generation, rest) = rest.split_once("-e")?;
        let (epoch, rest) = rest.split_once("-w")?;
        let (writer, of) = rest.split_once('-')?;
        let hex = writer.len() == 32 && writer.bytes().all(|b| b.is_ascii_hexdigit());
        (hex && of == sink.as_str()).then_some(())?;
        Some(Self {
            generation: generation.parse().ok()?,
            epoch: epoch.parse().ok()?,
            writer: writer.to_owned(),
        })
    }
}

fn prefix(query: QueryId) -> String {
    format!("s{:032x}-g", query.0)
}

/// Which staged files a restart may delete.
pub(super) struct Sweep<'a> {
    /// The generation that restarts: only files of older ones go.
    pub(super) generation: u32,
    /// The newest epoch that may be in the table.
    pub(super) committed_through: Option<u64>,
    /// The generation and epoch through which older manifests may still name files.
    pub(super) floor: Option<(u32, EpochId)>,
    /// The locations that the restart commits.
    pub(super) keep: BTreeSet<&'a str>,
    /// The writers of this checkpoint, in hex.
    pub(super) writers: BTreeSet<String>,
}

impl Sweep<'_> {
    /// Whether the file at `location` is certainly in no snapshot and in no usable manifest.
    pub(super) fn deletes(&self, location: &str, file: &Staged) -> bool {
        let below_floor = self
            .floor
            .is_some_and(|(g, e)| file.generation <= g && file.epoch <= e.0);
        file.generation < self.generation
            && self.committed_through.is_none_or(|c| file.epoch > c)
            && !below_floor
            && self.writers.contains(&file.writer)
            && !self.keep.contains(location)
    }
}

/// The hex form of `writers`, as the names carry it.
pub(super) fn hex_ids<'a>(writers: impl IntoIterator<Item = &'a WriterId>) -> BTreeSet<String> {
    writers.into_iter().map(|w| w.hex()).collect()
}

#[cfg(test)]
mod tests;
