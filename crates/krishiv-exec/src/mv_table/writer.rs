// SPDX-License-Identifier: Apache-2.0
//! The writer in a sink's commit mark (commit protocol §7.2 "The writer in the mark"): which
//! run of the query wrote the newest commit. Two runs that started from one checkpoint (a
//! restored copy and the original) carry the same [`SinkMark`], so the epoch alone cannot tell
//! a replay from the other run's commit; [`SinkLineage::admit`] can.

use std::fmt;

use krishiv_common::error::{KrishivError, KrishivSinkWriterConflict};
use krishiv_kernels::hash::routing::xxh64;

use super::SinkMark;
use crate::Result;
use crate::error::internal;

/// Iceberg snapshot-summary key, and Delta `commitInfo.tags` key, holding the text form of the
/// [`SinkWriter`].
pub const SINK_WRITER: &str = "krishiv.writer";

/// The version prefix of the text form.
const TEXT_VERSION: &str = "v1:";

/// The cluster id of a run that has none.
const NO_CLUSTER: &str = "-";

/// One run of a query as a sink's commit names it: the cluster, the incarnation of the query
/// on it and the generation of the incarnation's driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkWriter {
    cluster_id: String,
    incarnation: u64,
    generation: u32,
}

impl SinkWriter {
    /// A writer; `cluster_id` is `None` while the run has no cluster id. An id holds only
    /// `[A-Za-z0-9_-]`, 1 to 64 characters, and is not `-` alone (the text of "none").
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an id that breaks those rules: ids are engine-made.
    pub fn new(cluster_id: Option<&str>, incarnation: u64, generation: u32) -> Result<Self> {
        if cluster_id.is_some_and(|id| id == NO_CLUSTER || !valid_cluster(id)) {
            return Err(internal(format!(
                "the cluster id of a sink writer is not valid: {cluster_id:?}"
            )));
        }
        Ok(Self {
            cluster_id: cluster_id.unwrap_or(NO_CLUSTER).to_owned(),
            incarnation,
            generation,
        })
    }

    /// The text form, `v1:<cluster id>/<incarnation>/<generation>`.
    #[must_use]
    pub fn to_text(&self) -> String {
        format!("{TEXT_VERSION}{self}")
    }

    /// The writer a text form names; `None` for any other text, a newer version's included.
    #[must_use]
    pub fn from_text(text: &str) -> Option<Self> {
        let mut parts = text.strip_prefix(TEXT_VERSION)?.split('/');
        let (cluster_id, incarnation, generation) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || !valid_cluster(cluster_id) {
            return None;
        }
        let writer = Self {
            cluster_id: cluster_id.to_owned(),
            incarnation: incarnation.parse().ok()?,
            generation: generation.parse().ok()?,
        };
        // One spelling per writer: no sign, no leading zero.
        (writer.to_text() == text).then_some(writer)
    }

    /// The Delta `txn` version that stands for this writer. The high 31 bits (below the sign)
    /// are the top 31 bits of xxHash64 (seed 0) over `<cluster id>/<incarnation>`, the low 32
    /// bits the generation. On-disk format: never change it.
    #[must_use]
    pub fn delta_stamp(&self) -> i64 {
        (self.run_hash() << 32) | i64::from(self.generation)
    }

    fn run_hash(&self) -> i64 {
        let run = format!("{}/{}", self.cluster_id, self.incarnation);
        // 31 bits are left, so the conversion cannot fail.
        i64::try_from(xxh64(run.as_bytes()) >> 33).unwrap_or(i64::MAX)
    }

    fn same_run(&self, other: &Self) -> bool {
        self.cluster_id == other.cluster_id && self.incarnation == other.incarnation
    }
}

impl fmt::Display for SinkWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}",
            self.cluster_id, self.incarnation, self.generation
        )
    }
}

fn valid_cluster(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The writer a table's newest commit of a sink names, as its format stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoredWriter {
    /// A text form ([`SINK_WRITER`] in an Iceberg summary), readable or not.
    Text(String),
    /// A Delta `txn` version ([`SinkWriter::delta_stamp`]).
    DeltaStamp(i64),
}

impl StoredWriter {
    /// Whether this is `run` at its generation or an earlier one.
    fn is_run_up_to(&self, run: &SinkWriter) -> bool {
        match self {
            Self::Text(text) => SinkWriter::from_text(text)
                .is_some_and(|w| w.same_run(run) && w.generation <= run.generation),
            // Equal high halves and a low half not above: a stamp of the same run hash.
            Self::DeltaStamp(stamp) => stamp >> 32 == run.run_hash() && *stamp <= run.delta_stamp(),
        }
    }
}

impl fmt::Display for StoredWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(text) => f.write_str(text),
            Self::DeltaStamp(stamp) => write!(
                f,
                "stamp {stamp} (generation {})",
                stamp & i64::from(u32::MAX)
            ),
        }
    }
}

/// The committing run and the runs it took the sink over from, each at the highest generation
/// it is known to have reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkLineage {
    current: SinkWriter,
    ancestors: Vec<SinkWriter>,
}

impl SinkLineage {
    /// The lineage of a run that took over from no other.
    #[must_use]
    pub fn new(current: SinkWriter) -> Self {
        Self {
            current,
            ancestors: Vec::new(),
        }
    }

    /// Adds a run this one took over from, at its highest known generation. The committing run
    /// itself is no ancestor: a higher generation of it supersedes this driver, so the entry
    /// is left out.
    #[must_use]
    pub fn with_ancestor(mut self, ancestor: SinkWriter) -> Self {
        if ancestor.same_run(&self.current) {
            return self;
        }
        match self.ancestors.iter_mut().find(|a| a.same_run(&ancestor)) {
            Some(known) => known.generation = known.generation.max(ancestor.generation),
            None => self.ancestors.push(ancestor),
        }
        self
    }

    /// The committing run.
    #[must_use]
    pub fn current(&self) -> &SinkWriter {
        &self.current
    }

    /// Admits a commit of `mark` onto a table whose newest commit of it names `stored`.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_CONFLICT` when `stored` is no run of this lineage, a later
    /// generation of one, or not readable. Permanent: a retry meets the same writer.
    pub fn admit(&self, mark: &SinkMark, table: &str, stored: &StoredWriter) -> Result<()> {
        if std::iter::once(&self.current)
            .chain(&self.ancestors)
            .any(|run| stored.is_run_up_to(run))
        {
            return Ok(());
        }
        Err(KrishivError::from(KrishivSinkWriterConflict {
            sink: mark.to_string(),
            table: table.to_owned(),
            stored: stored.to_string(),
            writer: self.current.to_text(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer(cluster: Option<&str>, incarnation: u64, generation: u32) -> SinkWriter {
        SinkWriter::new(cluster, incarnation, generation).expect("valid writer")
    }

    fn mark() -> SinkMark {
        SinkMark::new("8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f", "s").expect("valid mark")
    }

    /// Both stored forms of `w` get the same answer from `lineage`.
    fn admits(lineage: &SinkLineage, w: &SinkWriter) -> bool {
        let answers = [
            StoredWriter::Text(w.to_text()),
            StoredWriter::DeltaStamp(w.delta_stamp()),
        ]
        .map(|s| lineage.admit(&mark(), "t", &s).is_ok());
        assert_eq!(answers[0], answers[1], "{w}");
        answers[0]
    }

    /// Stamps in tables' logs: the numbers come from an xxHash64 written apart from this crate
    /// (xxhash.com's test vectors), so a change of the format fails here.
    #[test]
    fn the_delta_stamp_is_a_fixed_format() {
        let uuid = "0f8fad5b-d9cb-469f-a165-70867728950e";
        for (w, stamp) in [
            (writer(Some("prod-eu"), 7, 2), 1_904_431_637_697_921_026),
            (
                writer(Some(uuid), u64::MAX, u32::MAX),
                5_728_832_348_129_067_007,
            ),
        ] {
            assert_eq!(w.delta_stamp(), stamp, "{w}");
        }
    }

    #[test]
    fn the_text_form_round_trips_and_nothing_else_reads() {
        for w in [
            writer(None, 0, 0),
            writer(Some("c-1_A"), u64::MAX, u32::MAX),
        ] {
            assert_eq!(SinkWriter::from_text(&w.to_text()), Some(w));
        }
        assert_eq!(writer(None, 3, 4).to_text(), "v1:-/3/4");
        for text in [
            "",
            "v1:",
            "-/3/4",
            "v2:-/3/4",
            "v1:-/3",
            "v1:-/3/4/5",
            "v1:/3/4",
            "v1:-/+3/4",
            "v1:-/03/4",
            "v1:-/3/4294967296",
            "v1:a.b/3/4",
        ] {
            assert_eq!(SinkWriter::from_text(text), None, "{text}");
        }
    }

    #[test]
    fn a_cluster_id_outside_the_set_is_refused() {
        for id in ["", "-", "a/b", "a b"] {
            assert!(SinkWriter::new(Some(id), 0, 0).is_err(), "{id}");
        }
        assert!(SinkWriter::new(Some(&"a".repeat(65)), 0, 0).is_err());
    }

    #[test]
    fn a_lineage_admits_its_runs_up_to_their_generation() {
        let lineage = SinkLineage::new(writer(Some("b"), 2, 5))
            .with_ancestor(writer(Some("a"), 1, 3))
            .with_ancestor(writer(Some("a"), 1, 7))
            .with_ancestor(writer(Some("a"), 1, 4));
        for (w, admitted) in [
            (writer(Some("b"), 2, 0), true),
            (writer(Some("b"), 2, 5), true),
            // This driver is the superseded one.
            (writer(Some("b"), 2, 6), false),
            (writer(Some("a"), 1, 7), true),
            // The ancestor went on after the takeover.
            (writer(Some("a"), 1, 8), false),
            (writer(Some("a"), 2, 1), false),
            (writer(None, 2, 1), false),
        ] {
            assert_eq!(admits(&lineage, &w), admitted, "{w}");
        }
    }

    #[test]
    fn the_committing_run_is_not_its_own_ancestor() {
        let lineage = SinkLineage::new(writer(None, 1, 2)).with_ancestor(writer(None, 1, 9));
        assert!(!admits(&lineage, &writer(None, 1, 3)));
    }

    #[test]
    fn an_unreadable_writer_is_refused_with_both_writers_named() {
        let lineage = SinkLineage::new(writer(Some("b"), 2, 5));
        for stored in [
            StoredWriter::Text("v2:b/2/5".to_owned()),
            StoredWriter::DeltaStamp(-1),
        ] {
            let e = lineage
                .admit(&mark(), "lake.t", &stored)
                .expect_err("refused");
            assert_eq!(e.error_class().name(), "KRISHIV_SINK_WRITER_CONFLICT");
            let text = e.to_string();
            for part in [&stored.to_string(), "v1:b/2/5", "lake.t"] {
                assert!(text.contains(part), "{part}: {text}");
            }
        }
    }
}
