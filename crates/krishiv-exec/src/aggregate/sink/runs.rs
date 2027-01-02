// SPDX-License-Identifier: Apache-2.0
//! Writing spill runs from row tables: one run of partition files per
//! level, resumable after a refused writer, and the run timing counters.

use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use krishiv_memory::{SpillError, SpillFile, SpillWriter};

use super::{Run, Spiller, bump, row_chunks, spill_chunk};
use crate::aggregate::rowtable::RowTable;
use crate::error::{Result, internal};

impl Spiller {
    /// Writes the rows that each source's filter keeps as one run of
    /// partition files at `level`: per partition file, the sources in
    /// order (their merge order; blocking I/O). The sources mix driver
    /// partitions, so the run keeps its insertion order.
    ///
    /// `files` holds the run's partition files so far: partitions already
    /// written are skipped, so a run that stopped (its writer refused) is
    /// resumed by another writer without writing or counting a file twice.
    /// Each file's writer comes from `writer`; the inner error is a
    /// writer's (a refused scratch among them: the partition being written
    /// is dropped, the finished ones stay in `files`). `stop` set by another
    /// writer's failure ends the run at its next chunk (an error, which
    /// loses to that failure).
    pub(super) fn write_run_sources(
        &self,
        sources: &[(&RowTable, &dyn Fn(u32) -> bool)],
        level: u32,
        writer: &dyn Fn() -> std::result::Result<SpillWriter, SpillError>,
        files: &mut [Option<SpillFile>],
        stop: &AtomicBool,
    ) -> Result<std::result::Result<(), SpillError>> {
        let started = std::time::Instant::now();
        let per: Vec<Vec<Vec<u32>>> = sources
            .iter()
            .map(|(t, keep)| {
                let mut parts = t.ids_by_partition(level, self.level0_bits, 0);
                for ids in &mut parts {
                    ids.retain(|&r| keep(r));
                }
                parts
            })
            .collect();
        let outcome = (|| {
            for (p, file) in files.iter_mut().enumerate() {
                if file.is_some() || per.iter().all(|parts| parts[p].is_empty()) {
                    continue;
                }
                let mut w = match writer() {
                    Ok(w) => w,
                    Err(e) => return Ok(Err(e)),
                };
                for ((t, _), parts) in sources.iter().zip(&per) {
                    let chunk = spill_chunk(t.memory_size(), t.len());
                    for ids in row_chunks(&parts[p], chunk, t) {
                        self.query.check_cancelled()?;
                        if stop.load(AtomicOrdering::Acquire) {
                            return Err(internal(
                                "stopped: another spill writer failed".to_owned(),
                            ));
                        }
                        // Cut by bytes too: large sketch states must keep the `binary` offsets under 2 GiB.
                        let mut rest = ids;
                        while !rest.is_empty() {
                            // Each byte-cut frame is materialized and written, so a peer's failure
                            // stops the run before the next one, not after the whole chunk.
                            if stop.load(AtomicOrdering::Acquire) {
                                return Err(internal(
                                    "stopped: another spill writer failed".to_owned(),
                                ));
                            }
                            let n = t.state_cut(rest).clamp(1, rest.len());
                            let (now, later) = rest.split_at(n);
                            let _room = match self.reserve_copy(t.copy_bound(now)) {
                                Ok(room) => room,
                                Err(e) => return Ok(Err(e)),
                            };
                            if let Err(e) = self.write_states(&mut w, t.state_batch(now)?)? {
                                return Ok(Err(e));
                            }
                            rest = later;
                        }
                    }
                }
                *file = Some(self.finish(w)?);
            }
            Ok(Ok(()))
        })();
        self.time_run(started);
        outcome
    }

    /// Adds one writer's time on a run, since `started`, to
    /// `spill_write_ns` and `spill_write_max_ns`.
    pub(super) fn time_run(&self, started: std::time::Instant) {
        let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        bump(&self.counters.spill_write_ns, ns);
        self.counters
            .spill_write_max_ns
            .fetch_max(ns, AtomicOrdering::Relaxed);
    }
}

/// Makes the per-partition tasks of `runs` at `level`: runs of one
/// partition merge in partition-index order (stable), so order-sensitive
/// aggregates merge deterministically whatever thread spilled first.
///
/// # Errors
/// `INTERNAL_ERROR` when the runs of one level differ in width.
pub(super) fn tasks_of(
    mut runs: Vec<Run>,
    level: u32,
    tasks: &mut Vec<(u32, Vec<SpillFile>)>,
) -> Result<()> {
    runs.sort_by_key(|r| r.partition);
    let width = runs.first().map_or(0, |r| r.files.len());
    if runs.iter().any(|r| r.files.len() != width) {
        return Err(internal(format!(
            "aggregate spill runs of level {level} differ in width"
        )));
    }
    let mut by_part: Vec<Vec<SpillFile>> = (0..width).map(|_| Vec::new()).collect();
    for run in runs {
        for (p, f) in run.files.into_iter().enumerate() {
            if let Some(f) = f {
                by_part[p].push(f);
            }
        }
    }
    tasks.extend(
        by_part
            .into_iter()
            .filter(|f| !f.is_empty())
            .map(|f| (level, f)),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{Run, tasks_of};

    /// Runs of one level are one width; a mismatch is an error, not an
    /// index out of range.
    #[test]
    fn tasks_of_refuses_runs_of_different_widths() {
        let mut tasks = Vec::new();
        let wide = Run::new((0..64).map(|_| None).collect(), 0);
        let narrow = Run::new((0..8).map(|_| None).collect(), 1);
        assert!(tasks_of(vec![wide, narrow], 0, &mut tasks).is_err());
        let same = (0..2)
            .map(|p| Run::new((0..64).map(|_| None).collect(), p))
            .collect();
        tasks_of(same, 0, &mut tasks).unwrap();
        assert!(tasks.is_empty(), "no files, no tasks");
    }
}
