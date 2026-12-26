// SPDX-License-Identifier: Apache-2.0
//! The final phase's tasks: which radix partitions each one merges.

use super::*;

/// One final-phase task: radix partitions `parts` of every input table.
#[derive(Debug, Clone)]
pub(crate) struct FinalTask {
    pub(crate) parts: Range<usize>,
    /// Estimated groups (merged sketches, capped by the rows).
    pub(crate) groups: usize,
    /// The estimate of each partition of `parts`, in order (`groups` is
    /// their sum), for [`RowTable::presize_parts`].
    pub(crate) part_groups: Vec<usize>,
}

/// Groups per final-phase task the radix bits aim for: a task's index and
/// rows then fit a core's share of the last-level cache (DuckDB sizes
/// over-partitions for the same reason,
/// <https://duckdb.org/2024/03/29/external-aggregation.html>); a starting
/// point, to be tuned.
const TASK_GROUPS: f64 = 32_768.0;

/// Input rows per final-phase task the radix bits also aim for: a task
/// merges every table's rows of its partitions, so few groups spread over
/// many drivers' tables (TPC-DS q86: 53k groups, 1.1M rows) still split
/// into tasks enough to keep the threads busy; a starting point, to be
/// tuned.
const TASK_ROWS: usize = 131_072;

/// The final phase's tasks over tables of one radix width: the task count
/// follows the estimated group count and the input row count, so small
/// inputs merge in one task and large ones in up to one task per partition,
/// merged in parallel. Partitions without rows get no task.
pub(crate) fn final_tasks(tables: &[&RowTable]) -> Vec<FinalTask> {
    let nparts = tables.first().map_or(1, |t| t.part_count());
    let mut est = Vec::with_capacity(nparts);
    for p in 0..nparts {
        let rows: usize = tables.iter().map(|t| t.part_len(p)).sum();
        // Tables without sketches (small ones) count their rows.
        let mut sketch = Hll::new(PART_HLL_BITS);
        let (mut sketched, mut unsketched) = (false, 0);
        for t in tables {
            match t.sketches().and_then(|s| s.get(p)) {
                Some(s) => {
                    sketch.merge(s);
                    sketched = true;
                }
                None => unsketched += t.part_len(p),
            }
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a non-negative estimate, capped by the row count"
        )]
        let groups = if sketched {
            ((sketch.estimate() * 1.1) as usize + 16 + unsketched).min(rows)
        } else {
            rows
        };
        est.push((rows, groups));
    }
    #[expect(clippy::cast_precision_loss, reason = "a group-count estimate")]
    let total = est.iter().map(|e| e.1).sum::<usize>() as f64;
    let rows = est.iter().map(|e| e.0).sum::<usize>();
    let mut bits = 0;
    while (1 << bits) < nparts
        && (total / f64::from(1u32 << bits) > TASK_GROUPS || rows >> bits > TASK_ROWS)
    {
        bits += 1;
    }
    let width = nparts >> bits;
    (0..nparts)
        .step_by(width)
        .map(|start| {
            let parts = start..start + width;
            let rows: usize = est[parts.clone()].iter().map(|e| e.0).sum();
            let part_groups: Vec<usize> = est[parts.clone()].iter().map(|e| e.1).collect();
            let groups = part_groups.iter().sum();
            (
                rows,
                FinalTask {
                    parts,
                    groups,
                    part_groups,
                },
            )
        })
        .filter(|(rows, _)| *rows > 0)
        .map(|(_, t)| t)
        .collect()
}
