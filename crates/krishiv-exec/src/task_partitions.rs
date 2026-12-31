// SPDX-License-Identifier: Apache-2.0
//! The partition index an operator of one task has in its whole stage ([`TaskPartitions`]).
//!
//! Spark runs one partition per task, so `monotonically_increasing_id()`, `spark_partition_id()`, `rand()`, `uuid()`
//! and `TABLESAMPLE` read the task's index. A task here runs several drivers and numbers their partitions (or its
//! scan's splits) from 0, as every other task of the stage does. The tasks' numbers are interleaved: partition `l` of
//! task `t` of `n` is `l * n + t` in the stage. No two tasks share an index, no task needs to know how many partitions
//! another one has, a task of one partition has Spark's index `t`, and a stage of one task keeps its own numbers.

use crate::error::{Result, internal};

/// One task's place among the tasks of its stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskPartitions {
    /// The task's index.
    task: u32,
    /// The tasks of the stage, at least 1.
    tasks: u32,
}

impl TaskPartitions {
    /// The only task of its stage: every index is its own.
    pub(crate) const WHOLE: Self = Self { task: 0, tasks: 1 };

    /// Task `task` of `tasks`.
    pub(crate) fn new(task: u32, tasks: u32) -> Self {
        Self {
            task,
            tasks: tasks.max(1),
        }
    }

    /// The index in the stage of the task's partition `local`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` past the range of Spark's partition index (`INT`): a wrapped index would repeat another
    /// task's.
    pub(crate) fn global(self, local: u32) -> Result<u32> {
        if self.tasks == 1 {
            return Ok(local);
        }
        // At most `(2^32 - 1)^2 + 2^32 - 1`, which fits.
        let index = u64::from(local) * u64::from(self.tasks) + u64::from(self.task);
        i32::try_from(index).map(i32::cast_unsigned).map_err(|_| {
            internal(format!(
                "partition {local} of task {} of {} is past the largest partition index",
                self.task, self.tasks
            ))
        })
    }
}

/// The first salt of stage `stage`'s unseeded random calls ([`BindOptions::seed_salt`]). Every stage counts its calls
/// from its own start: from one start, the first `rand()` of two stages would draw the same values. A stage run again
/// starts at the same salt, and the stage of a plan that is not cut (0) at 0.
///
/// [`BindOptions::seed_salt`]: krishiv_functions::scalar::BindOptions::seed_salt
pub(crate) fn stage_salts(stage: u32) -> u64 {
    // Past every range within a stage (`detached.rs` `run_salts`: 2^40 on).
    u64::from(stage).wrapping_shl(48)
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn the_only_task_keeps_its_numbers() {
        for local in [0, 1, 7, u32::MAX] {
            assert_eq!(TaskPartitions::WHOLE.global(local).unwrap(), local);
            assert_eq!(TaskPartitions::new(0, 0).global(local).unwrap(), local);
        }
    }

    #[test]
    fn no_two_tasks_share_an_index() {
        let mut seen = HashSet::new();
        for task in 0..5 {
            let t = TaskPartitions::new(task, 5);
            assert_eq!(t.global(0).unwrap(), task, "Spark's index");
            // Tasks of different partition counts.
            for local in 0..=task * 3 {
                assert!(seen.insert(t.global(local).unwrap()));
            }
        }
    }

    #[test]
    fn an_index_past_sparks_range_is_an_error() {
        let t = TaskPartitions::new(1, 2);
        let last = i32::MAX.cast_unsigned() / 2;
        assert_eq!(t.global(last).unwrap(), i32::MAX.cast_unsigned());
        assert!(t.global(last + 1).is_err());
        assert!(t.global(u32::MAX).is_err());
    }

    #[test]
    fn stages_have_salts_of_their_own() {
        assert_eq!(stage_salts(0), 0);
        assert_eq!(stage_salts(3) - stage_salts(2), 1 << 48);
    }
}
