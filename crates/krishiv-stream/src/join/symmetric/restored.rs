// SPDX-License-Identifier: Apache-2.0
//! What a restarted join does with the bound up to which the run before it evicted, when it keeps rows longer.
//!
//! The bound of a run follows its interval and only rises. After a restart with a wider interval this run's bound can be
//! below the old one, and rows between the two arrive on time. The old bound holds for the old run's rows only. Those
//! in the bucket it fell into are still stored, and there may be too many to delete at once: deletions wait in memory
//! for a checkpoint. So the layout record notes them as gone, by epoch and time ([`JoinMeta::gone`]), and its group goes
//! on with this run's bound. Probes skip them, and they leave the state with their bucket. A preserved side has none
//! left: its barriers delete such rows one by one when they return them (`outer`).
//!
//! The next checkpoint stores the record; until then the last one, with the old bound, stands.
//!
//! [`JoinMeta::gone`]: super::super::layout::JoinMeta::gone

use super::super::bounds::JoinSide;
use super::{JoinTask, SymmetricJoin, index};

impl SymmetricJoin {
    /// Takes the restored records over at the run's first epoch, `epoch`, whose watermark the task has.
    pub(super) fn restart(&self, task: &mut JoinTask, epoch: u64) {
        for side in [JoinSide::Left, JoinSide::Right] {
            let bound = self.expired_us(&task.watermark, side).unwrap_or(i64::MIN);
            let state = &mut task.sides[index(side)];
            for (&group, meta) in &mut state.meta {
                if meta.restart(epoch, bound) {
                    state.moved.insert(group);
                }
            }
        }
    }
}
