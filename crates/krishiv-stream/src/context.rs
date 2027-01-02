// SPDX-License-Identifier: Apache-2.0
//! What a streaming task gets once at start (S0 §2.1, §3): its identity, the run's fixed confs and
//! the batch engine's task context (memory, spill files, executor).

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use krishiv_exec::TaskContext;
use krishiv_types::stream::{EpochId, QueryId, TaskId};

use crate::checkpoint_file::WriterId;
use crate::released::ReleasedThrough;

/// The context of one streaming task for one generation. Per-epoch values (batch timestamp,
/// watermark view) arrive in band with `EpochStart` (S0 §2.1), not here.
#[derive(Debug, Clone)]
pub struct StreamTaskContext {
    /// The query.
    pub query: QueryId,
    /// The task.
    pub task: TaskId,
    /// The restore generation (S0 §5.1 fencing): in every ack, staged object name and txn.
    pub generation: u32,
    /// The writer id of that generation: in every staged object name, because two roots can stage
    /// into one table directory under the same query id, epoch and generation.
    pub writer: WriterId,
    /// The confs fixed for the run (the epoch record's `conf`, S0 §2.1).
    pub conf: Arc<BTreeMap<String, String>>,
    /// The key groups `[start, end)` the task owns (`key_group_range(p, n)`, S0 §4); stateful
    /// tasks open their state handles over them.
    pub key_groups: Range<u32>,
    /// The epoch through which the query's checkpoints are gone: a stateful operator commits its
    /// state through it ([`ReleasedThrough::commit`]).
    pub released: ReleasedThrough,
    /// The first epoch the run can write: the one after the restored checkpoint's, 0 without one.
    /// Unlike `released` it says nothing about which checkpoints are gone.
    pub first_epoch: EpochId,
    /// The batch engine's task context: the memory handle charged for buffers and state caches,
    /// spill files and the executor.
    pub exec: Arc<TaskContext>,
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::StreamTaskContext;
}
