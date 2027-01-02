// SPDX-License-Identifier: Apache-2.0
//! What a restarted join does with the bound up to which the run before it evicted, when it keeps rows longer.
//!
//! The bound of a run follows its interval and only rises. After a restart with a wider interval this run's bound can be
//! below the old one, and rows between the two arrive on time. The old bound holds for the old run's rows only, but the
//! layout record has one bound for all rows. So the first barrier deletes the old rows that are gone and still stored,
//! those of the bucket the old bound fell into, and the group goes on with this run's bound. The next checkpoint stores
//! both together; until then the last one, with the old rows and the old bound, stands.

use bytes::Bytes;
use krishiv_exec::Result;
use krishiv_state::KeyGroup;

use super::super::bounds::JoinSide;
use super::super::layout::{NULL_TIME, RowKey};
use super::super::overlay::Span;
use super::{JoinTask, LAST_COMMIT, SymmetricJoin, corrupt, index, internal};
use crate::operator::EmitStep;

/// How many bytes one step reads, about.
const STEP_BYTES: usize = 1 << 20;

impl SymmetricJoin {
    /// The barrier's next step over the groups whose old bound is above this run's; `None` once there are none.
    pub(super) async fn forget_restored(&self, task: &mut JoinTask) -> Result<Option<EmitStep>> {
        for side in [JoinSide::Left, JoinSide::Right] {
            let bound = self.expired_us(&task.watermark, side).unwrap_or(i64::MIN);
            loop {
                let state = &task.sides[index(side)];
                let next = state.restored_us.iter().find(|&(_, &old)| old > bound);
                let Some((&group, &old)) = next else {
                    break;
                };
                if let Some(step) = self.forget_group(task, side, group, old).await? {
                    return Ok(Some(step));
                }
                let state = &mut task.sides[index(side)];
                state.restored_us.remove(&group);
                if let Some(meta) = state.meta.get_mut(&group) {
                    meta.evicted_us = bound;
                    state.moved.insert(group);
                }
            }
        }
        Ok(None)
    }

    /// Deletes one slice of the rows of earlier runs in `group` with a time up to `old`; `None` when that was the last.
    async fn forget_group(
        &self,
        task: &mut JoinTask,
        side: JoinSide,
        group: KeyGroup,
        old: i64,
    ) -> Result<Option<EmitStep>> {
        let first = task.first.map_or(0, |epoch| epoch.0);
        let state = &task.sides[index(side)];
        let meta = (state.meta.get(&group))
            .ok_or_else(|| internal("a stream join evicts from a group it does not own"))?;
        // The old run deleted the whole buckets up to its bound.
        let (_, start) = state.place.expired(group, old);
        let (_, to) = state.place.expired(group, meta.buckets.end_of(old));
        let from = state.restored_from.clone().unwrap_or(start);
        if from >= to {
            return Ok(None);
        }
        let span = Span {
            from: &from,
            to: &to,
            committed_from: &from,
        };
        let handle = task.handle.as_ref();
        let read = state.overlay.read(handle, LAST_COMMIT, span, STEP_BYTES);
        let chunk = read.await?;
        let mut deletes: Vec<Bytes> = Vec::new();
        let mut entries = chunk.entries.into_iter().peekable();
        while let Some((key, _)) = entries.next() {
            // A read never parts a row from the marker behind it.
            let marker = entries.next_if(|(next, _)| next.starts_with(&key));
            let row = RowKey::decode(&key)
                .ok_or_else(|| corrupt("a stored join row's key is unreadable".to_owned()))?;
            if row.epoch < first && row.event_us != NULL_TIME && row.event_us <= old {
                deletes.push(key);
                deletes.extend(marker.map(|(marker, _)| marker));
            }
        }
        if let Err(bytes) = task.reserve(side, deletes.iter(), 0) {
            return Ok(Some(EmitStep::NeedMemory { bytes }));
        }
        let state = &mut task.sides[index(side)];
        for key in deletes {
            state.overlay.delete(key);
        }
        state.restored_from = chunk.next;
        let more = state.restored_from.is_some();
        task.settle_memory();
        Ok(more.then_some(EmitStep::Continue))
    }
}
