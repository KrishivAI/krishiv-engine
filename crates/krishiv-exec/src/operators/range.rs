// SPDX-License-Identifier: Apache-2.0
//! The `range` source: `range(start, end, step, numSlices)` rows.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_types::batch::Batch;

use super::global_ref;
use crate::MorselCursor;
use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::morsel::Lane;
use crate::operator::{GlobalState, LocalState};

/// `range(start, end, step, numSlices)`: the `id BIGINT NOT NULL` values.
#[derive(Debug, Clone)]
pub(crate) struct Range {
    start: i64,
    end: i64,
    step: i64,
    num_slices: Option<u32>,
}

impl Range {
    /// A new range source. `step` must not be zero (the analyzer rejects
    /// it); `num_slices` is the written partition count, if any.
    #[must_use]
    pub(crate) fn new(start: i64, end: i64, step: i64, num_slices: Option<u32>) -> Self {
        Self {
            start,
            end,
            step,
            num_slices,
        }
    }
}

struct RangeGlobal {
    start: i64,
    end: i64,
    step: i64,
    partitions: u32,
    /// Whether the range asked for one slice and has a row: Spark's
    /// `RangeExec` is `SinglePartition` for `numSlices == 1` (the requested
    /// count, before the clamp to the row count above) and `numElements > 0`.
    single: bool,
    cursor: MorselCursor,
    batch_size: usize,
    returned: AtomicU64,
}

struct RangeLocal {
    /// `(value, exclusive end)` of the current slice, or `None` to claim.
    current: Option<(i128, i128)>,
    step: i64,
    claimed: u64,
    /// The claim ordinal of the current slice.
    position: Option<u64>,
    lane: Option<Lane>,
    taken: usize,
    /// The first partition id of the range's group member.
    base: u32,
    /// The current slice's split (`base` + the slice index).
    split: u32,
    /// Checked between slices: a run of empty ones returns no batch, so the
    /// driver cannot see a cancellation by itself.
    query: Arc<QueryContext>,
}

fn range_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

impl crate::operator::Source for Range {
    fn name(&self) -> &'static str {
        "Range"
    }

    fn schema(&self) -> SchemaRef {
        range_schema()
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let config = ctx.query().config();
        let wanted = match self.num_slices {
            Some(n) => n.max(1),
            None => u32::try_from(ctx.layout_parallelism().max(1)).unwrap_or(u32::MAX),
        };
        // Spark keeps every requested slice, the empty ones too: the rows
        // sit in partitions `i * n / slices` apart, which `spark_partition_id()`
        // and `monotonically_increasing_id()` show. The empty slices only cost
        // the cursor's counter (the cursor is built unseeded). A count past 2^24
        // claims its empty slices one by one (tens of seconds for 2^31, as in
        // Spark; a cancellation stops the walk), and split ids past the runner's 2^24 span can overlap a
        // following `UNION ALL` member's.
        let rows =
            krishiv_plan::analyzer::table_functions::range_count(self.start, self.end, self.step);
        let partitions = wanted;
        Ok(Arc::new(RangeGlobal {
            start: self.start,
            end: self.end,
            step: self.step,
            partitions,
            single: wanted == 1 && rows > 0,
            // Slices are claimed in order even under a seed (which permutes
            // other sources' morsels in tests): a range's slice order is
            // its row order, which an ordered read (`OrderedNode`: a
            // `LIMIT` or the result over a range) returns.
            cursor: MorselCursor::new(partitions as usize, None),
            batch_size: config.batch_size.max(1),
            returned: AtomicU64::new(0),
        }))
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        global_ref::<RangeGlobal>(global, "Range").map_or(1, |g| (g.partitions as usize).max(1))
    }

    fn single_partition(&self, global: &GlobalState) -> bool {
        global_ref::<RangeGlobal>(global, "Range").is_ok_and(|g| g.single)
    }

    // A `Range` never carries a pushed-down LIMIT (the scans that do, refuse a split under
    // one), so there is no limit to check here.
    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        global_ref::<RangeGlobal>(global, "Range")
            .ok()
            .map(|g| (g.partitions as usize).max(1))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(RangeLocal {
            current: None,
            step: self.step,
            claimed: 0,
            position: None,
            lane: ctx.lane(),
            taken: 0,
            base: ctx.partition_base(),
            split: ctx.partition(),
            query: Arc::clone(ctx.query()),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(std::future::ready(self.next_batch(local, global)))
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local.downcast_ref::<RangeLocal>().map_or(0, |l| l.claimed)
    }

    fn reports_positions(&self) -> bool {
        true
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local.downcast_ref::<RangeLocal>().and_then(|l| l.position)
    }
}

impl Range {
    fn next_batch(&self, local: &mut LocalState, global: &GlobalState) -> Result<Option<Batch>> {
        let g = global_ref::<RangeGlobal>(global, "Range")?;
        let local = local
            .downcast_mut::<RangeLocal>()
            .ok_or_else(|| internal("wrong local state for Range".to_owned()))?;
        loop {
            match local.current {
                None => {
                    local.query.check_cancelled()?;
                    let Some((ordinal, index)) = g.cursor.claim_for(local.lane, &mut local.taken)
                    else {
                        return Ok(None);
                    };
                    local.claimed += 1;
                    local.position = Some(ordinal);
                    // Seeded random functions draw from the slice's split,
                    // not from the driver that claimed it.
                    local.split = local
                        .base
                        .saturating_add(u32::try_from(index).unwrap_or(u32::MAX));
                    match krishiv_plan::analyzer::table_functions::range_slice(
                        g.start,
                        g.end,
                        g.step,
                        u32::try_from(index).map_err(|_| {
                            crate::error::internal("a range partition past u32".to_owned())
                        })?,
                        g.partitions,
                    ) {
                        None => continue,
                        Some((first, exclusive)) => {
                            local.current = Some((i128::from(first), i128::from(exclusive)));
                        }
                    }
                }
                Some((cur, hi)) => {
                    let step = i128::from(local.step);
                    debug_assert!(step != 0);
                    let empty = if step > 0 { cur >= hi } else { cur <= hi };
                    if empty {
                        local.current = None;
                        continue;
                    }
                    let batch_size = g.batch_size;
                    let mut values = Vec::with_capacity(batch_size);
                    let mut v = cur;
                    while values.len() < batch_size && (if step > 0 { v < hi } else { v > hi }) {
                        let value = i64::try_from(v)
                            .map_err(|_| internal("a range value outside i64".to_owned()))?;
                        values.push(value);
                        v += step;
                    }
                    local.current = Some((v, hi));
                    g.returned.fetch_add(values.len() as u64, Ordering::Relaxed);
                    let array = Int64Array::from(values);
                    let batch = RecordBatch::try_new(range_schema(), vec![Arc::new(array) as _])
                        .map_err(|e| internal(e.to_string()))?;
                    return Ok(Some(Batch::new(batch).with_split(Some(local.split))));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator::Source as _;
    use futures::FutureExt as _;
    use krishiv_memory::{MemoryConfig, MemoryPool as _, SpillOwner, TreePool};
    use std::sync::Arc;

    use crate::{ExecConfig, ExecutorConfig, OperatorId, QueryId, WorkloadClass};

    fn ctx_with(config: ExecConfig) -> (Arc<TreePool>, TaskContext) {
        let root = TreePool::new(&MemoryConfig::default());
        let q = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            config,
            root.child("q", None),
        );
        let exec = crate::executor::TokioExecutor::new(&ExecutorConfig::default())
            .unwrap_or_else(|e| unreachable!("{e}"));
        let ctx = TaskContext::new(q, exec, SpillOwner::new(), OperatorId(0), "op");
        (root, ctx)
    }

    fn drain(source: &Range, ctx: &TaskContext) -> Vec<Batch> {
        let g = source
            .global_state(ctx)
            .unwrap_or_else(|e| unreachable!("{e}"));
        let mut local = source
            .local_state(ctx, &g)
            .unwrap_or_else(|e| unreachable!("{e}"));
        let mut out = Vec::new();
        while let Some(b) = source
            .get_data(&mut local, &g)
            .now_or_never()
            .unwrap_or_else(|| unreachable!("range does not wait"))
            .unwrap_or_else(|e| unreachable!("{e}"))
        {
            // No empty batches, weight 1.
            assert!(b.num_rows() > 0);
            assert_eq!(b.weights(), &krishiv_types::batch::Weights::Const(1));
            out.push(b);
        }
        out
    }

    fn values(batches: &[Batch]) -> Vec<i64> {
        use arrow_array::cast::AsArray as _;
        use arrow_array::types::Int64Type;
        let mut out = Vec::new();
        for b in batches {
            let col = b
                .data()
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec();
            out.extend(col);
        }
        out
    }

    #[test]
    fn range_emits_batches_of_configured_size() {
        let (_root, ctx) = ctx_with(ExecConfig {
            batch_size: 4,
            ..ExecConfig::default()
        });
        let source = Range::new(0, 10, 1, Some(1));
        let out = drain(&source, &ctx);
        // 10 rows in batches of 4: 4 + 4 + 2.
        assert_eq!(
            out.iter().map(Batch::num_rows).collect::<Vec<_>>(),
            vec![4, 4, 2]
        );
        assert_eq!(values(&out), (0..10).collect::<Vec<_>>());
        assert_eq!(source.schema().fields().len(), 1);
    }

    #[test]
    fn range_empty_and_negative_steps() {
        let (_root, ctx) = ctx_with(ExecConfig::default());
        // `range(5, 1)` has no rows.
        let out = drain(&Range::new(5, 1, 1, Some(1)), &ctx);
        assert!(out.is_empty());
        // A negative step counts down.
        let out = drain(&Range::new(5, 1, -2, Some(1)), &ctx);
        assert_eq!(values(&out), vec![5, 3]);
        // `range(1, 10, 3, 2)` is 1, 4, 7 across two slices.
        let out = drain(&Range::new(1, 10, 3, Some(2)), &ctx);
        let mut got = values(&out);
        got.sort_unstable();
        assert_eq!(got, vec![1, 4, 7]);
    }

    #[test]
    fn range_partitioning_uses_num_slices_or_parallelism() {
        let (_root, ctx) = ctx_with(ExecConfig::default());
        // `numSlices` is the partition count.
        let source = Range::new(0, 100, 1, Some(4));
        let g = source
            .global_state(&ctx)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(source.max_parallelism(&g), 4);
        // Without it the task's parallelism decides; the fragment never
        // stores a count it did not get.
        let source = Range::new(0, 10, 1, None);
        assert_eq!(source.num_slices, None);
        let g = source
            .global_state(&ctx)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(source.max_parallelism(&g) >= 1);
    }

    /// `range(0, 1, 1, 2^31 - 1)` walks two billion empty slices before its
    /// row: a cancellation stops the walk.
    #[test]
    fn a_cancelled_query_stops_the_walk_over_empty_slices() {
        let (_root, ctx) = ctx_with(ExecConfig::default());
        let source = Range::new(0, 1, 1, Some(2_147_483_647));
        let g = source
            .global_state(&ctx)
            .unwrap_or_else(|e| unreachable!("{e}"));
        let mut local = source
            .local_state(&ctx, &g)
            .unwrap_or_else(|e| unreachable!("{e}"));
        ctx.query().cancel();
        let err = source
            .get_data(&mut local, &g)
            .now_or_never()
            .unwrap_or_else(|| unreachable!("range does not wait"))
            .err()
            .unwrap_or_else(|| unreachable!("a cancelled range ends with an error"));
        assert_eq!(err.to_string(), ctx.query().cancellation().to_string());
        assert_eq!(source.morsels_claimed(&local), 0);
    }

    /// Every requested slice is kept, the empty ones too (Spark's partition
    /// numbering shows them), past any bound: the rows still come once.
    #[test]
    fn range_keeps_every_requested_slice() {
        let (_root, ctx) = ctx_with(ExecConfig {
            seed: Some(7),
            ..ExecConfig::default()
        });
        for slices in [1_000_u32, 70_000] {
            let source = Range::new(0, 5, 1, Some(slices));
            let g = source
                .global_state(&ctx)
                .unwrap_or_else(|e| unreachable!("{e}"));
            assert_eq!(source.max_parallelism(&g), slices as usize);
            let mut got = values(&drain(&source, &ctx));
            got.sort_unstable();
            assert_eq!(got, vec![0, 1, 2, 3, 4]);
        }
        // An empty range keeps its slices as well.
        let source = Range::new(5, 5, 1, Some(100));
        let g = source
            .global_state(&ctx)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(source.max_parallelism(&g), 100);
        assert!(drain(&source, &ctx).is_empty());
    }

    /// One driver reads the slices in order even under a seed: the order
    /// `OrderedNode` keeps for a `LIMIT` or the result over a range.
    #[test]
    fn a_seed_does_not_reorder_the_slices() {
        for seed in [None, Some(2), Some(7)] {
            let (_root, ctx) = ctx_with(ExecConfig {
                seed,
                ..ExecConfig::default()
            });
            let out = drain(&Range::new(0, 8, 1, Some(4)), &ctx);
            assert_eq!(values(&out), (0..8).collect::<Vec<i64>>(), "seed {seed:?}");
        }
    }

    #[test]
    fn range_long_max_boundary_returns_one_row() {
        let (_root, ctx) = ctx_with(ExecConfig::default());
        let out = drain(&Range::new(i64::MAX - 1, i64::MAX, 1, Some(1)), &ctx);
        assert_eq!(values(&out), vec![i64::MAX - 1]);
    }
}
