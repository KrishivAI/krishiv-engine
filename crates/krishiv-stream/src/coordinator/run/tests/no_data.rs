// SPDX-License-Identifier: Apache-2.0
//! Epochs without data that the query's own operators ask for (S0 R8).

use super::*;

/// R8 for the operators the query itself runs: one that asks when the watermark moved gets a single epoch without
/// data for a move, at the tracker's global value, and one that never asks gets none.
#[tokio::test]
async fn a_query_with_own_operators_asks_once_for_a_moved_watermark() {
    for (asked, runs) in [
        (vec![NoDataEpoch::OnWatermarkAdvance], true),
        (vec![NoDataEpoch::Never], false),
        (Vec::new(), false),
    ] {
        let io = FakeIo::new(5);
        let store = MemoryCheckpointStore::new();
        let mut first = new_loop(&io, &store);
        assert_eq!(
            first.run_epoch(10, &[]).await.ok(),
            Some(EpochOutcome::Ran(EpochId(0)))
        );
        // The record of epoch 0 evicted at 0; the watermark has moved to 60 ms since.
        let records = stored_records(&store, 0);
        let mut tracker =
            WatermarkTracker::epoch_batched(MultipleWatermarkPolicy::Min, BTreeMap::new());
        tracker.restore(records[0].context.watermark, 60);
        let mut rule = NoDataRule::new(true, false);
        rule.ran();
        let mut run = EpochBatchedLoop::new(
            &io,
            &store,
            config(WriterId([7; 16])),
            tracker,
            rule,
            EpochId::FIRST,
        )
        .with_no_data_epochs(asked.clone())
        .resume(Resume {
            records,
            durable: Some(EpochId(0)),
            ..Resume::default()
        })
        .unwrap_or_else(|e| panic!("{}", message(&e)));
        log_after(&mut run, Some(EpochId(0)));
        let expected = if runs {
            EpochOutcome::Ran(EpochId(1))
        } else {
            EpochOutcome::NoData
        };
        assert_eq!(
            run.run_epoch(20, &[]).await.ok(),
            Some(expected),
            "{asked:?}"
        );
        assert_eq!(
            run.run_epoch(30, &[]).await.ok(),
            Some(EpochOutcome::NoData),
            "{asked:?}: the watermark has not moved again"
        );
    }
}
