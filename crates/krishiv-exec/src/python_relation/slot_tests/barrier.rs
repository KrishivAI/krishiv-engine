// SPDX-License-Identifier: Apache-2.0
//! Slots below an operator with a flush phase (`TaskContext::flush_below`).

use super::*;

/// Below an operator with a flush phase (a Python window's frame counts),
/// the driver holding the slot waits at that operator's barrier for every
/// other driver before it combines: a driver waiting for the slot must not
/// be `Blocked` (they would wait for each other forever, as the window
/// goldens did on a four-thread pool). It takes its input into the backlog,
/// keeps no place in the slot queue, and `finalize` frames it once the
/// first driver's task ends.
#[tokio::test]
async fn a_driver_waiting_for_slots_below_a_flush_barrier_takes_its_input() {
    let mut r = rig(1, 1);
    r.ctx = r.ctx.with_flush_below(true);
    let g = r.sink.global_state(&r.ctx).unwrap();
    let run = async {
        let mut a = r.sink.local_state(&r.ctx, &g)?;
        let mut b = r.sink.local_state(&r.ctx, &g)?;
        feed(&r, rows(&[1, 2]), &mut a, &g).await?;
        assert_eq!(r.slots.held(), 1);
        for keys in [&[3][..], &[4, 5]] {
            assert!(
                matches!(
                    r.sink.sink(rows(keys), &mut b, &g)?,
                    SinkStatus::NeedMoreInput
                ),
                "a driver waiting for the slot below a barrier must take its input"
            );
        }
        assert_eq!(r.slots.state.tickets.load(Ordering::SeqCst), 0);
        assert_eq!(r.udfs[0].opened.load(Ordering::SeqCst), 1);
        // The barrier opens once `b` arrived: `b` combines first.
        r.sink.combine(b, &g)?;
        r.sink.combine(a, &g)?;
        r.sink.finalize(&g, &r.ctx).await
    };
    tokio::time::timeout(DEADLINE, run)
        .await
        .expect("the drivers hung")
        .unwrap();
    assert_eq!(r.udfs[0].opened.load(Ordering::SeqCst), 2);
    assert_eq!(r.ends.load(Ordering::SeqCst), 2);
    assert_eq!(r.slots.held(), 0);
}
