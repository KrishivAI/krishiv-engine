// SPDX-License-Identifier: Apache-2.0
//! The epoch length of a real-time run decides when epochs end, not when rows reach the sink.

use std::panic::AssertUnwindSafe;
use std::time::Instant;

use krishiv_memory::{Clock, MemoryError};
use tokio::sync::Semaphore;

use super::continuous::{Reports, Seen, keep};
use super::*;
use crate::local::tests::until;

/// The epoch length of the run: no other sleep is near it, so the clock can tell the epoch timer.
const EPOCH: Duration = Duration::from_secs(77_777);

/// The system's clock, except that the epoch timer fires once per permit of `ticks`.
#[derive(Debug)]
struct HeldTimer {
    system: SystemClock,
    ticks: AssertUnwindSafe<Arc<Semaphore>>,
}

impl Clock for HeldTimer {
    fn now(&self) -> Instant {
        self.system.now()
    }

    fn prepare(&self) -> Result<(), MemoryError> {
        self.system.prepare()
    }

    fn sleep_until(&self, deadline: Instant) -> Result<BoxFuture<'static, ()>, MemoryError> {
        let left = deadline.saturating_duration_since(self.now());
        if left < EPOCH.saturating_sub(Duration::from_secs(60)) {
            return self.system.sleep_until(deadline);
        }
        let ticks = Arc::clone(&*self.ticks);
        Ok(async move { ticks.acquire().await.unwrap().forget() }.boxed())
    }
}

/// With an epoch of most of a day, each row reaches the sink while its epoch is still open. Then
/// every tick of the timer ends exactly one epoch, and the next row belongs to the next one.
#[tokio::test]
async fn rows_reach_the_sink_without_waiting_for_the_epoch_to_end() {
    let query = Query::new();
    let seen = Seen::default();
    let env = Reports::default();
    let ticks = Arc::new(Semaphore::new(0));
    let trigger = StreamTrigger::RealTime {
        batch_duration_ms: EPOCH.as_secs() * 1000,
    };
    let mut run = query.run(keep(&seen), trigger);
    run.clock = Arc::new(HeldTimer {
        system: SystemClock::default(),
        ticks: AssertUnwindSafe(Arc::clone(&ticks)),
    });

    let canceller = Mutex::new(None);
    let started = |cancel| *canceller.lock().unwrap() = Some(cancel);
    let give = async |value: i64, epoch: u64| {
        query.source.add(rows(&[value])).unwrap();
        let count = usize::try_from(value).unwrap();
        until("the row at the sink", || {
            seen.lock().unwrap().len() == count
        })
        .await;
        assert_eq!(seen.lock().unwrap().last(), Some(&(epoch, value)));
    };
    let (ended, ()) = tokio::join!(run_query(run, &Checks, &env, started), async {
        for value in 1..=50 {
            give(value, 0).await;
        }
        assert!(env.epochs().is_empty(), "{:?}", env.epochs());
        for epoch in 1..=3_u8 {
            ticks.add_permits(1);
            until("the end of the epoch", || {
                env.epochs().len() == usize::from(epoch)
            })
            .await;
            give(50 + i64::from(epoch), u64::from(epoch)).await;
        }
        assert_eq!(env.epochs(), [(0, 50), (1, 1), (2, 1)]);
        canceller.lock().unwrap().as_ref().expect("started").stop();
    });
    assert_eq!(ended.unwrap(), DriveEnd::Stopped);
}
