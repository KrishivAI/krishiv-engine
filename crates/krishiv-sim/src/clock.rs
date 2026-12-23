// SPDX-License-Identifier: Apache-2.0
//! Clock skew (P5-T024): a host whose clocks are off. [`Skew`] says by how
//! much; [`Skew::wall`] is the host's reading of the wall clock (what a
//! lease compares), [`SkewedClock`] a monotonic clock for its timers. Both
//! derive from the simulation's time, so a skewed run reproduces from its
//! seed like any other. A worker's memory pool runs on the clock of
//! `HostSetup::clock`; nothing else in the simulator reads a skewed clock,
//! so a scenario with leases calls these itself.

use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_exec::TokioClock;
use krishiv_memory::{Clock, MemoryError};

/// Parts per million in one.
const MILLION: i128 = 1_000_000;

/// How far a host's clocks are from the simulation's time. The default is
/// no skew.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Skew {
    /// Milliseconds the wall clock is ahead (behind when negative) at the
    /// start of the simulation.
    pub offset_ms: i64,
    /// Parts per million the host's clocks run fast (slow when negative).
    /// At or below -1,000,000 a clock would stand still; it is held just
    /// above.
    pub drift_ppm: i64,
}

impl Skew {
    /// The host's nanoseconds per million of the simulation's.
    fn rate(self) -> i128 {
        (MILLION + i128::from(self.drift_ppm)).max(1)
    }

    /// The time this host's clock counts while `real` passes.
    #[must_use]
    pub fn local(self, real: Duration) -> Duration {
        duration(nanos(real) * self.rate() / MILLION)
    }

    /// The time that passes until this host's clock has counted `local`,
    /// rounded up: a timer never fires before its own clock says so.
    #[must_use]
    pub fn real(self, local: Duration) -> Duration {
        let rate = self.rate();
        duration((nanos(local) * MILLION + rate - 1) / rate)
    }

    /// The host's wall clock, as the time since the Unix epoch; `None`
    /// outside a simulated host. A reading before the epoch is the epoch.
    #[must_use]
    pub fn wall(self) -> Option<Duration> {
        let elapsed = turmoil::sim_elapsed()?;
        let start = turmoil::since_epoch()?.saturating_sub(elapsed);
        Some(duration(
            nanos(start) + i128::from(self.offset_ms) * MILLION + nanos(self.local(elapsed)),
        ))
    }
}

fn nanos(d: Duration) -> i128 {
    i128::try_from(d.as_nanos()).unwrap_or(i128::MAX)
}

/// `nanos` as a duration, held to what a [`Duration`] of `u64` nanoseconds
/// (584 years) covers.
fn duration(nanos: i128) -> Duration {
    Duration::from_nanos(u64::try_from(nanos.max(0)).unwrap_or(u64::MAX))
}

/// A monotonic clock that drifts by [`Skew::drift_ppm`] from its creation
/// on (an offset means nothing to a monotonic clock).
#[derive(Debug, Clone, Copy)]
pub struct SkewedClock {
    origin: Instant,
    skew: Skew,
}

impl SkewedClock {
    /// A clock that agrees with the host's now and drifts from here. Call
    /// it on the host's runtime.
    #[must_use]
    pub fn new(skew: Skew) -> Self {
        Self {
            origin: TokioClock.now(),
            skew,
        }
    }
}

impl Clock for SkewedClock {
    fn now(&self) -> Instant {
        let real = TokioClock.now();
        let local = self.skew.local(real.saturating_duration_since(self.origin));
        self.origin.checked_add(local).unwrap_or(real)
    }

    fn sleep_until(&self, deadline: Instant) -> Result<BoxFuture<'static, ()>, MemoryError> {
        let real = self
            .skew
            .real(deadline.saturating_duration_since(self.origin));
        TokioClock.sleep_until(self.origin.checked_add(real).unwrap_or(deadline))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn local_and_real_time_are_inverses_that_round_up() {
        for drift_ppm in [-500_000, -3, 0, 7, 250_000] {
            let skew = Skew {
                offset_ms: 0,
                drift_ppm,
            };
            for local in [0, 1, 999, 1_000_003, 5_000_000_000].map(Duration::from_nanos) {
                let real = skew.real(local);
                assert!(skew.local(real) >= local, "{skew:?} {local:?}");
                if let Some(before) = real.checked_sub(Duration::from_nanos(1)) {
                    assert!(skew.local(before) < local, "{skew:?} {local:?}");
                }
            }
        }
        let stopped = Skew {
            offset_ms: 0,
            drift_ppm: i64::MIN,
        };
        assert_eq!(stopped.local(SECOND), Duration::from_micros(1));
    }

    /// Two hosts read their wall clocks after the same simulated second.
    #[test]
    fn a_skewed_host_reads_another_wall_clock() {
        assert_eq!(Skew::default().wall(), None);
        let mut sim = testing::sim();
        sim.client("c", async {
            let slow = Skew {
                offset_ms: -2_000,
                drift_ppm: -100_000,
            };
            let start = Skew::default().wall().unwrap();
            assert_eq!(slow.wall().unwrap(), start.saturating_sub(2 * SECOND));
            tokio::time::sleep(SECOND).await;
            let real = Skew::default().wall().unwrap();
            assert_eq!(real - start, turmoil::sim_elapsed().unwrap());
            let behind = real - slow.wall().unwrap();
            assert_eq!(behind, 2 * SECOND + (real - start) / 10);
            Ok(())
        });
        sim.run().unwrap();
    }

    #[test]
    fn a_fast_clocks_timer_fires_early_and_never_before_its_own_deadline() {
        let mut sim = testing::sim();
        sim.client("c", async {
            let fast = SkewedClock::new(Skew {
                offset_ms: 9_999,
                drift_ppm: 1_000_000,
            });
            let start = tokio::time::Instant::now();
            assert_eq!(
                fast.now(),
                start.into_std(),
                "a monotonic clock has no offset"
            );
            let deadline = fast.now() + SECOND;
            fast.sleep_until(deadline).unwrap().await;
            assert!(fast.now() >= deadline);
            let real = start.elapsed();
            assert!(real >= SECOND / 2 && real < SECOND * 6 / 10, "{real:?}");
            Ok(())
        });
        sim.run().unwrap();
    }
}
