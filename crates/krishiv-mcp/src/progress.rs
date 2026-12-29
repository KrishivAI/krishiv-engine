// SPDX-License-Identifier: Apache-2.0
//! MCP `notifications/progress` for a long call (design/0.4-mcp-split.md §4a).
//!
//! The engine has no public per-query task count, so `progress` is the elapsed whole seconds,
//! with no `total`: a number that only increases and has no unit a client may rely on.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::time::Duration;

use tokio::time::{Instant, MissedTickBehavior, interval};

/// The tools whose calls report progress.
pub(crate) const TOOLS: [&str; 3] = ["run_query", "explain_analyze", "sample_dataset"];

/// Least time between two notifications.
const EVERY: Duration = Duration::from_secs(1);

/// Runs `work`, calling `notify(progress, message)` at once and then at most once a second
/// until it finishes. Nothing is sent after the result.
pub(crate) async fn report<W, N, F>(work: W, mut notify: N) -> W::Output
where
    W: Future,
    N: FnMut(f64, String) -> F,
    F: Future<Output = ()>,
{
    let started = Instant::now();
    let mut tick = interval(EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // A future of its own, so a client that reads slowly does not stall the query.
    let ticking = async {
        loop {
            tick.tick().await;
            let seconds = u32::try_from(started.elapsed().as_secs()).unwrap_or(u32::MAX);
            notify(f64::from(seconds), format!("elapsed {seconds} s")).await;
        }
    };
    let (mut work, mut ticking) = (pin!(work), pin!(ticking));
    poll_fn(|cx| {
        let done = work.as_mut().poll(cx);
        if done.is_pending() {
            // The ticker never ends; polling it only lets it send.
            let _ = ticking.as_mut().poll(cx);
        }
        done
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    async fn run(seconds: f32) -> Vec<(f64, String)> {
        let seen = Mutex::new(Vec::new());
        let out = report(
            async {
                tokio::time::sleep(Duration::from_secs_f32(seconds)).await;
                7
            },
            |progress, message| {
                seen.lock().unwrap().push((progress, message));
                std::future::ready(())
            },
        )
        .await;
        assert_eq!(out, 7);
        tokio::time::sleep(Duration::from_secs(5)).await;
        seen.into_inner().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn reports_once_a_second_and_never_after_the_result() {
        let seen = run(2.5).await;
        assert_eq!(
            seen.iter().map(|(p, _)| *p).collect::<Vec<_>>(),
            [0.0, 1.0, 2.0]
        );
        assert_eq!(seen[2].1, "elapsed 2 s");
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_reads_slowly_does_not_stall_the_work() {
        let started = Instant::now();
        report(tokio::time::sleep(Duration::from_secs(2)), |_, _| {
            std::future::pending::<()>()
        })
        .await;
        assert_eq!(started.elapsed(), Duration::from_secs(2));
    }
}
