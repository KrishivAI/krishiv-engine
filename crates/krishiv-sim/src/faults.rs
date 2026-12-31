// SPDX-License-Identifier: Apache-2.0
//! Host and network faults (P5-T024): a [`FaultPlan`] lists what goes wrong
//! in a simulated cluster and when. [`drive`] runs the simulation step by
//! step and applies each fault between two steps, so a run with faults
//! reproduces from its seed and its plan.
//!
//! Object-store errors are the store's ([`crate::store::FlakyStore`]), clock
//! skew a host's ([`crate::clock`]), a killed map task the exchange's
//! ([`crate::Fault`]).

use std::fmt;
use std::future::Future;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use krishiv_common::error::KrishivError;
use serde::{Deserialize, Serialize};
use turmoil::Sim;

use crate::internal;

/// When a fault happens. The events of a plan happen in the order listed:
/// each waits for the one before it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum When {
    /// At this simulated time, or as soon as the event before it happened.
    At(Duration),
    /// This long after the event before it (after the start, for the
    /// first).
    After(Duration),
    /// Once the coordinator's trace has a line containing this text,
    /// also one from before the previous event (the lines of the faults
    /// themselves do not count).
    Traced(String),
}

/// What goes wrong, or is put right again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum What {
    /// The host stops: its tasks, memory and connections are gone.
    Crash(String),
    /// The host starts again, empty (a running one is stopped first).
    Restart(String),
    /// Messages between the two hosts are lost, both ways.
    Partition(String, String),
    /// Messages from the first host to the second are lost.
    PartitionOneWay(String, String),
    /// Ends a partition between the two hosts, both ways.
    Heal(String, String),
    /// Ends a partition from the first host to the second.
    HealOneWay(String, String),
    /// Messages between the two hosts are held back, not lost.
    Hold(String, String),
    /// Delivers the messages held back between the two hosts.
    Release(String, String),
}

impl fmt::Display for What {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Crash(h) => write!(f, "crash {h}"),
            Self::Restart(h) => write!(f, "restart {h}"),
            Self::Partition(a, b) => write!(f, "partition {a} and {b}"),
            Self::PartitionOneWay(a, b) => write!(f, "partition {a} to {b}"),
            Self::Heal(a, b) => write!(f, "heal {a} and {b}"),
            Self::HealOneWay(a, b) => write!(f, "heal {a} to {b}"),
            Self::Hold(a, b) => write!(f, "hold {a} and {b}"),
            Self::Release(a, b) => write!(f, "release {a} and {b}"),
        }
    }
}

/// The faults of one run and the time limits it runs under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultPlan {
    /// The faults, in order.
    pub events: Vec<(When, What)>,
    /// How long a host waits for a peer to connect and answer before the
    /// request fails: what ends a query whose peer is unreachable.
    pub reply_timeout: Duration,
    /// The simulated time after which an unfinished run fails.
    pub run_limit: Duration,
}

impl Default for FaultPlan {
    /// No faults, ten simulated minutes per answer, a day per run.
    fn default() -> Self {
        Self {
            events: Vec::new(),
            reply_timeout: Duration::from_secs(600),
            run_limit: Duration::from_secs(24 * 3600),
        }
    }
}

impl FaultPlan {
    /// Checks that the plan names only `hosts` and, on links, `clients`
    /// (which cannot crash). turmoil would make up an address for an
    /// unknown name and the fault would do nothing.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` naming the event.
    pub fn check(&self, hosts: &[String], clients: &[&str]) -> Result<(), KrishivError> {
        let host = |n: &String| hosts.contains(n);
        let peer = |n: &String| host(n) || clients.contains(&n.as_str());
        for (_, what) in &self.events {
            let known = match what {
                What::Crash(h) | What::Restart(h) => host(h),
                What::Partition(a, b)
                | What::PartitionOneWay(a, b)
                | What::Heal(a, b)
                | What::HealOneWay(a, b)
                | What::Hold(a, b)
                | What::Release(a, b) => a != b && peer(a) && peer(b),
            };
            if !known {
                return Err(internal(format!(
                    "fault plan: cannot {what}: the hosts are {hosts:?}, the clients {clients:?}"
                )));
            }
        }
        Ok(())
    }
}

/// The prefix of a fault's trace line.
const PREFIX: &str = "fault: ";

/// Runs `sim` until its clients finish, applying `plan`'s events, each as a
/// `fault: …` line in `trace`. Returns the events that never happened: a
/// test whose faults did not happen shows nothing. The names must have
/// passed [`FaultPlan::check`].
///
/// # Errors
/// What `sim` fails with (a host's or client's error, its time running
/// out), and the crash of a host that is not running.
pub fn drive(
    sim: &mut Sim<'_>,
    plan: &FaultPlan,
    trace: &Mutex<Vec<String>>,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut events = plan.events.iter().peekable();
    // When the last event happened, and the trace lines the next was
    // compared with.
    let (mut last, mut seen) = (Duration::ZERO, 0);
    loop {
        while let Some((when, what)) = events.peek() {
            let due = match when {
                When::At(t) => sim.elapsed() >= *t,
                When::After(d) => sim.elapsed() >= last.saturating_add(*d),
                When::Traced(text) => {
                    let lines = trace.lock().unwrap_or_else(PoisonError::into_inner);
                    let found = lines
                        .iter()
                        .skip(seen)
                        .any(|l| !l.starts_with(PREFIX) && l.contains(text.as_str()));
                    seen = lines.len();
                    found
                }
            };
            if !due {
                break;
            }
            apply(sim, what)?;
            trace
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!("{PREFIX}{what}"));
            (last, seen) = (sim.elapsed(), 0);
            events.next();
        }
        if sim.step()? {
            return Ok(events.map(|(_, what)| what.to_string()).collect());
        }
    }
}

fn apply(sim: &mut Sim<'_>, what: &What) -> Result<(), KrishivError> {
    let s = String::as_str;
    match what {
        What::Crash(h) => {
            if !sim.is_host_running(s(h)) {
                return Err(internal(format!("fault plan: {h} is not running")));
            }
            sim.crash(s(h));
        }
        What::Restart(h) => sim.bounce(s(h)),
        What::Partition(a, b) => sim.partition(s(a), s(b)),
        What::PartitionOneWay(a, b) => sim.partition_oneway(s(a), s(b)),
        What::Heal(a, b) => sim.repair(s(a), s(b)),
        What::HealOneWay(a, b) => sim.repair_oneway(s(a), s(b)),
        What::Hold(a, b) => sim.hold(s(a), s(b)),
        What::Release(a, b) => sim.release(s(a), s(b)),
    }
    Ok(())
}

/// `work`, failing when it takes longer than `limit` of the host's time.
pub(crate) async fn within<T>(
    limit: Duration,
    host: &str,
    work: impl Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    tokio::time::timeout(limit, work)
        .await
        .unwrap_or_else(|_| Err(internal(format!("{host}: no answer within {limit:?}"))))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::testing;
    use crate::wire::{Reply, Request};
    use turmoil::net::TcpStream;

    type Log = Arc<Mutex<Vec<String>>>;

    /// A world with a host `srv` that answers and a client that asks it
    /// every 10 ms for `asks` times, waiting 50 ms, and logs `ok` or `lost`.
    fn world(asks: usize) -> (Sim<'static>, Log) {
        let mut sim = testing::sim();
        // An answer takes four messages: far less than the 50 ms.
        sim.set_max_message_latency(Duration::from_millis(2));
        testing::answering(&mut sim, "srv", Reply::done);
        let trace = Log::default();
        let log = Arc::clone(&trace);
        sim.client("cli", async move {
            for i in 0..asks {
                let answer = within(Duration::from_millis(50), "srv", async {
                    let mut s = TcpStream::connect(("srv", testing::PORT))
                        .await
                        .map_err(|e| internal(e.to_string()))?;
                    Request::Release { job: 0 }.write(&mut s).await?;
                    Reply::read(&mut s).await
                })
                .await;
                let word = if answer.is_ok() { "ok" } else { "lost" };
                log.lock().unwrap().push(format!("{i} {word}"));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        });
        (sim, trace)
    }

    fn plan(events: Vec<(When, What)>) -> FaultPlan {
        FaultPlan {
            events,
            ..FaultPlan::default()
        }
    }

    fn pair() -> (String, String) {
        ("cli".to_owned(), "srv".to_owned())
    }

    /// The lines of a run: the client's, with the faults between them.
    fn lines(asks: usize, plan: &FaultPlan) -> Vec<String> {
        let (mut sim, trace) = world(asks);
        plan.check(&["srv".to_owned()], &["cli"]).unwrap();
        assert_eq!(drive(&mut sim, plan, &trace).unwrap(), Vec::<String>::new());
        trace.lock().unwrap().clone()
    }

    /// Whether some ask after `fault` ended with `word`, before the next
    /// fault.
    fn after(lines: &[String], fault: &str, word: &str) -> bool {
        let at = lines.iter().position(|l| l == fault).unwrap();
        lines[at + 1..]
            .iter()
            .take_while(|l| !l.starts_with(PREFIX))
            .any(|l| l.ends_with(word))
    }

    #[test]
    fn a_crashed_host_answers_again_after_its_restart() {
        let plan = plan(vec![
            (
                When::Traced("1 ok".to_owned()),
                What::Crash("srv".to_owned()),
            ),
            (
                When::After(Duration::from_millis(200)),
                What::Restart("srv".to_owned()),
            ),
        ]);
        let got = lines(40, &plan);
        assert!(after(&got, "fault: crash srv", "lost"), "{got:?}");
        assert!(!after(&got, "fault: crash srv", "ok"), "{got:?}");
        assert!(after(&got, "fault: restart srv", "ok"), "{got:?}");
        assert_eq!(got, lines(40, &plan), "same seed and plan, same trace");
    }

    #[test]
    fn links_fail_both_ways_or_one_way_and_heal() {
        let (a, b) = pair();
        let ms = Duration::from_millis;
        let step = When::After(ms(200));
        let got = lines(
            80,
            &plan(vec![
                (When::At(ms(30)), What::Partition(a.clone(), b.clone())),
                (step.clone(), What::Heal(a.clone(), b.clone())),
                // The answers are lost, not the questions.
                (step.clone(), What::PartitionOneWay(b.clone(), a.clone())),
                (step.clone(), What::HealOneWay(b.clone(), a.clone())),
                (step.clone(), What::Hold(a.clone(), b.clone())),
                (step, What::Release(a, b)),
            ]),
        );
        for fault in [
            "partition cli and srv",
            "partition srv to cli",
            "hold cli and srv",
        ] {
            assert!(after(&got, &format!("fault: {fault}"), "lost"), "{got:?}");
        }
        for fault in ["heal cli and srv", "heal srv to cli", "release cli and srv"] {
            assert!(after(&got, &format!("fault: {fault}"), "ok"), "{got:?}");
        }
    }

    #[test]
    fn events_that_never_happen_are_returned() {
        let (mut sim, trace) = world(1);
        let plan = plan(vec![
            // A fault's own line is not a trace line to wait for.
            (When::At(Duration::ZERO), What::Restart("srv".to_owned())),
            (
                When::Traced("restart".to_owned()),
                What::Crash("srv".to_owned()),
            ),
            (When::At(Duration::ZERO), What::Restart("srv".to_owned())),
        ]);
        assert_eq!(
            drive(&mut sim, &plan, &trace).unwrap(),
            ["crash srv", "restart srv"]
        );
    }

    #[test]
    fn a_host_that_is_down_cannot_crash() {
        let (mut sim, trace) = world(1);
        let crash = || (When::At(Duration::ZERO), What::Crash("srv".to_owned()));
        let e = drive(&mut sim, &plan(vec![crash(), crash()]), &trace).unwrap_err();
        assert!(e.to_string().contains("srv is not running"), "{e}");
    }

    #[test]
    fn unknown_names_and_crashed_clients_are_refused() {
        let (a, b) = pair();
        for what in [
            What::Crash(a.clone()),
            What::Restart("worker-9".to_owned()),
            What::Partition(a.clone(), "worker-9".to_owned()),
            What::Hold(b.clone(), b.clone()),
        ] {
            let text = what.to_string();
            let e = plan(vec![(When::At(Duration::ZERO), what)])
                .check(std::slice::from_ref(&b), &[a.as_str()])
                .unwrap_err();
            assert!(e.message().contains(&text), "{}", e.message());
        }
    }
}
