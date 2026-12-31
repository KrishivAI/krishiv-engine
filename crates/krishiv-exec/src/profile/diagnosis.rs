// SPDX-License-Identifier: Apache-2.0
//! Why a query was slow, from its saved profile: [`diagnose`] turns the advisor's hints into findings with a
//! cause, the numbers behind it and a fix, the most expensive first, and says where the time went when no rule
//! fired. A pure function over a [`QueryProfile`]: it runs no query and calls no model.

use std::fmt;
use std::time::Duration;

use super::QueryProfile;
use super::hints::{Hint, HintCode, HintSettings, hints};
use crate::context::OperatorId;
use crate::metrics::{OperatorMetrics, QueryMetrics};

/// Operators listed in [`Diagnosis::slowest`].
const SLOWEST: usize = 3;

/// One reason a query was slow.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Finding {
    /// The kind of cause: the advisor rule that found it.
    pub code: HintCode,
    /// The plan node it is about.
    pub node: Option<u32>,
    /// The operator it is about.
    pub operator: Option<OperatorId>,
    /// What happened, with the numbers.
    pub cause: String,
    /// The numbers the rule compared, by name: a saved profile does not keep the rule's order.
    pub evidence: Vec<(String, u64)>,
    /// What to do about it.
    pub fix: String,
    /// Driver time tied to the finding, summed over drivers: what the operator spent spilling, waiting for
    /// memory or on its slowest driver beyond the others, or a join's whole work for a finding about its
    /// inputs. An upper bound on what the fix can save there, not a prediction; zero when the profile does
    /// not hold the time (spill time before minor 9).
    pub time: Duration,
}

/// Where an operator's driver time went.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct OperatorTime {
    /// The operator.
    pub operator: OperatorId,
    /// Its plan node.
    pub node: Option<u32>,
    /// Its name.
    pub name: String,
    /// Its times.
    pub time: TimeSplit,
}

/// Driver time by what it was spent on, summed over drivers (so it can exceed the wall time).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TimeSplit {
    /// Computing.
    pub compute: Duration,
    /// Waiting for I/O or for other drivers; the profile does not tell the two apart. Memory waits
    /// inside a flush or finalize and the wait for a pool thread are in here as well.
    pub waiting: Duration,
    /// Waiting for memory.
    pub memory: Duration,
    /// Writing spilled data.
    pub spill: Duration,
    /// Whether data was spilled whose time is not in [`spill`](Self::spill) but in one of the other parts:
    /// memory waits in a profile from before minor 9, or the work of an operator that wrote its files
    /// without being asked for memory. `spill` is then too low, and [`total`](Self::total) still right.
    pub spill_incomplete: bool,
}

impl TimeSplit {
    fn of(m: &OperatorMetrics) -> Self {
        Self {
            compute: m.compute_time,
            waiting: m.blocked_on_io,
            memory: m.blocked_on_memory,
            spill: m.spill_time,
            spill_incomplete: m.spill_time.is_zero()
                && (m.spills > 0 || m.spill_files > 0 || m.spill_write_bytes > 0),
        }
    }

    fn add(self, o: Self) -> Self {
        Self {
            compute: self.compute.saturating_add(o.compute),
            waiting: self.waiting.saturating_add(o.waiting),
            memory: self.memory.saturating_add(o.memory),
            spill: self.spill.saturating_add(o.spill),
            spill_incomplete: self.spill_incomplete || o.spill_incomplete,
        }
    }

    /// The sum of the parts.
    #[must_use]
    pub fn total(&self) -> Duration {
        self.compute
            .saturating_add(self.waiting)
            .saturating_add(self.memory)
            .saturating_add(self.spill)
    }
}

impl fmt::Display for TimeSplit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "compute {}, waiting for I/O or other drivers {}, waiting for memory {}, spilling {}",
            ms(self.compute),
            ms(self.waiting),
            ms(self.memory),
            ms(self.spill)
        )?;
        if self.spill_incomplete {
            write!(f, " (more in the other times)")?;
        }
        Ok(())
    }
}

/// Why a query was slow. [`Display`](fmt::Display) prints it as text.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Diagnosis {
    /// The causes found, the most driver time first. Empty: no known cause.
    pub findings: Vec<Finding>,
    /// Wall time of the run, without planning.
    pub wall: Duration,
    /// Planning time, when the profile holds it.
    pub planning: Option<Duration>,
    /// Driver time over all operators.
    pub time: TimeSplit,
    /// The operators with the most driver time, the largest first (at most three).
    pub slowest: Vec<OperatorTime>,
}

impl Diagnosis {
    /// Whether planning took longer than the run.
    #[must_use]
    pub fn planning_dominates(&self) -> bool {
        self.planning.is_some_and(|p| p > self.wall)
    }
}

/// Why the query of `profile` was slow. The hints saved in the profile are used as they are; a profile saved
/// without any (the advisor was off, or it predates them) has them computed here under `settings`.
#[must_use]
pub fn diagnose(profile: &QueryProfile, settings: &HintSettings) -> Diagnosis {
    let computed;
    let found = if profile.hints.is_empty() {
        computed = hints(&profile.plan, &profile.metrics, settings);
        &computed
    } else {
        &profile.hints
    };
    let mut findings: Vec<Finding> = found.iter().map(|h| finding(h, &profile.metrics)).collect();
    // Stable: findings of equal time keep the advisor's order.
    findings.sort_by_key(|f| std::cmp::Reverse(f.time));

    let mut slowest: Vec<OperatorTime> = profile
        .metrics
        .operators
        .iter()
        .map(|(id, e)| OperatorTime {
            operator: *id,
            node: e.node,
            name: e.name.to_string(),
            time: TimeSplit::of(&e.metrics),
        })
        .collect();
    let time = slowest
        .iter()
        .fold(TimeSplit::default(), |sum, o| sum.add(o.time));
    slowest.retain(|o| !o.time.total().is_zero());
    slowest.sort_by_key(|o| std::cmp::Reverse(o.time.total()));
    slowest.truncate(SLOWEST);

    Diagnosis {
        findings,
        wall: profile.metrics.wall_time,
        planning: profile.planning_ns.map(Duration::from_nanos),
        time,
        slowest,
    }
}

fn finding(h: &Hint, metrics: &QueryMetrics) -> Finding {
    let (cause, fix) = h.cause_and_fix();
    let mut evidence = h.evidence.clone();
    evidence.sort();
    Finding {
        code: h.code,
        node: h.node,
        operator: h.operator,
        cause,
        evidence,
        fix,
        time: time_of(h, metrics),
    }
}

fn time_of(h: &Hint, metrics: &QueryMetrics) -> Duration {
    let own = h.operator.and_then(|id| metrics.operators.get(&id));
    match h.code {
        HintCode::Spill => own.map_or(Duration::ZERO, |e| e.metrics.spill_time),
        HintCode::MemoryWait => own.map_or(Duration::ZERO, |e| e.metrics.blocked_on_memory),
        HintCode::Skew => own.map_or(Duration::ZERO, |e| beyond_the_others(&e.metrics)),
        // About the join's inputs: its build and its probe both.
        HintCode::MissingStatistics | HintCode::RuntimeFilterOpportunity => metrics
            .operators
            .values()
            .filter(|e| h.node.is_some() && e.node == h.node)
            .fold(Duration::ZERO, |t, e| {
                t.saturating_add(e.metrics.compute_time)
            }),
    }
}

/// The slowest driver's time over the mean of the others.
fn beyond_the_others(m: &OperatorMetrics) -> Duration {
    let others = u32::try_from(m.drivers.saturating_sub(1)).unwrap_or(u32::MAX);
    let mean = m
        .compute_time
        .saturating_sub(m.max_driver_compute_time)
        .checked_div(others)
        .unwrap_or_default();
    m.max_driver_compute_time.saturating_sub(mean)
}

fn ms(d: Duration) -> String {
    format!("{} ms", d.as_millis())
}

impl fmt::Display for Diagnosis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "The query ran for {}", ms(self.wall))?;
        if let Some(p) = self.planning {
            write!(f, " after {} of planning", ms(p))?;
        }
        writeln!(f, ".")?;
        if self.planning_dominates() {
            writeln!(f, "Planning took longer than the run.")?;
        }
        if self.findings.is_empty() {
            writeln!(f, "No known cause: none of the advisor's rules fired.")?;
        }
        for (i, x) in self.findings.iter().enumerate() {
            writeln!(f, "{}. [{}] {}", i + 1, x.code.as_str(), x.cause)?;
            let evidence: Vec<String> =
                x.evidence.iter().map(|(k, v)| format!("{k}={v}")).collect();
            if !evidence.is_empty() {
                writeln!(f, "   Evidence: {}", evidence.join(", "))?;
            }
            if !x.time.is_zero() {
                writeln!(f, "   Driver time involved: at most {}", ms(x.time))?;
            }
            writeln!(f, "   Fix: {}", x.fix)?;
        }
        if !self.slowest.is_empty() {
            writeln!(f, "Driver time, summed over drivers: {}.", self.time)?;
            writeln!(f, "Most of it was in:")?;
        }
        for o in &self.slowest {
            write!(f, "- {}", o.name)?;
            if let Some(n) = o.node {
                write!(f, " (node {n})")?;
            }
            writeln!(f, ": {}", o.time)?;
        }
        Ok(())
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
